"""DynamicWorkflow: runs a validated, immutable definition snapshot step by step.

Replay safety: the only inputs are the snapshot and initial input (both in the
event history), steps run in list order, and activities are referenced by the
Temporal type names frozen in the snapshot. No I/O, clock, randomness or
registry lookups happen here.

Module 1.3 added input mapping. A step whose snapshot has no
``input_mapping`` (every Module 1.2 snapshot) still receives the previous
step's output, and its retry policy is built exactly as before, so in-flight
1.2 executions replay to identical commands without a patch marker
(verified by tests/test_replay_compat.py against a recorded 1.2 history).
Mapping resolution is a pure function of workflow state, so it is
deterministic on replay.
"""

from __future__ import annotations

from dataclasses import asdict
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from app.workflows.dynamic_types import (
        INVALID_DEFINITION_ERROR,
        MAX_WORKFLOW_STEPS,
        NON_RETRYABLE_ACTIVITY_ERRORS,
        STEP_FAILED_ERROR,
        DynamicWorkflowInput,
        DynamicWorkflowResult,
        StepResult,
        StepSnapshot,
    )
    from app.workflows.mapping import (
        INPUT_MAPPING_ERROR,
        MappingResolutionError,
        resolve_mapping,
    )


def _retry_policy(step: StepSnapshot) -> RetryPolicy:
    non_retryable = (
        step.non_retryable_error_types
        if step.non_retryable_error_types is not None
        else list(NON_RETRYABLE_ACTIVITY_ERRORS)
    )
    return RetryPolicy(
        initial_interval=timedelta(seconds=step.retry_initial_interval_seconds),
        backoff_coefficient=step.retry_backoff_coefficient,
        maximum_interval=timedelta(seconds=step.retry_maximum_interval_seconds),
        maximum_attempts=step.retry_max_attempts,
        non_retryable_error_types=list(non_retryable),
    )


def _root_cause_message(err: BaseException) -> str:
    current: BaseException | None = err
    message = str(err)
    while current is not None:
        message = getattr(current, "message", None) or str(current) or message
        current = getattr(current, "cause", None) or current.__cause__
    return message


@workflow.defn
class DynamicWorkflow:
    @workflow.run
    async def run(self, input: DynamicWorkflowInput) -> DynamicWorkflowResult:
        steps = input.definition.steps
        # The API validates definitions; this guards direct starts (e.g. CLI).
        if not 1 <= len(steps) <= MAX_WORKFLOW_STEPS:
            raise ApplicationError(
                f"Definition must have 1-{MAX_WORKFLOW_STEPS} steps",
                type=INVALID_DEFINITION_ERROR,
                non_retryable=True,
            )

        workflow.logger.info(
            "DynamicWorkflow %s: %s v%d, %d steps",
            input.execution_id,
            input.definition.workflow_name,
            input.definition.workflow_version,
            len(steps),
        )

        payload: dict[str, Any] = input.input
        results: list[StepResult] = []
        outputs: dict[str, dict[str, Any]] = {}
        for step in steps:
            step_input = payload
            if step.input_mapping is not None:
                try:
                    step_input = resolve_mapping(
                        step.input_mapping, initial=input.input, outputs=outputs
                    )
                except MappingResolutionError as err:
                    raise ApplicationError(
                        f"Step '{step.id}' ({step.activity}) input mapping "
                        f"failed: {err}",
                        {
                            "failed_step": step.id,
                            "completed_steps": [asdict(r) for r in results],
                        },
                        type=INPUT_MAPPING_ERROR,
                        non_retryable=True,
                    ) from None
            try:
                payload = await workflow.execute_activity(
                    step.activity_type,
                    step_input,
                    result_type=dict,
                    activity_id=step.id,
                    start_to_close_timeout=timedelta(
                        seconds=step.start_to_close_seconds
                    ),
                    heartbeat_timeout=(
                        timedelta(seconds=step.heartbeat_seconds)
                        if step.heartbeat_seconds
                        else None
                    ),
                    retry_policy=_retry_policy(step),
                )
            except ActivityError as err:
                # Fail the workflow with a message naming the step, and keep
                # the completed steps' results for diagnosis.
                raise ApplicationError(
                    f"Step '{step.id}' ({step.activity}) failed: "
                    f"{_root_cause_message(err)}",
                    {
                        "failed_step": step.id,
                        "completed_steps": [asdict(r) for r in results],
                    },
                    type=STEP_FAILED_ERROR,
                    non_retryable=True,
                ) from err
            outputs[step.id] = payload
            results.append(
                StepResult(step_id=step.id, activity=step.activity, output=payload)
            )

        return DynamicWorkflowResult(
            execution_id=input.execution_id, steps=results, output=payload
        )
