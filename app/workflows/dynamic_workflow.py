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

Module 2.1 adds:

- **Frozen timeout options.** ``schedule_to_close``, ``schedule_to_start``
  and the cancellation mode are passed only when the snapshot carries them.
  1.2/1.3 snapshots do not, so their ``ScheduleActivityTask`` commands are
  unchanged.
- **Saga compensation.** Each completed step that declares a compensation is
  pushed onto a list held in workflow state, together with its outcome. A
  failed or cancelled step is pushed as ``ambiguous`` unless its failure
  proves it had no effect. When a later step fails, or the workflow is
  cancelled, the compensations run in reverse order. Each one runs once with
  its own bounded retry policy. A failed compensation does not stop the
  others. The original failure's type and message are preserved, and the
  compensation outcome is added to the failure details. All of this is a
  pure function of history, so it replays deterministically.
- The Saga path is entered only when the snapshot declares at least one
  compensation, which no pre-2.1 snapshot can. Old executions therefore take
  exactly the old code path (tests/test_replay_compat.py replays 1.2 and 1.3
  histories), and no ``workflow.patched`` marker is needed.
"""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass, replace
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    TimeoutType,
    is_cancelled_exception,
)
from temporalio.exceptions import TimeoutError as TemporalTimeoutError

with workflow.unsafe.imports_passed_through():
    from app.services.recovery import digest
    from app.workflows.control_types import BUDGET_PAYLOAD_KEY
    from app.workflows.deadline import run_with_lifetime
    from app.workflows.dynamic_types import (
        CANCEL_WAIT,
        COMPENSATED,
        COMPENSATION_FAILED,
        INVALID_DEFINITION_ERROR,
        MAX_WORKFLOW_STEPS,
        NON_RETRYABLE_ACTIVITY_ERRORS,
        NOTHING_TO_COMPENSATE,
        PARTIALLY_COMPENSATED,
        STEP_COMPENSATED,
        STEP_COMPENSATION_FAILED,
        STEP_FAILED_ERROR,
        CompensationSnapshot,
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
    from app.workflows.version_headers import consumed_hashes


def _retry_policy(step: StepSnapshot | CompensationSnapshot) -> RetryPolicy:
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


def _activity_options(spec: StepSnapshot | CompensationSnapshot) -> dict[str, Any]:
    """Timeouts and retries frozen in the snapshot, as execute_activity kwargs.

    Optional settings are passed only when present, so a pre-2.1 snapshot
    yields exactly the arguments it always did.
    """
    options: dict[str, Any] = {
        "start_to_close_timeout": timedelta(seconds=spec.start_to_close_seconds),
        "heartbeat_timeout": (
            timedelta(seconds=spec.heartbeat_seconds)
            if spec.heartbeat_seconds
            else None
        ),
        "retry_policy": _retry_policy(spec),
    }
    if spec.task_queue:
        # Module 2.2 routing: frozen in the snapshot, never looked up here.
        options["task_queue"] = spec.task_queue
    if spec.schedule_to_close_seconds:
        options["schedule_to_close_timeout"] = timedelta(
            seconds=spec.schedule_to_close_seconds
        )
    if isinstance(spec, StepSnapshot):
        if spec.schedule_to_start_seconds:
            options["schedule_to_start_timeout"] = timedelta(
                seconds=spec.schedule_to_start_seconds
            )
        if spec.cancellation == CANCEL_WAIT:
            options["cancellation_type"] = (
                workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED
            )
    return options


def _chain(err: BaseException) -> list[BaseException]:
    chain: list[BaseException] = []
    current: BaseException | None = err
    while current is not None and len(chain) < 20:
        chain.append(current)
        current = getattr(current, "cause", None) or current.__cause__
    return chain


def _root_cause(err: BaseException) -> BaseException:
    return _chain(err)[-1]


def _root_cause_message(err: BaseException) -> str:
    current: BaseException | None = err
    message = str(err)
    while current is not None:
        message = getattr(current, "message", None) or str(current) or message
        current = getattr(current, "cause", None) or current.__cause__
    return message


def _error_type(err: BaseException) -> str:
    """The type of what failed the activity: a timeout, or its own error."""
    for link in _chain(err)[1:]:
        if isinstance(link, TemporalTimeoutError):
            return f"Timeout.{link.type.name}" if link.type is not None else "Timeout"
        if isinstance(link, ApplicationError):
            return link.type or "ApplicationError"
    return type(_root_cause(err)).__name__


def _had_no_effect(err: ActivityError, step: StepSnapshot) -> bool:
    """True when the failure proves the step changed nothing.

    Either it never started (schedule-to-start timeout), or the activity's
    own error is one its registry entry lists as effect-free (bad input,
    bad configuration, refused identity). Anything else, including every
    other timeout, is treated as ambiguous.
    """
    for link in _chain(err)[1:]:
        if isinstance(link, TemporalTimeoutError):
            return link.type == TimeoutType.SCHEDULE_TO_START
        if isinstance(link, ApplicationError):
            return link.type in (step.no_effect_error_types or ())
    return False


COMPENSATION_ID_PATCH = "compensation-activity-id-colon"
# A step awaited with WAIT_CANCELLATION_COMPLETED can *complete* after the
# workflow was asked to cancel (it never saw the request, or finished first).
# The SDK then returns its result and the cancellation is gone. Since this
# patch the workflow notices, records the step as completed, compensates and
# ends CANCELED. Histories recorded before it continued to the next step.
CANCEL_AFTER_COMPLETION_PATCH = "cancel-after-step-completion"


class _CompletedDespiteCancel(Exception):
    def __init__(self, result: dict[str, Any]):
        super().__init__("step completed after cancellation was requested")
        self.result = result


async def _execute_step(
    step: StepSnapshot, step_input: dict[str, Any], budget_id: str | None = None
) -> Any:
    if budget_id is not None:
        step_input = {**step_input, BUDGET_PAYLOAD_KEY: budget_id}
    call = workflow.execute_activity(
        step.activity_type,
        step_input,
        result_type=dict,
        activity_id=step.id,
        **_activity_options(step),
    )
    if step.cancellation != CANCEL_WAIT:
        return await call
    task = asyncio.ensure_future(call)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        # Workflow cancellation: forward it and wait for the activity's
        # final outcome. A cancelled activity raises ActivityError here.
        task.cancel()
        result = await task
        if workflow.patched(CANCEL_AFTER_COMPLETION_PATCH):
            raise _CompletedDespiteCancel(result) from None
        return result


@dataclass
class _Undo:
    step: StepSnapshot
    outcome: str  # "completed" or "ambiguous"


@workflow.defn
class DynamicWorkflow:
    def __init__(self) -> None:
        self._compensation: dict[str, Any] | None = None
        self._control_enabled = False

    @workflow.query
    def compensation(self) -> dict[str, Any] | None:
        """The Saga outcome, once compensation has run (None before/without)."""
        return self._compensation

    @workflow.run
    async def run(self, input: DynamicWorkflowInput) -> DynamicWorkflowResult:
        return await run_with_lifetime(self._run(input), input.lifetime_seconds)

    async def _run(self, input: DynamicWorkflowInput) -> DynamicWorkflowResult:
        self._control_enabled = (
            getattr(input, "execution_control", False) or input.budget_id is not None
        )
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

        # Saga bookkeeping only for snapshots that declare compensations.
        saga = any(step.compensation is not None for step in steps)
        undo: list[_Undo] = []

        payload: dict[str, Any] = input.input
        results: list[StepResult] = []
        outputs: dict[str, dict[str, Any]] = {}
        for frozen_step in steps:
            step = (
                replace(frozen_step, cancellation=CANCEL_WAIT)
                if self._control_enabled
                else frozen_step
            )
            step_input = payload
            if step.input_mapping is not None:
                try:
                    step_input = resolve_mapping(
                        step.input_mapping, initial=input.input, outputs=outputs
                    )
                except MappingResolutionError as err:
                    failure = ApplicationError(
                        f"Step '{step.id}' ({step.activity}) input mapping "
                        f"failed: {err}",
                        {
                            "failed_step": step.id,
                            "completed_steps": [asdict(r) for r in results],
                        },
                        type=INPUT_MAPPING_ERROR,
                        non_retryable=True,
                    )
                    if saga:
                        raise await self._compensated_failure(
                            failure, INPUT_MAPPING_ERROR, str(err), undo
                        ) from None
                    raise failure from None
            try:
                if input.capture_lineage:
                    referenced = {
                        value.split(".")[1]
                        for value in (step.input_mapping or {}).values()
                        if isinstance(value, str) and value.startswith("$steps.")
                    }
                    if step.input_mapping is None and results:
                        referenced.add(results[-1].step_id)
                    consumed_hashes.set(
                        {key: digest(outputs[key]) for key in sorted(referenced)}
                    )
                payload = await _execute_step(step, step_input, input.budget_id)
            except _CompletedDespiteCancel as done:
                outputs[step.id] = done.result
                results.append(
                    StepResult(
                        step_id=step.id, activity=step.activity, output=done.result
                    )
                )
                if step.compensation is not None:
                    undo.append(_Undo(step, "completed"))
                await self._on_cancel(input.execution_id, step, saga, undo, ran=True)
                raise asyncio.CancelledError() from None
            except ActivityError as err:
                if is_cancelled_exception(err) and (
                    saga or step.cancellation == CANCEL_WAIT
                ):
                    # Workflow cancellation, acknowledged by the activity
                    # (WAIT_CANCELLATION_COMPLETED). Re-raising a cancellation
                    # error makes the workflow CANCELED. Pre-2.1 snapshots
                    # (neither condition holds) keep their old handling below.
                    await self._on_cancel(input.execution_id, step, saga, undo)
                    raise
                # Fail the workflow with a message naming the step, and keep
                # the completed steps' results for diagnosis.
                failure = ApplicationError(
                    f"Step '{step.id}' ({step.activity}) failed: "
                    f"{_root_cause_message(err)}",
                    {
                        "failed_step": step.id,
                        "completed_steps": [asdict(r) for r in results],
                    },
                    type=STEP_FAILED_ERROR,
                    non_retryable=True,
                )
                if saga:
                    if step.compensation is not None and not _had_no_effect(err, step):
                        # It may have taken effect before failing.
                        undo.append(_Undo(step, "ambiguous"))
                    raise await self._compensated_failure(
                        failure, _error_type(err), _root_cause_message(err), undo
                    ) from err
                raise failure from err
            except asyncio.CancelledError:
                # Workflow cancellation delivered directly (TRY_CANCEL). Without
                # compensations this is the pre-2.1 behaviour: CANCELED.
                await self._on_cancel(input.execution_id, step, saga, undo)
                raise
            outputs[step.id] = payload
            results.append(
                StepResult(step_id=step.id, activity=step.activity, output=payload)
            )
            if step.compensation is not None:
                undo.append(_Undo(step, "completed"))

        return DynamicWorkflowResult(
            execution_id=input.execution_id, steps=results, output=payload
        )

    async def _on_cancel(
        self,
        execution_id: str,
        step: StepSnapshot,
        saga: bool,
        undo: list[_Undo],
        *,
        ran: bool = False,
    ) -> None:
        """Compensate after cancellation; ``ran`` = the step already completed."""
        if not saga:
            return
        if step.compensation is not None and not ran:
            undo.append(_Undo(step, "ambiguous"))
        workflow.logger.info(
            "DynamicWorkflow %s cancelled at step %s; compensating",
            execution_id,
            step.id,
        )
        # Activities scheduled after the cancel request still run: the
        # request was delivered once, to the step that was awaiting.
        self._compensation = await self._compensate(undo)

    async def _compensated_failure(
        self,
        failure: ApplicationError,
        original_type: str,
        original_message: str,
        undo: list[_Undo],
    ) -> ApplicationError:
        """Run compensations, then return ``failure`` enriched with the outcome.

        The original error's type and message are unchanged; the details gain
        ``original_error`` and ``compensation``.
        """
        self._compensation = await self._compensate(undo)
        details = dict(failure.details[0]) if failure.details else {}
        details["original_error"] = {"type": original_type, "message": original_message}
        details["compensation"] = self._compensation
        return ApplicationError(
            failure.message,
            details,
            type=failure.type,
            non_retryable=True,
        )

    async def _compensate(self, undo: list[_Undo]) -> dict[str, Any]:
        if not self._control_enabled:
            return await run_compensations(undo)
        cleanup = asyncio.create_task(run_compensations(undo))
        try:
            return await asyncio.shield(cleanup)
        except asyncio.CancelledError:
            self._compensation = await cleanup
            raise


async def run_compensations(undo: list[_Undo]) -> dict[str, Any]:
    """Run registered compensations in reverse completion order.

    Shared by DynamicWorkflow and GraphWorkflow (Module 2.2). One at a time,
    each with its own bounded retry policy; a failed one does not stop the
    others.
    """
    entries: list[dict[str, Any]] = []
    # Step IDs cannot contain ':', so "compensate:<id>" never equals a
    # step's own activity ID (the old "compensate-<id>" could: a step
    # named "compensate-save" shared an operation key with the
    # compensation of "save"). Executions that already scheduled a
    # compensation under the old ID keep it on replay.
    prefix = "compensate:" if workflow.patched(COMPENSATION_ID_PATCH) else "compensate-"
    for item in reversed(undo):
        step = item.step
        comp = step.compensation
        assert comp is not None
        request = {
            "forward_step_id": step.id,
            "forward_activity": step.activity,
            "forward_activity_type": step.activity_type,
            "forward_outcome": item.outcome,
        }
        entry: dict[str, Any] = {
            "step_id": step.id,
            "activity": comp.activity,
            "forward_outcome": item.outcome,
        }
        try:
            result = await workflow.execute_activity(
                comp.activity_type,
                request,
                result_type=dict,
                activity_id=f"{prefix}{step.id}",
                **_activity_options(comp),
            )
            entry.update(status=STEP_COMPENSATED, result=result)
        except ActivityError as err:
            entry.update(
                status=STEP_COMPENSATION_FAILED,
                error={
                    "type": _error_type(err),
                    "message": _root_cause_message(err),
                },
            )
            workflow.logger.error(
                "Compensation of step %s failed: %s", step.id, entry["error"]
            )
        entries.append(entry)

    succeeded = sum(1 for e in entries if e["status"] == STEP_COMPENSATED)
    if not entries:
        status = NOTHING_TO_COMPENSATE
    elif succeeded == len(entries):
        status = COMPENSATED
    elif succeeded == 0:
        status = COMPENSATION_FAILED
    else:
        status = PARTIALLY_COMPENSATED
    return {"status": status, "steps": entries}
