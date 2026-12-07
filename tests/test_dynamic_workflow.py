"""DynamicWorkflow integration tests on a real Temporal dev server (no DB)."""

from __future__ import annotations

import dataclasses
import uuid

import pytest
from temporalio import activity
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from app.registry.activities import worker_activities
from app.registry.definitions import WorkflowDefinition, build_snapshot
from app.workflows.dynamic_types import (
    INVALID_DEFINITION_ERROR,
    STEP_FAILED_ERROR,
    DefinitionSnapshot,
    DynamicWorkflowInput,
    DynamicWorkflowResult,
)
from app.workflows.dynamic_workflow import DynamicWorkflow

from .conftest import RESEARCH_PIPELINE


def pipeline_snapshot(**retry_overrides) -> DefinitionSnapshot:
    snapshot = build_snapshot(
        workflow_id="wf-test",
        name="pipeline",
        version=1,
        definition=WorkflowDefinition.model_validate(RESEARCH_PIPELINE),
    )
    snapshot.steps = [dataclasses.replace(s, **retry_overrides) for s in snapshot.steps]
    return snapshot


async def run(env: WorkflowEnvironment, activities, snapshot, company="Acme Corp"):
    task_queue = f"dyn-{uuid.uuid4()}"
    workflow_id = f"dyn-{uuid.uuid4()}"
    async with Worker(
        env.client,
        task_queue=task_queue,
        workflows=[DynamicWorkflow],
        activities=activities,
    ):
        result = await env.client.execute_workflow(
            DynamicWorkflow.run,
            DynamicWorkflowInput(
                execution_id="exec-1",
                definition=snapshot,
                input={"company_name": company},
            ),
            id=workflow_id,
            task_queue=task_queue,
            result_type=DynamicWorkflowResult,
        )
    return result, workflow_id


async def test_steps_run_sequentially_passing_outputs(local_env):
    result, _ = await run(local_env, worker_activities(), pipeline_snapshot())

    assert [s.step_id for s in result.steps] == ["research", "analyze", "report"]
    research, analyze, report = (s.output for s in result.steps)
    assert research["company_name"] == "Acme Corp"
    assert analyze["profile"] == research  # step 2 received step 1's output
    assert report["score"] == analyze["score"]
    assert result.output == report
    assert result.output["title"] == "Company Analysis Report: Acme Corp"


async def test_failed_step_fails_workflow_with_partial_results(local_env):
    @activity.defn(name="dynamic.analyze_research")
    async def broken_analysis(payload: dict) -> dict:
        raise ApplicationError("analysis model exploded", non_retryable=True)

    activities = [
        a for a in worker_activities() if a.__name__ != "analyze_research_step"
    ]
    with pytest.raises(WorkflowFailureError) as exc_info:
        await run(local_env, [*activities, broken_analysis], pipeline_snapshot())

    cause = exc_info.value.cause
    assert isinstance(cause, ApplicationError)
    assert cause.type == STEP_FAILED_ERROR
    assert (
        "Step 'analyze' (analyze_research) failed: analysis model exploded"
        in cause.message
    )
    details = cause.details[0]
    assert details["failed_step"] == "analyze"
    assert [s["step_id"] for s in details["completed_steps"]] == ["research"]


async def test_retries_are_bounded_by_snapshot(local_env):
    attempts: list[int] = []

    @activity.defn(name="dynamic.research_company")
    async def flaky_research(payload: dict) -> dict:
        attempts.append(activity.info().attempt)
        raise RuntimeError("upstream timeout")

    activities = [
        a for a in worker_activities() if a.__name__ != "research_company_step"
    ]
    snapshot = pipeline_snapshot(
        retry_initial_interval_seconds=0.1,
        retry_maximum_interval_seconds=0.2,
        retry_max_attempts=3,
    )
    with pytest.raises(WorkflowFailureError):
        await run(local_env, [*activities, flaky_research], snapshot)
    assert attempts == [1, 2, 3]


async def test_simulated_upstream_failure_exhausts_retries(local_env):
    snapshot = pipeline_snapshot(
        retry_initial_interval_seconds=0.1, retry_maximum_interval_seconds=0.2
    )
    with pytest.raises(WorkflowFailureError) as exc_info:
        await run(local_env, worker_activities(), snapshot, company="simulate-failure")
    assert "Simulated upstream research outage" in exc_info.value.cause.message


async def test_empty_definition_is_rejected_by_workflow(local_env):
    snapshot = pipeline_snapshot()
    snapshot.steps = []
    with pytest.raises(WorkflowFailureError) as exc_info:
        await run(local_env, worker_activities(), snapshot)
    assert exc_info.value.cause.type == INVALID_DEFINITION_ERROR


async def test_completed_history_replays_deterministically(local_env):
    _, workflow_id = await run(local_env, worker_activities(), pipeline_snapshot())
    history = await local_env.client.get_workflow_handle(workflow_id).fetch_history()
    replay = await Replayer(workflows=[DynamicWorkflow]).replay_workflow(
        history, raise_on_replay_failure=False
    )
    assert replay.replay_failure is None
