"""Module 2.1 DynamicWorkflow integration tests on a real Temporal dev server:
retries, timeouts, heartbeats, cancellation and Saga compensation.

Paid providers are mocks (conftest). Failures are injected by registering a
stub under a real activity type name. Tests that run the real database
activities use the ``activity_db`` fixture (skipped without PostgreSQL).
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import uuid
from typing import Any

import pytest
from sqlalchemy import func, select
from temporalio import activity
from temporalio.client import WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import ApplicationError, CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from app.activities.heartbeat import heartbeating
from app.db.models import OP_COMPENSATED, OperationRecord, SavedReport
from app.integrations import errors as ie
from app.integrations.notify import MOCK_EMAIL
from app.integrations.settings import get_ai_settings
from app.registry.activities import worker_activities
from app.registry.definitions import WorkflowDefinition, build_snapshot
from app.workflows.dynamic_types import (
    COMPENSATED,
    COMPENSATION_FAILED,
    NOTHING_TO_COMPENSATE,
    PARTIALLY_COMPENSATED,
    STEP_FAILED_ERROR,
    DefinitionSnapshot,
    DynamicWorkflowInput,
    DynamicWorkflowResult,
)
from app.workflows.dynamic_workflow import DynamicWorkflow

from .test_failure_policies import SAGA_DEFINITION

SAGA_INPUT = {
    "text": "Acme Corp grew revenue 12% while cutting costs. " * 3,
    "title": "Acme quarterly note",
    "recipient": "ops@example.com",
}
FAST = {"retry_initial_interval_seconds": 0.05, "retry_maximum_interval_seconds": 0.1}


def snapshot_of(definition: dict, **step_overrides) -> DefinitionSnapshot:
    snapshot = build_snapshot(
        workflow_id="wf",
        name="t",
        version=1,
        definition=WorkflowDefinition.model_validate(definition),
    )
    steps = []
    for step in snapshot.steps:
        step = dataclasses.replace(step, **{**FAST, **step_overrides})
        if step.compensation is not None:
            step.compensation = dataclasses.replace(step.compensation, **FAST)
        steps.append(step)
    snapshot.steps = steps
    return snapshot


def saga_with_failing_final_step() -> dict:
    definition = json.loads(json.dumps(SAGA_DEFINITION))
    definition["steps"].append(
        {
            "id": "final",
            "activity": "llm.classify",
            "input": {"text": "$steps.summary.summary", "labels": ["ok", "not-ok"]},
        }
    )
    return definition


def replacing(*stubs) -> list:
    names = {activity._Definition.must_from_callable(s).name for s in stubs}
    keep = [
        a
        for a in worker_activities()
        if activity._Definition.must_from_callable(a).name not in names
    ]
    return [*keep, *stubs]


async def start(
    env: WorkflowEnvironment, snapshot, payload, task_queue: str
) -> WorkflowHandle:
    return await env.client.start_workflow(
        DynamicWorkflow.run,
        DynamicWorkflowInput(execution_id="exec", definition=snapshot, input=payload),
        id=f"dynamic-execution-{uuid.uuid4()}",
        task_queue=task_queue,
        result_type=DynamicWorkflowResult,
    )


async def run(env, snapshot, payload, activities=None, *, workflows_only=False):
    """Run to completion; return (result | failure cause, handle).

    The handle gets a ``saga`` attribute: the ``compensation`` query's answer,
    asked while the worker is still running (queries need a worker).
    """
    task_queue = f"fr-{uuid.uuid4()}"
    async with Worker(
        env.client,
        task_queue=task_queue,
        workflows=[DynamicWorkflow],
        activities=[] if workflows_only else (activities or worker_activities()),
    ):
        handle = await start(env, snapshot, payload, task_queue)
        try:
            outcome: Any = await handle.result()
        except WorkflowFailureError as err:
            outcome = err.cause
        handle.saga = await handle.query(DynamicWorkflow.compensation)  # type: ignore[attr-defined]
        return outcome, handle


def failure_details(cause: BaseException) -> dict[str, Any]:
    assert isinstance(cause, ApplicationError), cause
    assert cause.type == STEP_FAILED_ERROR
    return cause.details[0]


async def count(engine, model) -> int:
    async with engine.connect() as conn:
        return (
            await conn.execute(select(func.count()).select_from(model))
        ).scalar_one()


SINGLE_SUMMARY = {
    "steps": [
        {
            "id": "summary",
            "activity": "llm.summarize",
            "input": {"text": "Some text to summarise for the test.", "max_words": 20},
        }
    ]
}


# ------------------------------------------------------------- retries


async def test_transient_failures_then_success(local_env):
    from app.activities.llm import summarize_activity as real

    attempts: list[int] = []

    @activity.defn(name="llm.summarize.v1")
    async def flaky(payload: dict) -> dict:
        attempts.append(activity.info().attempt)
        if activity.info().attempt < 3:
            raise ApplicationError("connection reset", type=ie.TRANSIENT_SERVICE_ERROR)
        return await real(payload)

    result, _ = await run(local_env, snapshot_of(SINGLE_SUMMARY), {}, replacing(flaky))
    assert attempts == [1, 2, 3]
    assert isinstance(result, DynamicWorkflowResult) and result.output["summary"]


async def test_permanent_failure_is_not_retried_and_needs_no_compensation(local_env):
    attempts: list[int] = []

    # Raised without non_retryable=True: the frozen policy alone decides.
    @activity.defn(name="records.save_report.v1")
    async def conflict(payload: dict) -> dict:
        attempts.append(activity.info().attempt)
        raise ApplicationError("same key, other request", type=ie.IDEMPOTENCY_CONFLICT)

    cause, _ = await run(
        local_env, snapshot_of(SAGA_DEFINITION), SAGA_INPUT, replacing(conflict)
    )
    assert attempts == [1]
    details = failure_details(cause)
    assert details["failed_step"] == "save"
    assert details["original_error"]["type"] == ie.IDEMPOTENCY_CONFLICT
    # The save provably did nothing, so nothing is compensated.
    assert details["compensation"] == {"status": NOTHING_TO_COMPENSATE, "steps": []}


async def test_retry_exhaustion_compensates_the_ambiguous_step(local_env, activity_db):
    attempts: list[int] = []

    @activity.defn(name="records.save_report.v1")
    async def flaky_db(payload: dict) -> dict:
        attempts.append(activity.info().attempt)
        raise ApplicationError("db hiccup", type=ie.TRANSIENT_SERVICE_ERROR)

    cause, _ = await run(
        local_env, snapshot_of(SAGA_DEFINITION), SAGA_INPUT, replacing(flaky_db)
    )
    assert attempts == [1, 2, 3, 4, 5]  # db-write@v1: 5 attempts
    details = failure_details(cause)
    [entry] = details["compensation"]["steps"]
    # A transient failure may have committed: compensate, idempotently.
    assert entry["forward_outcome"] == "ambiguous"
    assert entry["result"]["action"] == "nothing_to_undo"
    assert details["compensation"]["status"] == COMPENSATED


# ------------------------------------------------------------- timeouts


async def test_start_to_close_timeout_is_retried_then_fails(local_env):
    attempts: list[int] = []

    @activity.defn(name="llm.summarize.v1")
    async def hangs(payload: dict) -> dict:
        attempts.append(activity.info().attempt)
        await asyncio.sleep(30)
        return {}

    snapshot = snapshot_of(
        SINGLE_SUMMARY,
        start_to_close_seconds=1,
        heartbeat_seconds=None,
        schedule_to_close_seconds=None,
        retry_max_attempts=2,
    )
    cause, _ = await run(local_env, snapshot, {}, replacing(hangs))
    assert attempts == [1, 2]
    assert "StartToClose" in cause.message or "timeout" in cause.message.lower()


async def test_heartbeat_timeout_resumes_from_details_while_zombie_runs(local_env):
    """Attempt 1 stops heartbeating; attempt 2 gets its recorded details.

    It also shows that a timeout does not terminate the timed-out attempt:
    attempt 1 is still running when attempt 2 completes.
    """
    state: dict[str, Any] = {"zombie_finished": False}

    @activity.defn(name="llm.summarize.v1")
    async def stalls(payload: dict) -> dict:
        info = activity.info()
        if info.attempt == 1:
            activity.heartbeat({"next_index": 7, "total": 10})
            try:
                await asyncio.sleep(4)  # no heartbeats: the server gives up
            finally:
                state["zombie_finished"] = True
            return {}
        state["resumed_details"] = list(info.heartbeat_details)
        state["zombie_finished_when_retry_ran"] = state["zombie_finished"]
        return {
            "summary": "resumed",
            "key_points": [],
            "word_count": 1,
            "model": "stub",
        }

    snapshot = snapshot_of(
        SINGLE_SUMMARY, heartbeat_seconds=1, start_to_close_seconds=30
    )
    result, _ = await run(local_env, snapshot, {}, replacing(stalls))
    assert result.output["summary"] == "resumed"
    assert state["resumed_details"] == [{"next_index": 7, "total": 10}]
    assert state["zombie_finished_when_retry_ran"] is False


async def test_schedule_to_close_bounds_total_retry_time(local_env):
    attempts: list[int] = []

    @activity.defn(name="llm.summarize.v1")
    async def always_down(payload: dict) -> dict:
        attempts.append(activity.info().attempt)
        raise ApplicationError("503", type=ie.LLM_UNAVAILABLE)

    snapshot = snapshot_of(
        SINGLE_SUMMARY,
        retry_max_attempts=6,
        retry_initial_interval_seconds=1,
        retry_maximum_interval_seconds=1,
        schedule_to_close_seconds=2.5,
    )
    cause, _ = await run(local_env, snapshot, {}, replacing(always_down))
    assert 2 <= len(attempts) < 6  # the budget, not the attempt count, ended it
    assert isinstance(cause, ApplicationError)


async def test_schedule_to_start_timeout_when_no_worker_polls(local_env):
    snapshot = snapshot_of(SINGLE_SUMMARY, schedule_to_start_seconds=1)
    cause, _ = await run(local_env, snapshot, {}, workflows_only=True)
    assert "ScheduleToStart" in cause.message


# ---------------------------------------------------------------- Saga


def stub_classify_failure():
    @activity.defn(name="llm.classify.v1")
    async def classify_denied(payload: dict) -> dict:
        raise ApplicationError(
            "provider rejected the credentials", type=ie.LLM_AUTH_ERROR
        )

    return classify_denied


async def test_successful_compensation_in_reverse_order(local_env, activity_db):
    cause, handle = await run(
        local_env,
        snapshot_of(saga_with_failing_final_step()),
        SAGA_INPUT,
        replacing(stub_classify_failure()),
    )
    details = failure_details(cause)
    # The original failure is preserved...
    assert cause.message.startswith("Step 'final' (llm.classify) failed:")
    assert "provider rejected the credentials" in cause.message
    assert details["failed_step"] == "final"
    assert details["original_error"]["type"] == ie.LLM_AUTH_ERROR
    assert [s["step_id"] for s in details["completed_steps"]] == [
        "summary",
        "save",
        "notify",
    ]
    # ...and compensation ran newest first.
    compensation = details["compensation"]
    assert compensation["status"] == COMPENSATED
    assert [s["step_id"] for s in compensation["steps"]] == ["notify", "save"]
    assert [s["result"]["action"] for s in compensation["steps"]] == [
        "corrected",
        "undone",
    ]
    assert await count(activity_db, SavedReport) == 0
    assert [m.kind for m in MOCK_EMAIL.deliveries] == ["message", "correction"]
    async with activity_db.connect() as conn:
        statuses = (
            await conn.execute(
                select(OperationRecord.status).where(
                    OperationRecord.operation_key.in_(
                        [f"{handle.id}/save", f"{handle.id}/notify"]
                    )
                )
            )
        ).scalars()
        assert set(statuses) == {OP_COMPENSATED}
    # The outcome is also queryable after the workflow closed.
    assert handle.saga == compensation


async def test_partial_compensation(local_env, activity_db):
    @activity.defn(name="notify.send_correction.v1")
    async def correction_down(payload: dict) -> dict:
        raise ApplicationError("provider gone", type=ie.NOTIFY_AUTH_ERROR)

    cause, _ = await run(
        local_env,
        snapshot_of(saga_with_failing_final_step()),
        SAGA_INPUT,
        replacing(stub_classify_failure(), correction_down),
    )
    compensation = failure_details(cause)["compensation"]
    assert compensation["status"] == PARTIALLY_COMPENSATED
    notify, save = compensation["steps"]
    assert notify["status"] == "FAILED"
    assert notify["error"]["type"] == ie.NOTIFY_AUTH_ERROR
    assert save["status"] == "COMPENSATED"  # a failure does not stop the rest
    assert await count(activity_db, SavedReport) == 0


async def test_failed_compensation_keeps_the_original_failure(local_env, activity_db):
    attempts: list[int] = []

    @activity.defn(name="records.delete_report.v1")
    async def delete_down(payload: dict) -> dict:
        attempts.append(activity.info().attempt)
        raise ApplicationError("db down", type=ie.TRANSIENT_SERVICE_ERROR)

    @activity.defn(name="notify.send_correction.v1")
    async def correction_down(payload: dict) -> dict:
        raise ApplicationError("provider gone", type=ie.NOTIFY_AUTH_ERROR)

    cause, _ = await run(
        local_env,
        snapshot_of(saga_with_failing_final_step()),
        SAGA_INPUT,
        replacing(stub_classify_failure(), delete_down, correction_down),
    )
    details = failure_details(cause)
    assert details["compensation"]["status"] == COMPENSATION_FAILED
    assert attempts == [1, 2, 3, 4, 5, 6]  # bounded: compensation@v1
    assert details["original_error"]["type"] == ie.LLM_AUTH_ERROR
    assert "provider rejected the credentials" in cause.message
    assert await count(activity_db, SavedReport) == 1  # left for an operator


async def test_ambiguous_external_outcome_is_compensated_or_escalated(
    local_env, activity_db
):
    """Acknowledgement lost, provider can't be asked: escalate, don't guess."""
    MOCK_EMAIL.supports_lookup = False
    MOCK_EMAIL.supports_idempotency_keys = False
    MOCK_EMAIL.faults.append("lose_ack")

    cause, _ = await run(local_env, snapshot_of(SAGA_DEFINITION), SAGA_INPUT)
    details = failure_details(cause)
    assert details["failed_step"] == "notify"
    assert details["original_error"]["type"] == ie.OPERATION_OUTCOME_UNKNOWN
    notify, save = details["compensation"]["steps"]
    assert notify["forward_outcome"] == "ambiguous"
    assert notify["error"]["type"] == ie.OPERATION_OUTCOME_UNKNOWN
    assert save["status"] == "COMPENSATED"
    assert details["compensation"]["status"] == PARTIALLY_COMPENSATED
    assert len(MOCK_EMAIL.deliveries) == 1  # sent once, never duplicated


async def test_step_that_provably_did_nothing_is_not_compensated(
    local_env, activity_db, monkeypatch
):
    monkeypatch.setenv("NOTIFY_PROVIDER", "disabled")
    get_ai_settings.cache_clear()
    cause, _ = await run(local_env, snapshot_of(SAGA_DEFINITION), SAGA_INPUT)
    details = failure_details(cause)
    assert details["original_error"]["type"] == ie.UNSUPPORTED_OPERATION
    assert [s["step_id"] for s in details["compensation"]["steps"]] == ["save"]


async def test_lost_acknowledgement_in_a_workflow_sends_once(local_env, activity_db):
    MOCK_EMAIL.faults.append("lose_ack")
    result, _ = await run(local_env, snapshot_of(SAGA_DEFINITION), SAGA_INPUT)
    assert isinstance(result, DynamicWorkflowResult)
    assert result.output["message_id"] == MOCK_EMAIL.deliveries[0].message_id
    assert len(MOCK_EMAIL.send_requests) == 1  # attempt 2 reconciled by lookup
    assert len(MOCK_EMAIL.deliveries) == 1


# --------------------------------------------------------- cancellation

CANCEL_DEFINITION = {
    "steps": [
        {
            "id": "save",
            "activity": "records.save_report",
            "input": {"title": "draft", "body": "draft body"},
            "compensation": {"activity": "records.delete_report"},
        },
        {
            "id": "summary",
            "activity": "llm.summarize",
            "input": {"text": "long running work", "max_words": 20},
        },
    ]
}


async def test_cancellation_stops_heartbeats_and_compensates(local_env, activity_db):
    events: list[str] = []
    started = asyncio.Event()

    @activity.defn(name="llm.summarize.v1")
    async def long_running(payload: dict) -> dict:
        try:
            async with heartbeating(0.2, {"stage": "working"}):
                started.set()
                await asyncio.sleep(60)
        except asyncio.CancelledError:
            events.append("cancelled")
            raise
        finally:
            leftover = [
                t
                for t in asyncio.all_tasks()
                if t.get_name() == "activity-heartbeat" and not t.done()
            ]
            events.append(f"heartbeat_tasks_left={len(leftover)}")
        return {}

    snapshot = snapshot_of(CANCEL_DEFINITION, heartbeat_seconds=1)
    task_queue = f"fr-{uuid.uuid4()}"
    async with Worker(
        local_env.client,
        task_queue=task_queue,
        workflows=[DynamicWorkflow],
        activities=replacing(long_running),
    ):
        handle = await start(local_env, snapshot, {}, task_queue)
        await asyncio.wait_for(started.wait(), 20)
        assert await count(activity_db, SavedReport) == 1
        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as exc_info:
            await handle.result()
        compensation = await handle.query(DynamicWorkflow.compensation)

    assert isinstance(exc_info.value.cause, CancelledError)
    # WAIT_CANCELLATION_COMPLETED: the activity acknowledged before the
    # workflow compensated, and its heartbeat task was cleaned up.
    assert events == ["cancelled", "heartbeat_tasks_left=0"]
    assert compensation["status"] == COMPENSATED
    assert [s["step_id"] for s in compensation["steps"]] == ["save"]
    assert await count(activity_db, SavedReport) == 0


# --------------------------------------------------------- determinism


async def test_compensated_history_replays_deterministically(local_env, activity_db):
    _, handle = await run(
        local_env,
        snapshot_of(saga_with_failing_final_step()),
        SAGA_INPUT,
        replacing(stub_classify_failure()),
    )
    history = await handle.fetch_history()
    replay = await Replayer(workflows=[DynamicWorkflow]).replay_workflow(
        history, raise_on_replay_failure=False
    )
    assert replay.replay_failure is None
