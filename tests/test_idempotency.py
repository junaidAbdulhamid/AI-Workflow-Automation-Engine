"""Idempotency, deduplication, checkpoints and compensations against
PostgreSQL, with activities run in ActivityEnvironment.

A "retry" is simulated by running the activity again with the same
``workflow_id``/``activity_id`` (the operation identity) and a higher
``attempt``, exactly what Temporal does. Real e-mail is never involved: the
provider is the in-memory mock.
"""

from __future__ import annotations

import asyncio
import dataclasses
from datetime import timedelta

import pytest
from sqlalchemy import func, select, text
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from app.activities import batch as batch_module
from app.activities import records as records_module
from app.activities.batch import summarize_batch_activity
from app.activities.idempotency import provider_idempotency_key
from app.activities.notify import send_correction_activity, send_email_activity
from app.activities.records import delete_report_activity, save_report_activity
from app.db.models import (
    OP_COMPENSATED,
    OP_FAILED,
    OP_PENDING,
    OP_SUCCEEDED,
    OP_UNKNOWN,
    ActivityCheckpoint,
    OperationRecord,
    SavedReport,
)
from app.integrations import errors as ie
from app.integrations import factory
from app.integrations.errors import IntegrationError
from app.integrations.llm import MockLLMProvider
from app.integrations.notify import MOCK_EMAIL
from app.integrations.settings import get_ai_settings

WORKFLOW_ID = "dynamic-execution-test"


def env(activity_id: str, attempt: int = 1, **info) -> ActivityEnvironment:
    e = ActivityEnvironment()
    e.info = dataclasses.replace(
        e.info,
        workflow_id=WORKFLOW_ID,
        activity_id=activity_id,
        attempt=attempt,
        heartbeat_timeout=timedelta(seconds=10),
        **info,
    )
    return e


async def count(engine, model) -> int:
    async with engine.connect() as conn:
        return (
            await conn.execute(select(func.count()).select_from(model))
        ).scalar_one()


async def status(engine, activity_id: str) -> str | None:
    async with engine.connect() as conn:
        return (
            await conn.execute(
                select(OperationRecord.status).where(
                    OperationRecord.operation_key == f"{WORKFLOW_ID}/{activity_id}"
                )
            )
        ).scalar_one_or_none()


REPORT = {"title": "Q3 summary", "body": "Revenue grew."}
EMAIL = {"to": "ops@example.com", "subject": "Report ready", "body": "See the report."}


def compensation(step_id: str, outcome: str = "completed") -> dict:
    return {
        "forward_step_id": step_id,
        "forward_activity": "x",
        "forward_activity_type": "x.v1",
        "forward_outcome": outcome,
    }


# ------------------------------------------------- database side effects


async def test_retried_save_is_deduplicated(activity_db):
    first = await env("save").run(save_report_activity, REPORT)
    # The worker "crashed" after the commit, before Temporal recorded the
    # result: attempt 2 runs the same operation again.
    second = await env("save", attempt=2).run(save_report_activity, REPORT)
    assert second == first
    assert await count(activity_db, SavedReport) == 1
    assert await status(activity_db, "save") == OP_SUCCEEDED


async def test_concurrent_attempts_create_one_row(activity_db):
    # A timed-out attempt can still be running beside its retry.
    results = await asyncio.gather(
        *(env("save", attempt=i).run(save_report_activity, REPORT) for i in (1, 2, 3))
    )
    assert len({r["record_id"] for r in results}) == 1
    assert await count(activity_db, SavedReport) == 1


async def test_side_effect_and_ledger_commit_atomically(activity_db, monkeypatch):
    def crash(*_args, **_kwargs):
        raise RuntimeError("worker died mid-transaction")

    monkeypatch.setattr(records_module, "dump_step_output", crash)
    with pytest.raises(RuntimeError):
        await env("save").run(save_report_activity, REPORT)
    # Neither the report nor its ledger row survived the rollback...
    assert await count(activity_db, SavedReport) == 0
    assert await count(activity_db, OperationRecord) == 0
    monkeypatch.undo()
    # ...so the retry performs the write exactly once.
    await env("save", attempt=2).run(save_report_activity, REPORT)
    assert await count(activity_db, SavedReport) == 1


async def test_same_identity_with_a_different_request_is_refused(activity_db):
    await env("save").run(save_report_activity, REPORT)
    with pytest.raises(ApplicationError) as exc_info:
        await env("save", attempt=2).run(
            save_report_activity, {**REPORT, "body": "Different"}
        )
    assert exc_info.value.type == ie.IDEMPOTENCY_CONFLICT
    assert exc_info.value.non_retryable


async def test_compensation_deletes_and_is_idempotent(activity_db):
    await env("save").run(save_report_activity, REPORT)
    undo = env("compensate:save")
    first = await undo.run(delete_report_activity, compensation("save"))
    again = await env("compensate:save", attempt=2).run(
        delete_report_activity, compensation("save")
    )
    assert first["action"] == "undone" and again == first
    assert await count(activity_db, SavedReport) == 0
    assert await status(activity_db, "save") == OP_COMPENSATED


async def test_late_forward_attempt_after_compensation_is_refused(activity_db):
    """Ambiguous forward step: compensated before it (maybe) ran."""
    result = await env("compensate:save").run(
        delete_report_activity, compensation("save", "ambiguous")
    )
    assert result["action"] == "nothing_to_undo"
    # A zombie attempt of the forward step arrives afterwards.
    with pytest.raises(ApplicationError) as exc_info:
        await env("save", attempt=3).run(save_report_activity, REPORT)
    assert exc_info.value.type == ie.OPERATION_COMPENSATED
    assert exc_info.value.non_retryable
    assert await count(activity_db, SavedReport) == 0


async def test_database_outage_is_transient(activity_db, monkeypatch):
    from sqlalchemy.exc import OperationalError

    def broken_factory():
        def session():
            raise OperationalError("connect", {}, Exception("connection refused"))

        return session

    monkeypatch.setattr(records_module, "session_factory", broken_factory)
    with pytest.raises(ApplicationError) as exc_info:
        await env("save").run(save_report_activity, REPORT)
    assert exc_info.value.type == ie.TRANSIENT_SERVICE_ERROR
    assert not exc_info.value.non_retryable


# -------------------------------------------------- external side effects


async def test_email_is_sent_once_and_replayed_from_the_ledger(activity_db):
    first = await env("notify").run(send_email_activity, EMAIL)
    second = await env("notify", attempt=2).run(send_email_activity, EMAIL)
    assert second == first
    assert first["idempotency_key"] == provider_idempotency_key(f"{WORKFLOW_ID}/notify")
    assert len(MOCK_EMAIL.send_requests) == 1  # attempt 2 never called it
    assert len(MOCK_EMAIL.deliveries) == 1


async def test_lost_acknowledgement_is_reconciled_by_lookup(activity_db):
    MOCK_EMAIL.faults.append("lose_ack")
    with pytest.raises(ApplicationError) as exc_info:
        await env("notify").run(send_email_activity, EMAIL)
    assert exc_info.value.type == ie.NOTIFY_TIMEOUT
    assert not exc_info.value.non_retryable  # ambiguous: Temporal retries
    assert await status(activity_db, "notify") == OP_PENDING
    assert len(MOCK_EMAIL.deliveries) == 1  # it *was* accepted

    result = await env("notify", attempt=2).run(send_email_activity, EMAIL)
    assert result["message_id"] == MOCK_EMAIL.deliveries[0].message_id
    assert len(MOCK_EMAIL.send_requests) == 1  # reconciled, not resent
    assert await status(activity_db, "notify") == OP_SUCCEEDED


async def test_lost_acknowledgement_without_lookup_relies_on_the_key(activity_db):
    MOCK_EMAIL.supports_lookup = False
    MOCK_EMAIL.faults.append("lose_ack")
    with pytest.raises(ApplicationError):
        await env("notify").run(send_email_activity, EMAIL)
    await env("notify", attempt=2).run(send_email_activity, EMAIL)
    assert len(MOCK_EMAIL.send_requests) == 2  # resent...
    assert len(MOCK_EMAIL.deliveries) == 1  # ...and deduplicated by the provider


async def test_unknowable_outcome_requires_manual_intervention(activity_db):
    MOCK_EMAIL.supports_lookup = False
    MOCK_EMAIL.supports_idempotency_keys = False
    MOCK_EMAIL.faults.append("lose_ack")
    with pytest.raises(ApplicationError):
        await env("notify").run(send_email_activity, EMAIL)
    for attempt in (2, 3):
        with pytest.raises(ApplicationError) as exc_info:
            await env("notify", attempt=attempt).run(send_email_activity, EMAIL)
        assert exc_info.value.type == ie.OPERATION_OUTCOME_UNKNOWN
        assert exc_info.value.non_retryable
    assert await status(activity_db, "notify") == OP_UNKNOWN
    assert len(MOCK_EMAIL.deliveries) == 1  # never sent twice


async def test_definite_rejection_is_recorded_as_failed(activity_db):
    MOCK_EMAIL.faults.append(
        IntegrationError(ie.NOTIFY_AUTH_ERROR, "bad credentials", retryable=False)
    )
    with pytest.raises(ApplicationError) as exc_info:
        await env("notify").run(send_email_activity, EMAIL)
    assert exc_info.value.type == ie.NOTIFY_AUTH_ERROR
    assert exc_info.value.non_retryable
    assert await status(activity_db, "notify") == OP_FAILED
    assert MOCK_EMAIL.deliveries == []


async def test_rate_limit_is_retryable_and_not_ambiguous(activity_db):
    MOCK_EMAIL.faults.append(
        IntegrationError(
            ie.NOTIFY_RATE_LIMITED, "slow down", retryable=True, retry_after=3
        )
    )
    with pytest.raises(ApplicationError) as exc_info:
        await env("notify").run(send_email_activity, EMAIL)
    assert not exc_info.value.non_retryable
    assert exc_info.value.next_retry_delay == timedelta(seconds=3)
    await env("notify", attempt=2).run(send_email_activity, EMAIL)
    assert len(MOCK_EMAIL.deliveries) == 1


async def test_disabled_notifications_are_unsupported(activity_db, monkeypatch):
    monkeypatch.setenv("NOTIFY_PROVIDER", "disabled")
    get_ai_settings.cache_clear()
    with pytest.raises(ApplicationError) as exc_info:
        await env("notify").run(send_email_activity, EMAIL)
    assert exc_info.value.type == ie.UNSUPPORTED_OPERATION
    assert exc_info.value.non_retryable


async def test_invalid_recipient_is_rejected_before_any_side_effect(activity_db):
    with pytest.raises(ApplicationError) as exc_info:
        await env("notify").run(
            send_email_activity, {**EMAIL, "to": "a@example.com\r\nBcc: b@x.io"}
        )
    assert exc_info.value.type == "InvalidStepInput"
    assert await count(activity_db, OperationRecord) == 0


async def test_correction_compensates_a_sent_email_once(activity_db):
    await env("notify").run(send_email_activity, EMAIL)
    first = await env("compensate:notify").run(
        send_correction_activity, compensation("notify")
    )
    again = await env("compensate:notify", attempt=2).run(
        send_correction_activity, compensation("notify")
    )
    assert first["action"] == "corrected" and again == first
    kinds = [m.kind for m in MOCK_EMAIL.deliveries]
    assert kinds == ["message", "correction"]
    assert MOCK_EMAIL.deliveries[1].to == EMAIL["to"]
    assert await status(activity_db, "notify") == OP_COMPENSATED
    # A late retry of the forward step does not send again.
    with pytest.raises(ApplicationError) as exc_info:
        await env("notify", attempt=4).run(send_email_activity, EMAIL)
    assert exc_info.value.type == ie.OPERATION_COMPENSATED


async def test_correction_for_an_unsent_email_does_nothing(activity_db):
    MOCK_EMAIL.faults.append(
        IntegrationError(ie.NOTIFY_UNAVAILABLE, "503", retryable=True)
    )
    with pytest.raises(ApplicationError):
        await env("notify").run(send_email_activity, EMAIL)  # left pending
    result = await env("compensate:notify").run(
        send_correction_activity, compensation("notify", "ambiguous")
    )
    assert result["action"] == "nothing_to_undo"  # lookup: never accepted
    assert MOCK_EMAIL.deliveries == []


# ---------------------------------------------------- checkpointed batch

DOCS = {
    "documents": [
        {"id": f"doc-{i}", "text": f"Document {i} says something useful. " * 3}
        for i in range(4)
    ],
    "max_words": 20,
}


@pytest.fixture
def batch_llm(monkeypatch) -> MockLLMProvider:
    provider = MockLLMProvider()
    monkeypatch.setattr(batch_module.factory, "build_llm_provider", lambda: provider)
    return provider


async def test_batch_persists_before_reporting_progress(
    activity_db, batch_llm, monkeypatch
):
    events: list[tuple[str, int]] = []
    real_save = batch_module._save_checkpoint

    async def tracked_save(key, index, result):
        stored = await real_save(key, index, result)
        events.append(("saved", index))
        return stored

    monkeypatch.setattr(batch_module, "_save_checkpoint", tracked_save)
    e = env("batch")
    e.on_heartbeat = lambda *d: events.append(("progress", d[0]["next_index"]))
    out = await e.run(summarize_batch_activity, DOCS)

    assert [s["id"] for s in out["summaries"]] == [d["id"] for d in DOCS["documents"]]
    assert (out["resumed_from"], out["processed_this_attempt"]) == (0, 4)
    for i, event in enumerate(events):
        if event[0] == "progress" and event[1] > 0:
            # Reported progress k always follows the checkpoint of item k-1.
            assert ("saved", event[1] - 1) in events[:i]
    assert await count(activity_db, ActivityCheckpoint) == 4


async def test_batch_resumes_from_heartbeat_details(activity_db, batch_llm):
    first = await env("batch").run(summarize_batch_activity, DOCS)
    # Forget item 3 as if attempt 1 died before writing it.
    async with activity_db.begin() as conn:
        await conn.execute(
            text("DELETE FROM activity_checkpoints WHERE item_index = 3")
        )
    batch_llm.calls.clear()

    retry = env("batch", attempt=2, heartbeat_details=[{"next_index": 3, "total": 4}])
    out = await retry.run(summarize_batch_activity, DOCS)
    assert out["resumed_from"] == 3
    assert batch_llm.calls == ["summarize"]  # only the missing item
    assert out["summaries"] == first["summaries"]


async def test_batch_never_trusts_progress_beyond_stored_checkpoints(
    activity_db, batch_llm
):
    await env("batch").run(summarize_batch_activity, DOCS)
    async with activity_db.begin() as conn:
        await conn.execute(
            text("DELETE FROM activity_checkpoints WHERE item_index = 1")
        )
    batch_llm.calls.clear()
    retry = env("batch", attempt=2, heartbeat_details=[{"next_index": 4, "total": 4}])
    out = await retry.run(summarize_batch_activity, DOCS)
    # Item 1 is missing, so it restarts there; items 2-3 come back from their
    # existing checkpoints (ON CONFLICT DO NOTHING keeps the first result).
    assert out["resumed_from"] == 1
    assert len(batch_llm.calls) == 3
    assert await count(activity_db, ActivityCheckpoint) == 4


async def test_batch_ignores_progress_for_a_different_input(activity_db, batch_llm):
    retry = env("batch", attempt=2, heartbeat_details=[{"next_index": 2, "total": 9}])
    out = await retry.run(summarize_batch_activity, DOCS)
    assert out["resumed_from"] == 0


async def test_batch_never_reuses_checkpoints_of_a_different_input(
    activity_db, batch_llm
):
    """Regression: same operation identity, new documents (e.g. after a reset)."""
    await env("batch").run(summarize_batch_activity, DOCS)
    other = {
        "documents": [
            {"id": f"new-{i}", "text": f"Fresh text {i} about rockets. " * 3}
            for i in range(4)
        ],
        "max_words": 20,
    }
    batch_llm.calls.clear()
    retry = env("batch", attempt=2, heartbeat_details=[{"next_index": 4, "total": 4}])
    out = await retry.run(summarize_batch_activity, other)
    assert [s["id"] for s in out["summaries"]] == [d["id"] for d in other["documents"]]
    assert out["resumed_from"] == 0
    assert len(batch_llm.calls) == 4


async def test_batch_llm_quota_is_non_retryable(activity_db, monkeypatch):
    provider = MockLLMProvider(
        failures={
            "summarize": IntegrationError(
                ie.LLM_QUOTA_EXCEEDED, "quota", retryable=False
            )
        }
    )
    monkeypatch.setattr(factory, "build_llm_provider", lambda: provider)
    with pytest.raises(ApplicationError) as exc_info:
        await env("batch").run(summarize_batch_activity, DOCS)
    assert exc_info.value.type == ie.LLM_QUOTA_EXCEEDED
    assert exc_info.value.non_retryable
