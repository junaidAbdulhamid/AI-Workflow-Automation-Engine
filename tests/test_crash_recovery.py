"""Worker crash recovery with a real process kill.

A separate worker process runs ``llm.summarize_batch`` with a per-item delay
and is killed with SIGKILL partway through, with no graceful shutdown. The
server notices the missing heartbeats and schedules attempt 2 on an
in-process worker. Attempt 2 reads the recorded heartbeat details, reloads
the persisted checkpoints, and processes only the remaining items.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
import time
import uuid

import pytest
from sqlalchemy import func, select
from temporalio.api.enums.v1 import TimeoutType
from temporalio.worker import Worker

from app.activities import batch as batch_module
from app.db.models import ActivityCheckpoint
from app.integrations.llm import MockLLMProvider
from app.registry.activities import worker_activities
from app.workflows.dynamic_types import DynamicWorkflowResult
from app.workflows.dynamic_workflow import DynamicWorkflow

from .conftest import REPO_ROOT, TEST_DATABASE_URL
from .test_failure_recovery_workflow import snapshot_of, start

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="uses SIGKILL on a child process"
)

TOTAL = 8
BATCH_INPUT = {
    "documents": [
        {"id": f"doc-{i}", "text": f"Document {i} reports steady growth. " * 4}
        for i in range(TOTAL)
    ],
    "max_words": 20,
}


async def checkpoints(engine, key: str) -> int:
    async with engine.connect() as conn:
        return (
            await conn.execute(
                select(func.count())
                .select_from(ActivityCheckpoint)
                .where(ActivityCheckpoint.operation_key.startswith(key + "#"))
            )
        ).scalar_one()


async def recorded_next_index(handle) -> int:
    """Progress the *server* holds for the pending attempt (0 if none)."""
    description = await handle.describe()
    for pending in description.raw_description.pending_activities:
        payloads = pending.heartbeat_details.payloads
        if payloads:
            return int(json.loads(payloads[0].data)["next_index"])
    return 0


async def test_killed_worker_resumes_batch_from_checkpoint(
    local_env, activity_db, monkeypatch
):
    address = local_env.client.service_client.config.target_host
    task_queue = f"crash-{uuid.uuid4()}"
    snapshot = snapshot_of(
        {"steps": [{"id": "batch", "activity": "llm.summarize_batch"}]},
        heartbeat_seconds=2,  # crash detected ~2s after the kill
    )
    handle = await start(local_env, snapshot, BATCH_INPUT, task_queue)
    key = f"{handle.id}/batch"

    env = {
        **os.environ,
        "DATABASE_URL": TEST_DATABASE_URL,
        "BATCH_ITEM_DELAY_SECONDS": "0.4",
        "PYTHONUNBUFFERED": "1",
    }
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "tests.crash_worker",
        address,
        task_queue,
        cwd=REPO_ROOT,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 60
        # Kill once the server has recorded progress (heartbeat sends are
        # throttled, so the server's view lags the checkpoints).
        while await recorded_next_index(handle) < 2:
            assert proc.returncode is None, "crash worker exited early"
            assert time.monotonic() < deadline, "crash worker made no progress"
            await asyncio.sleep(0.1)
    finally:
        proc.send_signal(signal.SIGKILL)  # a crash: no drain, no cleanup
        await proc.wait()
    persisted_at_crash = await checkpoints(activity_db, key)
    assert persisted_at_crash < TOTAL

    llm = MockLLMProvider()
    monkeypatch.setattr(batch_module.factory, "build_llm_provider", lambda: llm)
    async with Worker(
        local_env.client,
        task_queue=task_queue,
        workflows=[DynamicWorkflow],
        activities=worker_activities(),
    ):
        result: DynamicWorkflowResult = await asyncio.wait_for(handle.result(), 60)

    output = result.output
    assert [s["id"] for s in output["summaries"]] == [
        d["id"] for d in BATCH_INPUT["documents"]
    ]
    # Attempt 2 resumed from the recorded progress, not from the start. The
    # recorded progress may lag the checkpoints (throttled heartbeats).
    assert 2 <= output["resumed_from"] <= persisted_at_crash
    assert output["processed_this_attempt"] == TOTAL - output["resumed_from"]
    assert len(llm.calls) == TOTAL - output["resumed_from"]
    assert await checkpoints(activity_db, key) == TOTAL

    # The history shows the crash was detected by the heartbeat timeout.
    history = await handle.fetch_history()
    started = [
        e.activity_task_started_event_attributes
        for e in history.events
        if e.HasField("activity_task_started_event_attributes")
    ]
    assert [s.attempt for s in started] == [2]  # attempt 1's start is folded in
    last_failure = started[0].last_failure
    assert (
        last_failure.timeout_failure_info.timeout_type
        == TimeoutType.TIMEOUT_TYPE_HEARTBEAT
    )
