"""Worker crash during *parallel* graph execution, with a real process kill.

A separate worker process runs a graph with two ``llm.summarize_batch``
nodes in parallel (max_concurrency 2) and is killed with SIGKILL while both
are mid-batch. Nothing is drained or cleaned up. An in-process worker then
takes over: the workflow task replays the scheduler from history (the
parallel branches are rebuilt deterministically), each activity's heartbeat
timeout fires, and each retry resumes from its own recorded progress. The
fan-in node runs once both branches complete.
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
from temporalio.worker import Replayer, Worker

from app.activities import batch as batch_module
from app.integrations.llm import MockLLMProvider
from app.registry.activities import worker_activities
from app.workflows.dynamic_workflow import DynamicWorkflow
from app.workflows.graph_types import COMPLETED, GraphWorkflowInput, GraphWorkflowResult
from app.workflows.graph_workflow import GraphWorkflow

from .conftest import REPO_ROOT, TEST_DATABASE_URL
from .test_graph_workflow import apply_fast, graph

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="uses SIGKILL on a child process"
)

TOTAL = 6


def batch(prefix: str) -> dict:
    return {
        "documents": [
            {"id": f"{prefix}-{i}", "text": f"{prefix} document {i} grew. " * 4}
            for i in range(TOTAL)
        ],
        "max_words": 20,
    }


async def recorded_progress(handle) -> dict[str, int]:
    """next_index per pending activity, as the *server* holds it."""
    description = await handle.describe()
    progress = {}
    for pending in description.raw_description.pending_activities:
        payloads = pending.heartbeat_details.payloads
        if payloads:
            progress[pending.activity_id] = int(
                json.loads(payloads[0].data)["next_index"]
            )
    return progress


async def test_killed_worker_resumes_parallel_graph(
    local_env, activity_db, monkeypatch
):
    address = local_env.client.service_client.config.target_host
    task_queue = f"graph-crash-{uuid.uuid4()}"
    snapshot = graph(
        [
            {"id": "east", "activity": "llm.summarize_batch", "input": batch("east")},
            {"id": "west", "activity": "llm.summarize_batch", "input": batch("west")},
            {
                "id": "merge",
                "activity": "llm.summarize",
                "depends_on": ["east", "west"],
                "input": {"text": "$steps.east.summaries.0.summary"},
            },
        ],
        max_concurrency=2,
    )
    apply_fast(snapshot, heartbeat_seconds=2)  # crash detected ~2s after the kill
    handle = await local_env.client.start_workflow(
        GraphWorkflow.run,
        GraphWorkflowInput(execution_id="exec", definition=snapshot, input={}),
        id=f"dynamic-execution-{uuid.uuid4()}",
        task_queue=task_queue,
        result_type=GraphWorkflowResult,
    )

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
        # Kill once the server holds progress for *both* parallel branches.
        while True:
            progress = await recorded_progress(handle)
            if len(progress) == 2 and min(progress.values()) >= 1:
                break
            assert proc.returncode is None, "crash worker exited early"
            assert time.monotonic() < deadline, f"no parallel progress: {progress}"
            await asyncio.sleep(0.1)
    finally:
        proc.send_signal(signal.SIGKILL)  # a crash: no drain, no cleanup
        await proc.wait()
    assert set(progress) == {"east", "west"}  # both were running in parallel

    llm = MockLLMProvider()
    monkeypatch.setattr(batch_module.factory, "build_llm_provider", lambda: llm)
    async with Worker(
        local_env.client,
        task_queue=task_queue,
        workflows=[GraphWorkflow, DynamicWorkflow],
        activities=worker_activities(),
    ):
        result = await asyncio.wait_for(handle.result(), 90)

    assert all(n.status == COMPLETED for n in result.nodes)
    for branch in ("east", "west"):
        output = result.outputs[branch]
        assert [s["id"] for s in output["summaries"]] == [
            f"{branch}-{i}" for i in range(TOTAL)
        ]
        # Each branch resumed from its own recorded progress, not from 0.
        assert output["resumed_from"] >= progress[branch] >= 1
    # The fan-in ran exactly once, after both branches.
    nodes = {n.node_id: n for n in result.nodes}
    assert nodes["merge"].started_seq > max(
        nodes["east"].finished_seq, nodes["west"].finished_seq
    )

    # The whole history, crash included, replays deterministically.
    replay = await Replayer(workflows=[GraphWorkflow, DynamicWorkflow]).replay_workflow(
        await handle.fetch_history(), raise_on_replay_failure=False
    )
    assert replay.replay_failure is None
