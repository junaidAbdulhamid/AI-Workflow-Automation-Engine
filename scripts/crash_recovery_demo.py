"""Manual worker-termination and recovery experiment (Module 2.1).

Starts a DynamicWorkflow running ``llm.summarize_batch`` over the 12 documents
in examples/batch_summary_workflow.json, then watches it. Each line shows the
attempt the server is running and the progress it has recorded from
heartbeats. Kill the worker with ``kill -9`` while it runs, restart it, and
watch attempt 2 resume where attempt 1's recorded progress stopped.

Usage (see README, "Manual crash-recovery experiment"):
    python -m scripts.crash_recovery_demo            # start and watch
    python -m scripts.crash_recovery_demo --watch ID # watch an existing run

Requires the worker running with BATCH_ITEM_DELAY_SECONDS set (e.g. 2), and
PostgreSQL migrated (checkpoints are stored there). Uses the mock LLM unless
the worker is configured otherwise.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from temporalio.api.enums.v1 import PendingActivityState
from temporalio.client import Client, WorkflowFailureError
from temporalio.service import RPCError

from app.config import TemporalSettings
from app.registry.activities import get_activity
from app.registry.definitions import (
    WorkflowDefinition,
    build_snapshot,
    validate_execution_input,
)
from app.temporal.client import get_client
from app.workflows.dynamic_types import (
    DynamicWorkflowInput,
    DynamicWorkflowResult,
)
from app.workflows.dynamic_workflow import DynamicWorkflow

EXAMPLE = (
    Path(__file__).resolve().parent.parent
    / "examples"
    / ("batch_summary_workflow.json")
)


async def start(client: Client, settings: TemporalSettings) -> str:
    example = json.loads(EXAMPLE.read_text())
    definition = WorkflowDefinition.model_validate(example["definition"])
    snapshot = build_snapshot(
        workflow_id="crash-demo", name=example["name"], version=1, definition=definition
    )
    first = get_activity("llm.summarize_batch")
    assert first is not None
    payload = validate_execution_input(definition, first, example["example_input"])
    workflow_id = f"crash-demo-{uuid.uuid4().hex[:8]}"
    await client.start_workflow(
        DynamicWorkflow.run,
        DynamicWorkflowInput(
            execution_id=workflow_id, definition=snapshot, input=payload
        ),
        id=workflow_id,
        task_queue=settings.task_queue,
    )
    return workflow_id


def _progress(pending) -> str:
    payloads = pending.heartbeat_details.payloads
    if not payloads:
        return "no progress recorded yet"
    details = json.loads(payloads[0].data)
    return f"recorded progress {details['next_index']}/{details['total']}"


async def watch(client: Client, workflow_id: str) -> int:
    handle = client.get_workflow_handle(workflow_id, result_type=DynamicWorkflowResult)
    last = ""
    while True:
        description = await handle.describe()
        if description.status is not None and description.status.name != "RUNNING":
            break
        pending = description.raw_description.pending_activities
        line = (
            f"attempt {pending[0].attempt} "
            f"({PendingActivityState.Name(pending[0].state)}): "
            f"{_progress(pending[0])}"
            if pending
            else "no pending activity"
        )
        if line != last:
            print(line, flush=True)
            last = line
        await asyncio.sleep(0.5)
    try:
        result = await handle.result()
    except WorkflowFailureError as err:
        print(f"Workflow failed: {err.cause}")
        return 1
    output = result.output
    print(
        f"Completed: {output['total']} summaries; the final attempt resumed at "
        f"item {output['resumed_from']} and processed "
        f"{output['processed_this_attempt']}."
    )
    return 0


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--watch", metavar="WORKFLOW_ID", help="watch an existing run")
    args = parser.parse_args()
    settings = TemporalSettings.from_env()
    try:
        client = await get_client(settings)
        workflow_id = args.watch or await start(client, settings)
    except (RuntimeError, RPCError) as err:
        print(f"Error: could not reach Temporal at {settings.address}: {err}")
        return 1
    if not args.watch:
        print(f"Started {workflow_id}. Kill the worker with `kill -9` while it runs.")
    return await watch(client, workflow_id)


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
