"""A throwaway worker process for tests/test_crash_recovery.py.

Run as ``python -m tests.crash_worker <temporal address> <task queue>``. It
serves DynamicWorkflow and GraphWorkflow with the real activities, prints ``READY`` once
polling, and runs until it is killed. The test kills it with SIGKILL, so no
graceful shutdown or cleanup happens, exactly like a crashed host.
Configuration (database URL, mock providers, per-item delay) comes from the
environment the test passes in.
"""

from __future__ import annotations

import asyncio
import sys

from temporalio.client import Client
from temporalio.worker import Worker

from app.registry.activities import worker_activities
from app.workflows.dynamic_workflow import DynamicWorkflow
from app.workflows.graph_workflow import GraphWorkflow


async def main(address: str, task_queue: str) -> None:
    client = await Client.connect(address)
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[DynamicWorkflow, GraphWorkflow],
        activities=worker_activities(),
    ):
        print("READY", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], sys.argv[2]))
