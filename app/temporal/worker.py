"""Worker process: polls the task queue and executes workflow and activity tasks.

Run with:  python -m app.temporal.worker
"""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
from datetime import timedelta

from temporalio.client import Client
from temporalio.worker import Worker

from app.activities.pipeline import validate_step_delay_setting
from app.activities.research import (
    generate_report,
    research_company,
    validate_delay_settings,
)
from app.config import TemporalSettings
from app.registry.activities import worker_activities
from app.temporal.client import get_client
from app.workflows.dynamic_workflow import DynamicWorkflow
from app.workflows.research_workflow import ResearchWorkflow

logger = logging.getLogger(__name__)


def build_worker(client: Client, task_queue: str) -> Worker:
    return Worker(
        client,
        task_queue=task_queue,
        # Module 1.1's ResearchWorkflow plus the registry-driven DynamicWorkflow.
        workflows=[ResearchWorkflow, DynamicWorkflow],
        activities=[research_company, generate_report, *worker_activities()],
        # On shutdown, give in-flight activities this long to finish before
        # they are cancelled.
        graceful_shutdown_timeout=timedelta(seconds=10),
    )


async def main() -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    settings = TemporalSettings.from_env()
    try:
        validate_delay_settings()
        validate_step_delay_setting()
    except ValueError as err:
        logger.error("Invalid configuration: %s", err)
        return 1
    try:
        client = await get_client(settings)
    except RuntimeError as err:
        logger.error(
            "Could not connect to Temporal at %s (is the server running?): %s",
            settings.address,
            err,
        )
        return 1

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    logger.info(
        "Worker polling task queue %r on %s (namespace %r). Ctrl-C to stop.",
        settings.task_queue,
        settings.address,
        settings.namespace,
    )
    async with build_worker(client, settings.task_queue):
        await stop.wait()
        logger.info("Shutdown requested; draining in-flight tasks...")
    logger.info("Worker stopped.")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
