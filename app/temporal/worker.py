"""Worker process: polls task queues and executes workflow and activity tasks.

Run with:  python -m app.temporal.worker [--pools all|orchestration,llm,data]

Module 2.2 worker pools (see app/registry/routing.py):

- ``orchestration``: workflow tasks (ResearchWorkflow, DynamicWorkflow,
  GraphWorkflow) and the Module 1.1 activities, on TEMPORAL_TASK_QUEUE
- ``llm``: LLM/agent activities, on TEMPORAL_LLM_TASK_QUEUE
- ``data``: retrieval, search, database, notification and simulated
  activities, on TEMPORAL_DATA_TASK_QUEUE

Unset pool queues fall back to the main queue, so the default (``all``)
is the single Module 2.1 worker. One process may serve several pools;
pools that share a queue share one Worker.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import Any

from temporalio.client import Client
from temporalio.worker import Worker

from app.activities import persistence
from app.activities.budget import BudgetInterceptor
from app.activities.control import project_approval_activity
from app.activities.lineage import LineageInterceptor
from app.activities.pipeline import validate_step_delay_setting
from app.activities.recovery import (
    load_recovery_outputs,
    publish_recovery_generation,
    recompute_recovery_node,
    record_recovery,
)
from app.activities.research import (
    generate_report,
    research_company,
    validate_delay_settings,
)
from app.config import TemporalSettings
from app.integrations.settings import get_ai_settings
from app.observability.temporal import worker_interceptors
from app.registry.activities import runtime_config_problems, worker_activities
from app.registry.routing import (
    POOL_ORCHESTRATION,
    POOLS,
    TaskRoutes,
    routes_from_env,
    routing_problems,
)
from app.temporal.client import get_client
from app.workflows.dynamic_workflow import DynamicWorkflow
from app.workflows.graph_workflow import GraphWorkflow
from app.workflows.recovery_generation import RecoveryGenerationWorkflow
from app.workflows.research_workflow import ResearchWorkflow

logger = logging.getLogger(__name__)


WORKFLOWS = [
    ResearchWorkflow,
    DynamicWorkflow,
    GraphWorkflow,
    RecoveryGenerationWorkflow,
]
# On shutdown, give in-flight activities this long to finish before they
# are cancelled.
GRACEFUL_SHUTDOWN = timedelta(seconds=10)


def build_worker(client: Client, task_queue: str) -> Worker:
    """Every workflow and activity on one queue (the default deployment)."""
    return Worker(
        client,
        task_queue=task_queue,
        # Module 1.1's ResearchWorkflow, the registry-driven DynamicWorkflow
        # and the Module 2.2 GraphWorkflow (activities come from the registry).
        workflows=WORKFLOWS,
        activities=[
            research_company,
            generate_report,
            project_approval_activity,
            publish_recovery_generation,
            recompute_recovery_node,
            record_recovery,
            load_recovery_outputs,
            *worker_activities(),
        ],
        graceful_shutdown_timeout=GRACEFUL_SHUTDOWN,
        interceptors=[
            *worker_interceptors(),
            LineageInterceptor(),
            BudgetInterceptor(),
        ],
    )


def pool_plan(routes: TaskRoutes, pools: list[str]) -> dict[str, dict[str, Any]]:
    """Queue -> what to register there, for the selected pools."""
    plan: dict[str, dict[str, Any]] = {}
    for pool in pools:
        entry = plan.setdefault(
            routes.queue_for(pool), {"pools": [], "workflows": [], "activities": []}
        )
        entry["pools"].append(pool)
        if pool == POOL_ORCHESTRATION:
            entry["workflows"] += WORKFLOWS
            entry["activities"] += [
                research_company,
                generate_report,
                project_approval_activity,
                publish_recovery_generation,
                recompute_recovery_node,
                record_recovery,
                load_recovery_outputs,
            ]
        else:
            entry["activities"] += worker_activities(pool)
    return plan


def build_pool_workers(
    client: Client, routes: TaskRoutes, pools: list[str]
) -> list[Worker]:
    return [
        Worker(
            client,
            task_queue=queue,
            workflows=entry["workflows"],
            activities=entry["activities"],
            graceful_shutdown_timeout=GRACEFUL_SHUTDOWN,
            interceptors=[
                *worker_interceptors(),
                LineageInterceptor(),
                BudgetInterceptor(),
            ],
        )
        for queue, entry in pool_plan(routes, pools).items()
    ]


def parse_pools(value: str) -> list[str]:
    if value == "all":
        return list(POOLS)
    pools = [p.strip() for p in value.split(",") if p.strip()]
    unknown = sorted(set(pools) - set(POOLS))
    if unknown or not pools:
        raise argparse.ArgumentTypeError(
            f"unknown pool(s) {unknown}; choose from {', '.join(POOLS)} or 'all'"
        )
    return list(dict.fromkeys(pools))


async def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Temporal worker")
    parser.add_argument(
        "--pools",
        type=parse_pools,
        default=list(POOLS),
        help="'all' (default) or a comma list of orchestration,llm,data",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    settings = TemporalSettings.from_env()
    routes = routes_from_env(settings.task_queue)
    for problem in routing_problems(routes):
        logger.error("Invalid routing configuration: %s", problem)
        return 1
    try:
        validate_delay_settings()
        validate_step_delay_setting()
    except ValueError as err:
        logger.error("Invalid configuration: %s", err)
        return 1
    # AI integrations: missing credentials, unsafe RAG URL, or provider
    # timeouts longer than the activity timeouts that wrap them.
    problems = runtime_config_problems()
    if problems:
        for problem in problems:
            logger.error("Invalid AI configuration: %s", problem)
        return 1
    ai = get_ai_settings()
    logger.info(
        "AI providers: llm=%s (model %s), rag=%s, search=%s, notify=%s (mock only)",
        ai.llm_provider,
        ai.llm_model,
        ai.rag_provider,
        ai.search_provider,
        ai.notify_provider,
    )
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

    plan = pool_plan(routes, args.pools)
    for queue, entry in plan.items():
        logger.info(
            "Polling task queue %r for pool(s) %s: %d workflow type(s), "
            "%d activity type(s)",
            queue,
            ",".join(entry["pools"]),
            len(entry["workflows"]),
            len(entry["activities"]),
        )
    logger.info(
        "Worker on %s (namespace %r). Ctrl-C to stop.",
        settings.address,
        settings.namespace,
    )
    try:
        async with AsyncExitStack() as stack:
            for worker in build_pool_workers(client, routes, args.pools):
                await stack.enter_async_context(worker)
            await stop.wait()
            logger.info("Shutdown requested; draining in-flight tasks...")
    finally:
        # The activities' PostgreSQL engine (created lazily on first use).
        await persistence.dispose()
    logger.info("Worker stopped.")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
