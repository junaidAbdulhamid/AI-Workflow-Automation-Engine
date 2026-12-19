"""Approved task-queue routing for worker pools (Module 2.2).

Three pools, each one Temporal task queue (no separate message broker):

- ``orchestration``: workflow tasks (DynamicWorkflow, GraphWorkflow,
  ResearchWorkflow) and the Module 1.1 activities. This is the main queue
  (``TEMPORAL_TASK_QUEUE``).
- ``llm``: LLM- and agent-backed activities (``TEMPORAL_LLM_TASK_QUEUE``).
- ``data``: retrieval, search, database writes, notifications, validation
  and the simulated steps (``TEMPORAL_DATA_TASK_QUEUE``).

An activity's pool comes from its registry category (``CATEGORY_POOL``); a
workflow definition cannot choose a queue. The queue names are deployment
configuration, validated here, and frozen into each execution's snapshot
when the API builds it. A running workflow therefore never reads routing
configuration, and changing it affects only executions started later.

Unset pool queues default to the main queue. Then nothing is frozen (the
snapshot's ``task_queue`` stays ``None``), every activity runs on the
workflow's own queue, and snapshots are exactly the Module 2.1 ones.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Literal

Pool = Literal["orchestration", "llm", "data"]
POOL_ORCHESTRATION: Pool = "orchestration"
POOL_LLM: Pool = "llm"
POOL_DATA: Pool = "data"
POOLS: tuple[Pool, ...] = (POOL_ORCHESTRATION, POOL_LLM, POOL_DATA)
ACTIVITY_POOLS: tuple[Pool, ...] = (POOL_LLM, POOL_DATA)

CATEGORY_POOL: dict[str, Pool] = {
    "llm": POOL_LLM,
    "agent": POOL_LLM,
    "simulated": POOL_DATA,
    "rag": POOL_DATA,
    "tool": POOL_DATA,
    "quality": POOL_DATA,
    "records": POOL_DATA,
    "notify": POOL_DATA,
}

QUEUE_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")


@dataclass(frozen=True)
class TaskRoutes:
    orchestration: str
    llm: str
    data: str

    def queue_for(self, pool: str) -> str:
        if pool == POOL_LLM:
            return self.llm
        if pool == POOL_DATA:
            return self.data
        return self.orchestration

    @property
    def split(self) -> bool:
        """True when any activity pool has its own queue."""
        return self.llm != self.orchestration or self.data != self.orchestration

    def queues(self) -> dict[str, list[Pool]]:
        """Queue name -> pools served on it."""
        grouped: dict[str, list[Pool]] = {}
        for pool in POOLS:
            grouped.setdefault(self.queue_for(pool), []).append(pool)
        return grouped


def make_routes(
    main_queue: str, llm_queue: str | None = None, data_queue: str | None = None
) -> TaskRoutes:
    return TaskRoutes(
        orchestration=main_queue,
        llm=llm_queue or main_queue,
        data=data_queue or main_queue,
    )


def routes_from_env(main_queue: str) -> TaskRoutes:
    return make_routes(
        main_queue,
        os.getenv("TEMPORAL_LLM_TASK_QUEUE") or None,
        os.getenv("TEMPORAL_DATA_TASK_QUEUE") or None,
    )


def routing_problems(routes: TaskRoutes) -> list[str]:
    problems = []
    for pool in POOLS:
        queue = routes.queue_for(pool)
        if not QUEUE_NAME_PATTERN.match(queue):
            problems.append(
                f"Task queue {queue!r} for pool {pool!r} is not a valid name "
                "(letters, digits, '.', '_', '-'; max 100)"
            )
    return problems
