"""Resolve executions whose Temporal start outcome is still unknown.

Usage:  python -m scripts.reconcile_executions [--limit N]

Reads also reconcile lazily (GET /executions/{id}); this sweep covers
executions nobody reads, e.g. after a Temporal outage.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.db.session import create_engine, create_session_factory  # noqa: E402
from app.services.execution_service import ExecutionService  # noqa: E402
from app.settings import get_settings  # noqa: E402
from app.temporal.client import get_client  # noqa: E402


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--limit", type=int, default=100)
    args = parser.parse_args()

    settings = get_settings()
    try:
        client = await get_client(settings.temporal)
    except RuntimeError as err:
        print(f"Error: could not connect to Temporal: {err}", file=sys.stderr)
        return 1
    engine = create_engine(settings.database_url)
    try:
        async with create_session_factory(engine)() as session:
            service = ExecutionService(
                session,
                client,
                task_queue=settings.temporal_task_queue,
                rpc_timeout_seconds=settings.temporal_rpc_timeout_seconds,
            )
            counts = await service.reconcile_pending(limit=args.limit)
    finally:
        await engine.dispose()
    print(
        "checked={checked} started={started} failed={failed} pending={pending}".format(
            **counts
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
