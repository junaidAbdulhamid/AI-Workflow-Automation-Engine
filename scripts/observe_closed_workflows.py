"""Export closed-run metrics from Temporal histories and the approval ledger."""

from __future__ import annotations

import argparse
import asyncio
import logging
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from temporalio.service import RPCError

from app.db.models import ApprovalRecord, ExecutionBudget
from app.db.session import create_engine, create_session_factory
from app.observability.history import inspect_history, publish_run
from app.observability.runtime import configure, enabled
from app.registry.activities import ACTIVITY_VERSIONS
from app.settings import get_settings
from app.temporal.client import get_client
from app.workflows.control_types import EXECUTION_WORKFLOW_PREFIX

LOG = logging.getLogger(__name__)
ACTIVITIES = {item.activity_type for item in ACTIVITY_VERSIONS.values()} | {
    "research_company",
    "generate_report",
    "control.project_approval.v1",
}
WORKFLOW_TYPES = {"GraphWorkflow", "DynamicWorkflow", "ResearchWorkflow"}


async def collect(client, sessions, cursor, lookback: int) -> int:
    since = datetime.now(UTC) - timedelta(seconds=lookback)
    # Temporal visibility is eventually consistent. Re-scan a bounded window
    # and deduplicate by run ID rather than advancing a one-way timestamp cursor.
    query = f"ExecutionStatus != 'Running' AND CloseTime >= '{since.isoformat()}'"
    count = 0
    async for item in client.list_workflows(query=query):
        status = item.status.name if item.status else "UNKNOWN"
        if (
            not item.close_time
            or cursor.execute(
                "SELECT 1 FROM observed WHERE run_id = ?", (item.run_id,)
            ).fetchone()
        ):
            continue
        handle = client.get_workflow_handle(item.id, run_id=item.run_id)
        events = [
            event
            async for event in handle.fetch_history_events(
                rpc_timeout=timedelta(seconds=15)
            )
        ]
        history = inspect_history(events, ACTIVITIES)
        async with sessions() as session:
            approvals = list(
                (
                    await session.execute(
                        select(
                            ApprovalRecord.status,
                            ApprovalRecord.opened_at,
                            ApprovalRecord.resolved_at,
                        ).where(ApprovalRecord.run_id == item.run_id)
                    )
                ).all()
            )
            active_ms = None
            if item.id.startswith(EXECUTION_WORKFLOW_PREFIX) and "/" not in item.id:
                try:
                    execution_id = UUID(item.id.removeprefix(EXECUTION_WORKFLOW_PREFIX))
                except ValueError:
                    pass
                else:
                    active_ms = await session.scalar(
                        select(ExecutionBudget.active_ms).where(
                            ExecutionBudget.execution_id == execution_id,
                        )
                    )
        publish_run(
            workflow_type=item.workflow_type
            if item.workflow_type in WORKFLOW_TYPES
            else "other",
            outcome=status.lower(),
            elapsed=(item.close_time - item.start_time).total_seconds(),
            history=history,
            approvals=approvals,
            active_ms=active_ms,
        )
        cursor.execute(
            "INSERT INTO observed VALUES (?, ?)",
            (item.run_id, item.close_time.timestamp()),
        )
        cursor.commit()
        count += 1
    cursor.execute(
        "DELETE FROM observed WHERE closed_at < ?", (since.timestamp() - lookback,)
    )
    cursor.commit()
    return count


async def main(args) -> None:
    configure()
    settings = get_settings()
    client = await get_client(settings.temporal)
    engine = create_engine(settings.database_url)
    sessions = create_session_factory(engine)
    cursor = sqlite3.connect(args.state)
    cursor.execute(
        "CREATE TABLE IF NOT EXISTS observed (run_id TEXT PRIMARY KEY, closed_at REAL NOT NULL)"
    )
    try:
        while True:
            try:
                observed = await collect(client, sessions, cursor, args.lookback)
            except (RPCError, SQLAlchemyError):
                if args.once:
                    raise
                LOG.warning("Temporal history or database temporarily unavailable")
            else:
                LOG.info("Recorded %s closed workflow runs", observed)
            if args.once:
                break
            await asyncio.sleep(args.interval)
    finally:
        cursor.close()
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--lookback", type=int, default=3600)
    parser.add_argument("--interval", type=int, default=15)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if not enabled() or args.lookback < 60 or args.interval < 1:
        parser.error(
            "Enable WORKFLOW_TELEMETRY and configure a valid interval and lookback"
        )
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main(args))
