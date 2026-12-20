"""Rebuild approval projections for an execution from its Temporal runs."""

import argparse
import asyncio
import uuid

from temporalio.service import RPCError, RPCStatusCode

from app.db.approvals import project_approval
from app.db.models import ExecutionRecord
from app.db.session import create_engine, create_session_factory
from app.services.approval_state import read_approvals
from app.settings import get_settings
from app.temporal.client import get_client


def graph_runs(workflow_id: str, snapshot: dict):
    if "nodes" in snapshot:
        yield workflow_id
        for node in snapshot["nodes"]:
            child = node.get("child")
            if child is not None:
                yield from graph_runs(
                    f"{workflow_id}/{node['id']}", child["definition"]
                )


async def reconcile(execution_id: uuid.UUID) -> int:
    settings = get_settings()
    client = await get_client(settings.temporal)
    engine = create_engine(settings.database_url)
    count = 0
    try:
        async with create_session_factory(engine).begin() as session:
            row = await session.get(ExecutionRecord, execution_id)
            if row is None:
                raise SystemExit("Execution not found")
            for workflow_id in graph_runs(
                row.temporal_workflow_id, row.definition_snapshot
            ):
                handle = client.get_workflow_handle(
                    workflow_id,
                    run_id=row.temporal_run_id
                    if workflow_id == row.temporal_workflow_id
                    else None,
                )
                try:
                    approvals = await read_approvals(
                        handle, settings.temporal_rpc_timeout
                    )
                except RPCError as err:
                    if (
                        err.status == RPCStatusCode.NOT_FOUND
                        and workflow_id != row.temporal_workflow_id
                    ):
                        continue  # Child may never have been scheduled.
                    raise
                for approval in approvals:
                    await project_approval(session, approval)
                    count += 1
    finally:
        await engine.dispose()
    return count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("execution_id", type=uuid.UUID)
    print(
        f"Projected {asyncio.run(reconcile(parser.parse_args().execution_id))} approvals"
    )
