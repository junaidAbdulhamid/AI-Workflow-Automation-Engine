"""Read authoritative approval state, including externally closed runs."""

from datetime import timedelta

from temporalio.client import WorkflowExecutionStatus, WorkflowHandle

from app.workflows.graph_workflow import GraphWorkflow


async def read_approvals(handle: WorkflowHandle, timeout: timedelta) -> list[dict]:
    approvals = await handle.query(GraphWorkflow.approvals, rpc_timeout=timeout)
    if not any(item["status"] == "pending" for item in approvals):
        return approvals
    description = await handle.describe(rpc_timeout=timeout)
    if (
        description.status == WorkflowExecutionStatus.RUNNING
        or description.close_time is None
    ):
        return approvals
    # A decision may have arrived between the initial query and the close.
    # Query the closed run before projecting any remaining pending records.
    approvals = await handle.query(GraphWorkflow.approvals, rpc_timeout=timeout)
    for item in approvals:
        if item["status"] == "pending":
            item.update(
                status="cancelled",
                revision=2,
                resolved_at=description.close_time.timestamp(),
                closure_status=description.status.name
                if description.status
                else "CLOSED",
            )
    return approvals
