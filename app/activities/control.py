"""Activity-side control persistence."""

from temporalio import activity

from app.activities.persistence import session_factory
from app.db.approvals import project_approval
from app.workflows.approval import PROJECT_APPROVAL


@activity.defn(name=PROJECT_APPROVAL)
async def project_approval_activity(data: dict) -> None:
    async with session_factory().begin() as session:
        await project_approval(session, data)
