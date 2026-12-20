"""Monotonic PostgreSQL projections of Temporal approval state."""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import ApprovalAuditEvent, ApprovalRecord


async def project_approval(session: AsyncSession, data: dict) -> None:
    identity = {
        "execution_id": UUID(data["execution_id"]),
        "workflow_id": data["workflow_id"],
        "run_id": data["run_id"],
        "node_id": data["node_id"],
    }
    revision = data["revision"]
    audit = insert(ApprovalAuditEvent).values(**identity, revision=revision, data=data)
    await session.execute(audit.on_conflict_do_nothing())
    if revision == 2:
        # Repair a missing opening event even if only terminal state survived.
        opening = {
            key: value
            for key, value in data.items()
            if key
            not in (
                "resolved_at",
                "reviewer",
                "request_id",
                "edited_output",
                "approved_content_version",
                "closure_status",
            )
        }
        opening.update(status="pending", revision=1)
        await session.execute(
            insert(ApprovalAuditEvent)
            .values(**identity, revision=1, data=opening)
            .on_conflict_do_nothing()
        )
    values = {
        "status": data["status"],
        "content_version": data["content_version"],
        "reviewer": data.get("reviewer"),
        "opened_at": datetime.fromtimestamp(data["opened_at"], UTC),
        "resolved_at": (
            datetime.fromtimestamp(data["resolved_at"], UTC)
            if "resolved_at" in data
            else None
        ),
        "revision": revision,
        "data": data,
    }
    statement = insert(ApprovalRecord).values(**identity, **values)
    await session.execute(
        statement.on_conflict_do_update(
            index_elements=list(identity),
            set_={key: getattr(statement.excluded, key) for key in values},
            where=ApprovalRecord.revision < revision,
        )
    )
