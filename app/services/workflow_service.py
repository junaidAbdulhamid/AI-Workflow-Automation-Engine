"""Workflow definitions: validation, versioned persistence and retrieval."""

from __future__ import annotations

import uuid
from collections.abc import Sequence

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import WorkflowRecord
from app.registry.definitions import (
    DefinitionValidationError,
    WorkflowDefinition,
    resolve_definition,
)
from app.services.errors import ConflictError, DefinitionInvalidError, NotFoundError

_VERSION_RETRIES = 3


def validate_definition(definition: WorkflowDefinition) -> None:
    try:
        resolve_definition(definition)
    except DefinitionValidationError as err:
        raise DefinitionInvalidError(
            "Workflow definition is invalid",
            [{"loc": i.loc, "code": i.code, "message": i.message} for i in err.issues],
        ) from None


async def create_workflow(
    session: AsyncSession, *, name: str, definition: WorkflowDefinition
) -> WorkflowRecord:
    """Persist a new immutable version (n+1) of the named workflow."""
    validate_definition(definition)
    for _ in range(_VERSION_RETRIES):
        current = await session.scalar(
            select(func.max(WorkflowRecord.version)).where(WorkflowRecord.name == name)
        )
        record = WorkflowRecord(
            name=name,
            version=(current or 0) + 1,
            definition=definition.model_dump(mode="json"),
        )
        session.add(record)
        try:
            await session.commit()
        except IntegrityError:
            # A concurrent request took this version number; recompute.
            await session.rollback()
            continue
        return record
    raise ConflictError(
        f"Could not allocate a version for workflow {name!r} due to concurrent "
        "updates; retry the request"
    )


async def list_workflows(
    session: AsyncSession, *, name: str | None, limit: int, offset: int
) -> tuple[Sequence[WorkflowRecord], int]:
    query = select(WorkflowRecord)
    count = select(func.count()).select_from(WorkflowRecord)
    if name is not None:
        query = query.where(WorkflowRecord.name == name)
        count = count.where(WorkflowRecord.name == name)
    rows = await session.scalars(
        query.order_by(
            WorkflowRecord.name, WorkflowRecord.version.desc()
        ).limit(limit).offset(offset)
    )
    return rows.all(), (await session.scalar(count)) or 0


async def get_workflow(session: AsyncSession, workflow_id: uuid.UUID) -> WorkflowRecord:
    record = await session.get(WorkflowRecord, workflow_id)
    if record is None:
        raise NotFoundError(f"Workflow {workflow_id} not found")
    return record
