"""Workflow definitions: validation, versioned persistence and retrieval.

Module 2.2: graph definitions are compiled in full before they are stored,
including every child workflow they reference (fetched here, then checked
by the pure compiler in app/registry/graph.py). Ownership: each version
records its ``owner`` (from the ``X-Owner`` header) and whether it is
``shared``; a graph may reference only its owner's or shared workflows.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence

from sqlalchemy import func, select, tuple_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import WorkflowRecord
from app.registry.definitions import (
    DefinitionValidationError,
    WorkflowDefinition,
    resolve_definition,
)
from app.registry.graph import (
    DEFAULT_OWNER,
    CompileContext,
    GraphDefinition,
    StoredWorkflow,
    child_refs,
    compile_graph,
    parse_definition,
)
from app.registry.routing import TaskRoutes
from app.services.errors import ConflictError, DefinitionInvalidError, NotFoundError
from app.workflows.graph_types import MAX_NESTING_DEPTH, GraphSnapshot

_VERSION_RETRIES = 3


def _invalid(err: DefinitionValidationError) -> DefinitionInvalidError:
    return DefinitionInvalidError(
        "Workflow definition is invalid",
        [{"loc": i.loc, "code": i.code, "message": i.message} for i in err.issues],
    )


def validate_definition(definition: WorkflowDefinition) -> None:
    try:
        resolve_definition(definition)
    except DefinitionValidationError as err:
        raise _invalid(err) from None


def stored(record: WorkflowRecord) -> StoredWorkflow:
    return StoredWorkflow(
        id=str(record.id),
        name=record.name,
        version=record.version,
        owner=record.owner,
        shared=record.shared,
        definition=record.definition,
    )


async def load_children(
    session: AsyncSession, definition: WorkflowDefinition | GraphDefinition
) -> dict[tuple[str, int], StoredWorkflow]:
    """Every workflow version a definition references, transitively.

    One query per nesting level, bounded by MAX_NESTING_DEPTH (+1 so the
    compiler can report a too-deep chain instead of silently missing it).
    """
    found: dict[tuple[str, int], StoredWorkflow] = {}
    wanted = set(child_refs(definition))
    for _ in range(MAX_NESTING_DEPTH + 1):
        wanted -= set(found)
        if not wanted:
            break
        rows = await session.scalars(
            select(WorkflowRecord).where(
                tuple_(WorkflowRecord.name, WorkflowRecord.version).in_(sorted(wanted))
            )
        )
        nxt: set[tuple[str, int]] = set()
        for record in rows:
            found[(record.name, record.version)] = stored(record)
            try:
                nxt |= set(child_refs(parse_definition(record.definition)))
            except ValueError:
                continue  # reported as invalid by the compiler
        wanted = nxt
    return found


async def compile_graph_definition(
    session: AsyncSession,
    definition: GraphDefinition,
    *,
    workflow_id: str,
    name: str,
    version: int,
    owner: str,
    routes: TaskRoutes | None = None,
    allowed_capabilities: frozenset[str] | None = None,
) -> GraphSnapshot:
    ctx = CompileContext(
        owner=owner,
        children=await load_children(session, definition),
        allowed_capabilities=allowed_capabilities,
        routes=routes,
    )
    try:
        return compile_graph(
            definition, workflow_id=workflow_id, name=name, version=version, ctx=ctx
        )
    except DefinitionValidationError as err:
        raise _invalid(err) from None


async def validate_any(
    session: AsyncSession,
    definition: WorkflowDefinition | GraphDefinition,
    *,
    name: str,
    owner: str,
    allowed_capabilities: frozenset[str] | None = None,
) -> GraphSnapshot | None:
    """Validate either kind; returns the compiled graph (None for steps)."""
    if isinstance(definition, GraphDefinition):
        return await compile_graph_definition(
            session,
            definition,
            workflow_id="(validation)",
            name=name,
            version=0,
            owner=owner,
            allowed_capabilities=allowed_capabilities,
        )
    validate_definition(definition)
    return None


async def create_workflow(
    session: AsyncSession,
    *,
    name: str,
    definition: WorkflowDefinition | GraphDefinition,
    owner: str = DEFAULT_OWNER,
    shared: bool = False,
    layout: dict | None = None,
    parent_version_id: uuid.UUID | None = None,
    allowed_capabilities: frozenset[str] | None = None,
) -> WorkflowRecord:
    """Persist a new immutable version (n+1) of the named workflow."""
    await validate_any(
        session,
        definition,
        name=name,
        owner=owner,
        allowed_capabilities=allowed_capabilities,
    )
    for _ in range(_VERSION_RETRIES):
        current = await session.scalar(
            select(func.max(WorkflowRecord.version)).where(WorkflowRecord.name == name)
        )
        parent = parent_version_id
        if parent is None and current:
            parent = await session.scalar(
                select(WorkflowRecord.id)
                .where(
                    WorkflowRecord.name == name,
                    WorkflowRecord.owner == owner,
                    WorkflowRecord.version <= current,
                )
                .order_by(WorkflowRecord.version.desc())
                .limit(1)
            )
        record = WorkflowRecord(
            parent_version_id=parent,
            name=name,
            version=(current or 0) + 1,
            definition=definition.model_dump(mode="json"),
            owner=owner,
            shared=shared,
            layout=layout,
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
    session: AsyncSession,
    *,
    name: str | None,
    limit: int,
    offset: int,
    identity: str | None = None,
    search: str | None = None,
) -> tuple[Sequence[WorkflowRecord], int]:
    query = select(WorkflowRecord)
    count = select(func.count()).select_from(WorkflowRecord)
    if identity is not None:
        visibility = (WorkflowRecord.owner == identity) | WorkflowRecord.shared
        query = query.where(visibility)
        count = count.where(visibility)
    if search:
        match = WorkflowRecord.name.icontains(search, autoescape=True)
        query = query.where(match)
        count = count.where(match)
    if name is not None:
        query = query.where(WorkflowRecord.name == name)
        count = count.where(WorkflowRecord.name == name)
    rows = await session.scalars(
        query.order_by(WorkflowRecord.name, WorkflowRecord.version.desc())
        .limit(limit)
        .offset(offset)
    )
    return rows.all(), (await session.scalar(count)) or 0


async def get_workflow(
    session: AsyncSession, workflow_id: uuid.UUID, *, identity: str | None = None
) -> WorkflowRecord:
    record = await session.get(WorkflowRecord, workflow_id)
    if record is None or (
        identity is not None and record.owner != identity and not record.shared
    ):
        raise NotFoundError(f"Workflow {workflow_id} not found")
    return record
