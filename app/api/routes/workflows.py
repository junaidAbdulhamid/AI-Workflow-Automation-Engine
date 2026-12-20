"""Workflow definition endpoints and execution startup."""

from __future__ import annotations

import uuid
from typing import Annotated

from fastapi import APIRouter, Header, Query, Response, status

from app.api.deps import ExecutionServiceDep, SessionDep, SettingsDep
from app.api.identity import IdentityDep
from app.api.presenters import execution_out
from app.api.schemas import (
    ExecuteRequest,
    ExecutionOut,
    ValidationResultOut,
    WorkflowCreate,
    WorkflowList,
    WorkflowOut,
    WorkflowValidate,
)
from app.registry.graph import (
    DEFAULT_OWNER,
    OWNER_PATTERN,
    definition_kind,
    describe_plan,
)
from app.services import workflow_service

router = APIRouter(prefix="/workflows", tags=["workflows"])

IDEMPOTENCY_KEY_PATTERN = r"^[\x21-\x7e]{1,255}$"  # printable ASCII, no spaces

OwnerHeader = Annotated[
    str,
    Header(
        alias="X-Owner",
        pattern=OWNER_PATTERN,
        description="Owner of the workflow (default 'local'). Child workflow "
        "references are checked against it. Not authentication: the API has "
        "none yet and accepts loopback clients only.",
    ),
]


@router.post("", status_code=status.HTTP_201_CREATED, response_model=WorkflowOut)
async def create_workflow(
    body: WorkflowCreate,
    session: SessionDep,
    settings: SettingsDep,
    response: Response,
    identity: IdentityDep,
    owner: OwnerHeader = DEFAULT_OWNER,
) -> WorkflowOut:
    """Validate and store a definition. Re-posting a name creates a new version."""
    record = await workflow_service.create_workflow(
        session,
        name=body.name,
        definition=body.definition,
        owner=identity or owner,
        shared=body.shared,
        layout=body.layout.model_dump() if body.layout else None,
        allowed_capabilities=settings.allowed_capabilities,
    )
    response.headers["Location"] = f"/workflows/{record.id}"
    return WorkflowOut.model_validate(record, from_attributes=True)


@router.post("/validate", response_model=ValidationResultOut)
async def validate_workflow(
    body: WorkflowValidate,
    session: SessionDep,
    settings: SettingsDep,
    identity: IdentityDep,
    owner: OwnerHeader = DEFAULT_OWNER,
) -> ValidationResultOut:
    """Validate without storing. 200 with the execution plan, or 422 with issues.

    For graphs the plan lists the topological order and the levels of nodes
    that may run concurrently.
    """
    graph = await workflow_service.validate_any(
        session,
        body.definition,
        name=body.name,
        owner=identity or owner,
        allowed_capabilities=settings.allowed_capabilities,
    )
    return ValidationResultOut(
        valid=True,
        kind=definition_kind(body.definition),
        plan=describe_plan(graph) if graph is not None else None,
    )


@router.get("", response_model=WorkflowList)
async def list_workflows(
    session: SessionDep,
    identity: IdentityDep,
    name: Annotated[str | None, Query(max_length=100)] = None,
    search: Annotated[str | None, Query(max_length=100)] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> WorkflowList:
    records, total = await workflow_service.list_workflows(
        session, name=name, limit=limit, offset=offset, identity=identity, search=search
    )
    return WorkflowList(
        items=[WorkflowOut.model_validate(r, from_attributes=True) for r in records],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/{workflow_id}", response_model=WorkflowOut)
async def get_workflow(
    workflow_id: uuid.UUID, session: SessionDep, identity: IdentityDep
) -> WorkflowOut:
    record = await workflow_service.get_workflow(
        session, workflow_id, identity=identity
    )
    return WorkflowOut.model_validate(record, from_attributes=True)


@router.post(
    "/{workflow_id}/execute",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=ExecutionOut,
)
async def execute_workflow(
    workflow_id: uuid.UUID,
    body: ExecuteRequest,
    service: ExecutionServiceDep,
    settings: SettingsDep,
    response: Response,
    identity: IdentityDep,
    idempotency_key: Annotated[
        str | None,
        Header(
            alias="Idempotency-Key",
            pattern=IDEMPOTENCY_KEY_PATTERN,
            description="Repeat a request with the same key to get the same "
            "execution instead of starting a new one.",
        ),
    ] = None,
) -> ExecutionOut:
    """Start an execution asynchronously; returns 202 without waiting."""
    budget = body.budget.model_dump(exclude_none=True) if body.budget else None
    view, replayed = await service.start_execution(
        workflow_id,
        body.input,
        idempotency_key,
        owner=identity,
        budget=budget,
        budget_rates={
            "input_micros_per_1k_tokens": settings.budget_input_micros_per_1k_tokens,
            "output_micros_per_1k_tokens": settings.budget_output_micros_per_1k_tokens,
            "external_tool_micros": settings.budget_external_tool_micros,
        },
    )
    response.headers["Location"] = f"/executions/{view.record.id}"
    if replayed:
        response.headers["Idempotent-Replayed"] = "true"
    return execution_out(view, settings)
