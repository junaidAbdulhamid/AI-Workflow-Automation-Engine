"""Workflow definition endpoints and execution startup."""

from __future__ import annotations

import uuid
from typing import Annotated

from fastapi import APIRouter, Header, Query, Response, status

from app.api.deps import ExecutionServiceDep, SessionDep, SettingsDep
from app.api.presenters import execution_out
from app.api.schemas import (
    ExecuteRequest,
    ExecutionOut,
    WorkflowCreate,
    WorkflowList,
    WorkflowOut,
)
from app.services import workflow_service

router = APIRouter(prefix="/workflows", tags=["workflows"])

IDEMPOTENCY_KEY_PATTERN = r"^[\x21-\x7e]{1,255}$"  # printable ASCII, no spaces


@router.post("", status_code=status.HTTP_201_CREATED, response_model=WorkflowOut)
async def create_workflow(
    body: WorkflowCreate, session: SessionDep, response: Response
) -> WorkflowOut:
    """Validate and store a definition. Re-posting a name creates a new version."""
    record = await workflow_service.create_workflow(
        session, name=body.name, definition=body.definition
    )
    response.headers["Location"] = f"/workflows/{record.id}"
    return WorkflowOut.model_validate(record, from_attributes=True)


@router.get("", response_model=WorkflowList)
async def list_workflows(
    session: SessionDep,
    name: Annotated[str | None, Query(max_length=100)] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> WorkflowList:
    records, total = await workflow_service.list_workflows(
        session, name=name, limit=limit, offset=offset
    )
    return WorkflowList(
        items=[WorkflowOut.model_validate(r, from_attributes=True) for r in records],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/{workflow_id}", response_model=WorkflowOut)
async def get_workflow(workflow_id: uuid.UUID, session: SessionDep) -> WorkflowOut:
    record = await workflow_service.get_workflow(session, workflow_id)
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
    view, replayed = await service.start_execution(
        workflow_id, body.input, idempotency_key
    )
    response.headers["Location"] = f"/executions/{view.record.id}"
    if replayed:
        response.headers["Idempotent-Replayed"] = "true"
    return execution_out(view, settings)
