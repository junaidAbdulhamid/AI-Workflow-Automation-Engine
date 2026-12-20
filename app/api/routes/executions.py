"""Execution status and result endpoints (status comes from Temporal)."""

from __future__ import annotations

import uuid
from typing import Annotated

from fastapi import APIRouter, Query, Response, status

from app.api.deps import ExecutionServiceDep, SettingsDep
from app.api.identity import IdentityDep
from app.api.presenters import execution_out, execution_result_out
from app.api.schemas import (
    ExecutionList,
    ExecutionNodesOut,
    ExecutionOut,
    ExecutionResultOut,
)

router = APIRouter(prefix="/executions", tags=["executions"])

RESULT_POLL_SECONDS = 2


@router.get("", response_model=ExecutionList)
async def list_executions(
    service: ExecutionServiceDep,
    settings: SettingsDep,
    identity: IdentityDep,
    workflow_id: uuid.UUID | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> ExecutionList:
    views, total = await service.list_executions(
        workflow_id=workflow_id, limit=limit, offset=offset, owner=identity
    )
    return ExecutionList(
        items=[execution_out(v, settings) for v in views],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/{execution_id}", response_model=ExecutionOut)
async def get_execution(
    execution_id: uuid.UUID,
    service: ExecutionServiceDep,
    settings: SettingsDep,
    identity: IdentityDep,
) -> ExecutionOut:
    return execution_out(
        await service.get_execution(execution_id, owner=identity), settings
    )


@router.get(
    "/{execution_id}/result",
    response_model=ExecutionResultOut,
    responses={202: {"model": ExecutionResultOut, "description": "Not finished"}},
)
async def get_execution_result(
    execution_id: uuid.UUID,
    service: ExecutionServiceDep,
    response: Response,
    identity: IdentityDep,
) -> ExecutionResultOut:
    """200 once finished (result or error); 202 + Retry-After while running.

    Never waits for a running execution.
    """
    outcome = await service.get_result(execution_id, owner=identity)
    if not outcome.finished:
        response.status_code = status.HTTP_202_ACCEPTED
        response.headers["Retry-After"] = str(RESULT_POLL_SECONDS)
    return execution_result_out(outcome)


@router.get(
    "/{execution_id}/nodes",
    response_model=ExecutionNodesOut,
    responses={409: {"description": "Not a graph execution"}},
)
async def get_execution_nodes(
    execution_id: uuid.UUID, service: ExecutionServiceDep, identity: IdentityDep
) -> ExecutionNodesOut:
    """Node states of a graph execution (status, branch decisions, child IDs,
    errors), read from Temporal: the live ``graph`` query while running, the
    result or failure details once closed."""
    state = await service.get_nodes(execution_id, owner=identity)
    return ExecutionNodesOut(
        execution_id=execution_id,
        status=state["view"].status,
        source=state["source"],
        nodes=state["nodes"],
        dependencies=state["dependencies"],
        compensation=state["compensation"],
    )
