"""Execution status and result endpoints (status comes from Temporal)."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Query, Request, Response, status
from fastapi.responses import StreamingResponse
from sqlalchemy import BigInteger, cast, func, select

from app.api.deps import (
    ExecutionServiceDep,
    SessionDep,
    SettingsDep,
    TemporalClientDep,
    get_execution_service,
)
from app.api.identity import IdentityDep, RequiredIdentityDep
from app.api.presenters import execution_out, execution_result_out
from app.api.schemas import (
    ExecutionList,
    ExecutionNodesOut,
    ExecutionOut,
    ExecutionResultOut,
)
from app.db.models import ExecutionBudget, ExecutionRecord
from app.services.errors import NotFoundError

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


@router.get("/usage")
async def execution_usage(session: SessionDep, identity: RequiredIdentityDep) -> dict:
    charges = ExecutionBudget.charged
    resources = (
        "llm_tokens",
        "estimated_cost_micros",
        "tool_calls",
        "agent_iterations",
    )
    statement = (
        select(
            func.count(),
            func.sum(ExecutionBudget.active_ms),
            *(func.sum(cast(charges[key].astext, BigInteger)) for key in resources),
        )
        .join(ExecutionRecord, ExecutionRecord.id == ExecutionBudget.execution_id)
        .where(
            ExecutionRecord.owner == identity,
        )
    )
    count, active_ms, *totals = (await session.execute(statement)).one()
    return {
        "budgeted_executions": count,
        "recorded_active_ms": active_ms,
        "charged": dict(zip(resources, totals, strict=True)),
    }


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


@router.get("/{execution_id}/events")
async def execution_events(
    execution_id: uuid.UUID,
    request: Request,
    session: SessionDep,
    client: TemporalClientDep,
    settings: SettingsDep,
    identity: RequiredIdentityDep,
) -> StreamingResponse:
    record = await session.get(ExecutionRecord, execution_id)
    if record is None or record.owner != identity:
        raise NotFoundError("Execution not found")
    is_graph = "nodes" in record.definition_snapshot
    await session.rollback()
    factory = request.app.state.session_factory

    async def load():
        async with factory() as poll_session:
            service = get_execution_service(poll_session, client, settings)
            if is_graph:
                state = await service.get_nodes(execution_id, owner=identity)
                nodes = {key: value for key, value in state.items() if key != "view"}
                view = state["view"]
            else:
                view = await service.get_execution(execution_id, owner=identity)
                nodes = None
            return {
                "execution": execution_out(view, settings).model_dump(mode="json"),
                "nodes": nodes,
            }

    return StreamingResponse(
        request.app.state.execution_streams.subscribe(
            (identity, str(execution_id)), load
        ),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )


@router.get("/{execution_id}/inspection")
async def execution_inspection(
    execution_id: uuid.UUID,
    session: SessionDep,
    client: TemporalClientDep,
    settings: SettingsDep,
    identity: RequiredIdentityDep,
) -> dict:
    record = await session.get(ExecutionRecord, execution_id)
    if record is None or record.owner != identity:
        raise NotFoundError("Execution not found")
    workflow_id, run_id = record.temporal_workflow_id, record.temporal_run_id
    budget = await session.get(ExecutionBudget, execution_id)
    usage = (
        {
            "limits": budget.limits,
            "charged": budget.charged,
            "active_ms": budget.active_ms,
        }
        if budget
        else None
    )
    await session.rollback()
    handle = client.get_workflow_handle(workflow_id, run_id=run_id)
    description = await handle.describe(rpc_timeout=settings.temporal_rpc_timeout)
    scheduled: dict[int, dict] = {}
    truncated = False
    async for event in handle.fetch_history_events(
        rpc_timeout=settings.temporal_rpc_timeout
    ):
        if event.event_id > 1500:
            truncated = True
            break
        attr = event.activity_task_scheduled_event_attributes
        if event.HasField("activity_task_scheduled_event_attributes"):
            scheduled[event.event_id] = {
                "activity_id": attr.activity_id,
                "activity_type": attr.activity_type.name,
                "scheduled_at": event.event_time.ToDatetime().isoformat() + "Z",
                "input": await _inspection_payload(client, attr.input),
            }
        elif event.HasField("activity_task_started_event_attributes"):
            started = event.activity_task_started_event_attributes
            if item := scheduled.get(started.scheduled_event_id):
                item.update(
                    attempt=started.attempt,
                    started_at=event.event_time.ToDatetime().isoformat() + "Z",
                )
        else:
            for kind in ("completed", "failed", "timed_out", "canceled"):
                field_name = f"activity_task_{kind}_event_attributes"
                if event.WhichOneof("attributes") == field_name:
                    terminal = getattr(event, field_name)
                    if item := scheduled.get(terminal.scheduled_event_id):
                        end = event.event_time.ToDatetime().isoformat() + "Z"
                        item.update(status=kind.upper(), closed_at=end)
                        if kind == "completed":
                            item["output"] = await _inspection_payload(
                                client, terminal.result
                            )
                        if kind == "failed":
                            item["error"] = terminal.failure.message
                        if item.get("started_at"):
                            item["latency_ms"] = round(
                                (
                                    datetime.fromisoformat(end)
                                    - datetime.fromisoformat(item["started_at"])
                                ).total_seconds()
                                * 1000
                            )
                    break
    by_activity = {item["activity_id"]: item for item in scheduled.values()}
    for pending in description.raw_description.pending_activities:
        if item := by_activity.get(pending.activity_id):
            item["attempt"] = pending.attempt
            if pending.attempt > 1 and pending.last_failure.message:
                item.update(status="RETRYING", error=pending.last_failure.message)
    return {
        "activities": list(scheduled.values()),
        "budget": usage,
        "truncated": truncated,
    }


async def _inspection_payload(client, payloads):
    if not payloads.payloads or payloads.ByteSize() > 8192:
        return None
    try:
        decoded = await client.data_converter.decode(payloads.payloads)
    except (ValueError, TypeError, RuntimeError):
        return None
    if len(decoded) == 1 and isinstance(decoded[0], dict):
        return {k: v for k, v in decoded[0].items() if k != "__execution_budget_v1"}
    return None
