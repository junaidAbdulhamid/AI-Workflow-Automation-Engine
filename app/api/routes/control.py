"""Owner-scoped execution control and assigned reviewer endpoints."""

import uuid
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Response
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from temporalio.client import (
    RPCError,
    RPCStatusCode,
    WorkflowQueryFailedError,
    WorkflowUpdateFailedError,
)
from temporalio.exceptions import ApplicationError

from app.api.deps import SessionDep, SettingsDep, TemporalClientDep
from app.api.identity import RequiredIdentityDep
from app.db.approvals import project_approval
from app.db.models import ApprovalRecord, ExecutionRecord
from app.services.approval_state import read_approvals
from app.workflows.approval import content_hash
from app.workflows.graph_workflow import GraphWorkflow

router = APIRouter(tags=["execution control"])


@router.get("/identity")
async def get_identity(identity: RequiredIdentityDep) -> dict[str, str]:
    return {"identity": identity}


class Decision(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: str = Field(pattern=r"^[!-~]{1,128}$")
    content_version: str = Field(pattern=r"^[0-9a-f]{64}$")
    decision: Literal["approved", "rejected"]
    edited_output: dict | None = None


def visible(data: dict, identity: str) -> bool:
    return identity == data["owner"] or identity in data["reviewers"]


def public(data: dict, branch: str) -> dict:
    return {
        **{k: v for k, v in data.items() if k not in ("workflow_id", "run_id")},
        "branch": branch,
    }


def temporal_error(err: RPCError) -> HTTPException:
    if err.status == RPCStatusCode.NOT_FOUND:
        return HTTPException(404, "Execution or approval not found")
    if err.status in (
        RPCStatusCode.FAILED_PRECONDITION,
        RPCStatusCode.INVALID_ARGUMENT,
    ):
        return HTTPException(409, "Execution cannot accept this operation")
    return HTTPException(503, "Temporal control operation unavailable")


async def approval_state(
    execution_id: uuid.UUID,
    node_id: str,
    branch: str,
    session: SessionDep,
    client: TemporalClientDep,
    settings: SettingsDep,
    identity: str,
):
    record = await session.get(ExecutionRecord, execution_id)
    if record is None or record.owner is None:
        raise HTTPException(404, "Approval not found")
    snapshot = record.definition_snapshot
    for segment in branch.split("/") if branch else ():
        child = next(
            (
                node.get("child")
                for node in snapshot.get("nodes", [])
                if node["id"] == segment
            ),
            None,
        )
        if child is None:
            raise HTTPException(404, "Approval not found")
        snapshot = child["definition"]
    if not any(
        node["id"] == node_id and node["kind"] == "human_approval"
        for node in snapshot.get("nodes", [])
    ):
        raise HTTPException(404, "Approval not found")
    workflow_id = record.temporal_workflow_id + ("/" + branch if branch else "")
    # Check reviewer visibility before contacting Temporal. The projection
    # only authorizes discovery; every decision is checked against live state.
    if record.owner != identity:
        projected = await session.scalar(
            select(ApprovalRecord).where(
                ApprovalRecord.execution_id == execution_id,
                ApprovalRecord.workflow_id == workflow_id,
                ApprovalRecord.node_id == node_id,
                ApprovalRecord.data["reviewers"].has_key(identity),
            )
        )
        if projected is None:
            raise HTTPException(404, "Approval not found")
    handle = client.get_workflow_handle(
        workflow_id,
        run_id=record.temporal_run_id if not branch else None,
    )
    try:
        states = await read_approvals(handle, settings.temporal_rpc_timeout)
    except WorkflowQueryFailedError:
        raise HTTPException(503, "Temporal approval query unavailable") from None
    except RPCError as err:
        raise temporal_error(err) from None
    for state in states:
        if state["node_id"] == node_id and visible(state, identity):
            await project_approval(session, state)
            await session.commit()
            return handle, {
                **state,
                "workflow_name": snapshot["workflow_name"],
                "workflow_version": snapshot["workflow_version"],
            }
    raise HTTPException(404, "Approval not found")


BRANCH_PATTERN = r"^(?:[a-z][a-z0-9_-]{0,62}(?:/[a-z][a-z0-9_-]{0,62}){0,2})?$"


@router.get("/approvals")
async def list_approvals(
    session: SessionDep,
    client: TemporalClientDep,
    settings: SettingsDep,
    identity: RequiredIdentityDep,
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0),
) -> list[dict]:
    rows = (
        await session.execute(
            select(ApprovalRecord, ExecutionRecord.temporal_workflow_id)
            .join(ExecutionRecord, ExecutionRecord.id == ApprovalRecord.execution_id)
            .where(
                ApprovalRecord.status == "pending",
                (ExecutionRecord.owner == identity)
                | ApprovalRecord.data["reviewers"].has_key(identity),
            )
            .order_by(
                ApprovalRecord.opened_at,
                ApprovalRecord.workflow_id,
                ApprovalRecord.node_id,
            )
            .limit(limit)
            .offset(offset)
        )
    ).all()
    items = []
    for row, root in rows:
        branch = row.workflow_id.removeprefix(root).lstrip("/")
        node_id = row.node_id
        try:
            _, data = await approval_state(
                row.execution_id,
                node_id,
                branch,
                session,
                client,
                settings,
                identity,
            )
        except HTTPException as err:
            if err.status_code == 404:
                continue
            raise
        if data["status"] == "pending":
            items.append(public(data, branch))
    return items


@router.get("/executions/{execution_id}/approvals/{node_id}")
async def get_approval(
    execution_id: uuid.UUID,
    node_id: str,
    session: SessionDep,
    client: TemporalClientDep,
    settings: SettingsDep,
    identity: RequiredIdentityDep,
    branch: str = Query("", pattern=BRANCH_PATTERN),
) -> dict:
    _, data = await approval_state(
        execution_id, node_id, branch, session, client, settings, identity
    )
    return public(data, branch)


@router.post("/executions/{execution_id}/approvals/{node_id}/decision")
async def decide_approval(
    execution_id: uuid.UUID,
    node_id: str,
    body: Decision,
    session: SessionDep,
    client: TemporalClientDep,
    settings: SettingsDep,
    identity: RequiredIdentityDep,
    branch: str = Query("", pattern=BRANCH_PATTERN),
) -> dict:
    handle, previous = await approval_state(
        execution_id,
        node_id,
        branch,
        session,
        client,
        settings,
        identity,
    )
    request = {**body.model_dump(), "node_id": node_id, "reviewer": identity}
    if previous["status"] != "pending":
        if (
            all(
                previous.get(k) == value
                for k, value in request.items()
                if k != "decision"
            )
            and previous["status"] == body.decision
        ):
            return public(previous, branch)
        raise HTTPException(409, "Approval already resolved")
    try:
        update_id = content_hash(request)
    except ValueError as err:
        raise HTTPException(422, str(err)) from None
    try:
        data = await handle.execute_update(
            GraphWorkflow.decide_approval,
            request,
            id=update_id,
            rpc_timeout=settings.temporal_rpc_timeout,
        )
    except WorkflowUpdateFailedError as err:
        cause = err.cause
        status = 409
        if isinstance(cause, ApplicationError):
            status = {
                "InvalidApproval": 422,
                "ApprovalForbidden": 403,
                "ApprovalNotFound": 404,
            }.get(cause.type or "", 409)
        raise HTTPException(status, str(cause)) from None
    except RPCError as err:
        raise temporal_error(err) from None
    await project_approval(session, data)
    await session.commit()
    return public(
        {
            **data,
            "workflow_name": previous["workflow_name"],
            "workflow_version": previous["workflow_version"],
        },
        branch,
    )


@router.post("/executions/{execution_id}/cancel", status_code=202)
async def cancel_execution(
    execution_id: uuid.UUID,
    session: SessionDep,
    client: TemporalClientDep,
    settings: SettingsDep,
    identity: RequiredIdentityDep,
) -> Response:
    record = await session.get(ExecutionRecord, execution_id)
    if record is None or record.owner != identity:
        raise HTTPException(404, "Execution not found")
    handle = client.get_workflow_handle(
        record.temporal_workflow_id, run_id=record.temporal_run_id
    )
    try:
        await handle.cancel(rpc_timeout=settings.temporal_rpc_timeout)
    except RPCError as err:
        raise temporal_error(err) from None
    return Response(status_code=202)
