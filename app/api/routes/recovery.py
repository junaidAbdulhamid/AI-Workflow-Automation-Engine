"""Owner-scoped history and read-only recovery previews."""

import logging
from dataclasses import dataclass
from uuid import UUID

from fastapi import APIRouter, Query, Response
from pydantic import BaseModel, ConfigDict, Field, JsonValue
from sqlalchemy import select
from temporalio.service import RPCError, RPCStatusCode

from app.api.deps import SessionDep, SettingsDep, TemporalClientDep
from app.api.identity import RequiredIdentityDep
from app.api.schemas import WorkflowOut
from app.db.models import ExecutionRecord, OutputLineage, SelectedOutput, WorkflowRecord
from app.observability.runtime import span
from app.registry.graph import GraphDefinition
from app.services import recovery_operations
from app.services.errors import ConflictError, NotFoundError, TemporalUnavailableError
from app.services.recovery import differences, digest, plan
from app.services.recovery_profile import runtime_profile
from app.services.workflow_service import create_workflow

router = APIRouter(tags=["recovery"])
log = logging.getLogger(__name__)


async def owned(session, model, key, identity):
    row = await session.get(model, key)
    if row is None or row.owner != identity:
        raise NotFoundError("Resource unavailable")
    return row


async def same_family(session, source, target_id, identity):
    target = await owned(session, WorkflowRecord, target_id, identity)
    if source.owner != target.owner or source.name != target.name:
        raise NotFoundError("Unknown configuration version")
    return target


@router.get("/workflows/{workflow_id}/compare/{target_id}")
async def compare(
    workflow_id: UUID,
    target_id: UUID,
    session: SessionDep,
    identity: RequiredIdentityDep,
) -> dict:
    source = await owned(session, WorkflowRecord, workflow_id, identity)
    target = await same_family(session, source, target_id, identity)
    return {
        "source_version": str(source.id),
        "target_version": str(target.id),
        "differences": differences(source.definition, target.definition),
    }


def describe(row):
    return {
        **row.details,
        "execution_id": str(row.execution_id),
        "version_id": str(row.version_id),
        "generation": row.generation,
        "output_hash": row.output_hash,
        "reference": str(row.id),
        "input_fingerprint": row.fingerprint,
        "attempt": row.attempt,
        "activity_id": row.node_id,
        "workflow_path": row.workflow_path,
        "run_id": row.run_id,
        "status": "completed",
        "started_at": row.started_at.isoformat(),
        "completed_at": row.completed_at.isoformat(),
    }


@router.get("/executions/{execution_id}/lineage/{node_id}")
async def lineage(
    execution_id: UUID,
    node_id: str,
    session: SessionDep,
    identity: RequiredIdentityDep,
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=200),
) -> list[dict]:
    await owned(session, ExecutionRecord, execution_id, identity)
    rows = await session.scalars(
        select(OutputLineage)
        .where(
            OutputLineage.execution_id == execution_id, OutputLineage.node_id == node_id
        )
        .order_by(OutputLineage.completed_at, OutputLineage.id)
        .offset(offset)
        .limit(limit)
    )
    return [describe(row) for row in rows]


async def acknowledged(client, workflow_id, run_id, candidates, timeout):
    """Accept lineage only when Temporal recorded the same result for this run."""
    if not candidates or not run_id:
        return {}
    handle = client.get_workflow_handle(workflow_id, run_id=run_id)
    scheduled = {}
    accepted = {}
    async for event in handle.fetch_history_events(rpc_timeout=timeout):
        if event.HasField("activity_task_scheduled_event_attributes"):
            key = event.activity_task_scheduled_event_attributes.activity_id
            if key in candidates:
                scheduled[event.event_id] = key
        elif event.HasField("activity_task_completed_event_attributes"):
            completion = event.activity_task_completed_event_attributes
            key = scheduled.get(completion.scheduled_event_id)
            if key is not None:
                values = await client.data_converter.decode(completion.result.payloads)
                if (
                    len(values) == 1
                    and digest(values[0]) == candidates[key]["output_hash"]
                ):
                    accepted[key] = candidates[key]
    return accepted


@dataclass
class Preview:
    execution: ExecutionRecord
    source: WorkflowRecord
    target: WorkflowRecord
    plan: dict
    accepted: dict
    profiles: dict


async def compute_preview(
    session, client, settings, execution_id, target_id, identity
) -> Preview:
    """The read-only recovery plan; reused unchanged by the apply endpoint."""
    execution = await owned(session, ExecutionRecord, execution_id, identity)
    source = await owned(session, WorkflowRecord, execution.workflow_id, identity)
    target = await same_family(session, source, target_id, identity)
    if "nodes" not in target.definition or "nodes" not in source.definition:
        raise ConflictError("Recovery previews require graph definitions")
    rows = await session.scalars(
        select(OutputLineage)
        .join(SelectedOutput, SelectedOutput.lineage_id == OutputLineage.id)
        .where(
            SelectedOutput.execution_id == execution_id,
            SelectedOutput.workflow_path == "",
            OutputLineage.execution_id == execution_id,
            OutputLineage.version_id == source.id,
        )
    )
    candidates = {
        row.node_id: describe(row)
        for row in rows
        if row.run_id == execution.temporal_run_id
    }
    workflow_id, run_id = execution.temporal_workflow_id, execution.temporal_run_id
    original, candidate = source.definition, target.definition
    source_id = str(source.id)
    # Keep the rows usable after the read transaction ends.
    session.expunge_all()
    await session.rollback()
    try:
        accepted = await acknowledged(
            client, workflow_id, run_id, candidates, settings.temporal_rpc_timeout
        )
    except RPCError as err:
        if err.status != RPCStatusCode.NOT_FOUND:
            raise TemporalUnavailableError(
                "Could not verify activity acknowledgments"
            ) from None
        accepted = {}
    profiles = {
        n["id"]: runtime_profile(n["activity"], n.get("version"))
        for n in candidate["nodes"]
        if n.get("activity")
    }
    result = plan(
        str(execution_id),
        source_id,
        str(target_id),
        original,
        candidate,
        accepted,
        profiles=profiles,
    )
    return Preview(execution, source, target, result, accepted, profiles)


@router.get("/executions/{execution_id}/recovery-preview/{target_id}")
async def preview(
    execution_id: UUID,
    target_id: UUID,
    session: SessionDep,
    client: TemporalClientDep,
    settings: SettingsDep,
    identity: RequiredIdentityDep,
) -> dict:
    result = (
        await compute_preview(
            session, client, settings, execution_id, target_id, identity
        )
    ).plan
    for node, item in result["nodes"].items():
        attrs = {
            "execution_id": str(execution_id),
            "plan_id": result["plan_id"],
            "configuration_version": str(target_id),
            "agent_id": node,
            "decision": item["decision"],
            "reason": item["reason"],
        }
        with span("engine.recovery.decision", attrs):
            log.info("Recovery preview decision", extra={"integrity": attrs})
    return result


@router.get("/executions/{execution_id}/outputs/{reference}/consumers")
async def consumers(
    execution_id: UUID,
    reference: UUID,
    session: SessionDep,
    identity: RequiredIdentityDep,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> list[dict]:
    await owned(session, ExecutionRecord, execution_id, identity)
    output = await session.get(OutputLineage, reference)
    if output is None or output.execution_id != execution_id:
        raise NotFoundError("Unknown output reference")
    rows = await session.scalars(
        select(OutputLineage)
        .where(
            OutputLineage.execution_id == execution_id,
            OutputLineage.details.contains(
                {"consumed_executions": {output.node_id: str(reference)}}
            ),
        )
        .order_by(OutputLineage.completed_at, OutputLineage.id)
        .offset(offset)
        .limit(limit)
    )
    return [describe(row) for row in rows]


@router.get("/workflows/{workflow_id}/versions", response_model=list[WorkflowOut])
async def versions(
    workflow_id: UUID,
    session: SessionDep,
    identity: RequiredIdentityDep,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
):
    source = await owned(session, WorkflowRecord, workflow_id, identity)
    rows = await session.scalars(
        select(WorkflowRecord)
        .where(WorkflowRecord.name == source.name, WorkflowRecord.owner == identity)
        .order_by(WorkflowRecord.version.desc())
        .offset(offset)
        .limit(limit)
    )
    return [WorkflowOut.model_validate(row, from_attributes=True) for row in rows]


class VersionEdit(BaseModel):
    model_config = ConfigDict(extra="forbid")
    configuration: dict[str, JsonValue]


@router.post(
    "/workflows/{workflow_id}/versions", response_model=WorkflowOut, status_code=201
)
async def save_configuration(
    workflow_id: UUID,
    body: VersionEdit,
    session: SessionDep,
    identity: RequiredIdentityDep,
    settings: SettingsDep,
):
    source = await owned(session, WorkflowRecord, workflow_id, identity)
    if "nodes" not in source.definition:
        raise ConflictError("Configuration bindings require a graph definition")
    definition = GraphDefinition.model_validate(
        {**source.definition, "configuration": body.configuration}
    )
    row = await create_workflow(
        session,
        name=source.name,
        definition=definition,
        owner=identity,
        shared=source.shared,
        layout=source.layout,
        parent_version_id=source.id,
        allowed_capabilities=settings.allowed_capabilities,
    )
    return WorkflowOut.model_validate(row, from_attributes=True)


# ----------------------------------------------------- configuration transitions


class TransitionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    target_version: UUID
    expected_generation: int = Field(ge=0)
    plan_id: str = Field(min_length=64, max_length=64)
    idempotency_key: str = Field(min_length=1, max_length=128)


@router.post("/executions/{execution_id}/recovery", status_code=202)
async def apply_transition(
    execution_id: UUID,
    body: TransitionRequest,
    response: Response,
    session: SessionDep,
    client: TemporalClientDep,
    settings: SettingsDep,
    identity: RequiredIdentityDep,
) -> dict:
    """Confirm a previewed transition of a running execution to another version."""
    found = await compute_preview(
        session, client, settings, execution_id, body.target_version, identity
    )
    view, replayed = await recovery_operations.apply_transition(
        session,
        client,
        settings,
        found,
        identity=identity,
        expected_generation=body.expected_generation,
        plan_id=body.plan_id,
        idempotency_key=body.idempotency_key,
    )
    if replayed:
        response.status_code = 200
    response.headers["Location"] = f"/recovery/{view['operation_id']}"
    return view


@router.get("/executions/{execution_id}/recovery")
async def recovery_history(
    execution_id: UUID, session: SessionDep, identity: RequiredIdentityDep
) -> list[dict]:
    await owned(session, ExecutionRecord, execution_id, identity)
    return await recovery_operations.history(session, execution_id)


@router.get("/recovery/{operation_id}")
async def recovery_status(
    operation_id: UUID, session: SessionDep, identity: RequiredIdentityDep
) -> dict:
    op = await recovery_operations.get_operation(session, operation_id, identity)
    return {
        **recovery_operations.describe_operation(op),
        "timeline": await recovery_operations.timeline(session, operation_id),
    }


@router.get("/recovery/{operation_id}/decisions/{node_id}")
async def recovery_decision(
    operation_id: UUID,
    node_id: str,
    session: SessionDep,
    identity: RequiredIdentityDep,
) -> dict:
    op = await recovery_operations.get_operation(session, operation_id, identity)
    planned = (op.planned.get("nodes") or {}).get(node_id)
    if planned is None:
        raise NotFoundError("Unknown node for this recovery operation")
    events = [
        e
        for e in await recovery_operations.timeline(session, operation_id)
        if e["node_id"] == node_id
    ]
    return {
        "operation_id": str(op.id),
        "node_id": node_id,
        "planned": planned,
        "applied": (op.decisions or {}).get(node_id),
        "events": events,
    }
