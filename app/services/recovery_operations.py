"""Configuration transitions of active executions (recovery operations).

Flow: the owner reviews a recovery preview, then confirms it with
``POST /executions/{id}/recovery``, passing the preview's ``plan_id``, the
generation it was computed for and an idempotency key. This module:

1. re-derives the plan and rejects it when it changed (stale preview) or the
   execution's selected generation moved on (optimistic concurrency);
2. records a ``REQUESTED`` operation. The database serializes concurrent
   transitions (one live operation per target generation) and replays
   duplicates (same key, same request);
3. sends the ``apply_configuration`` Update to the running execution, with the
   operation ID as the Update ID (Temporal deduplicates retries), and waits
   only until the workflow has *accepted* it.

The workflow then quiesces, runs ``RecoveryGenerationWorkflow`` as a child and
resumes on the target version; that child persists the lifecycle and timeline.
Saving a configuration never changes an execution: only this call does.

Not yet supported, and rejected with 409: completed executions (derived
executions are the next stage) and chained transitions (generation > 0).
"""

from __future__ import annotations

import uuid
from dataclasses import asdict
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from temporalio.client import (
    WorkflowExecutionStatus,
    WorkflowUpdateFailedError,
    WorkflowUpdateStage,
)
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError

from app.db.models import RecoveryEvent, RecoveryOperation
from app.registry.graph import GraphDefinition
from app.services.errors import ConflictError, NotFoundError
from app.services.recovery import digest
from app.services.workflow_service import compile_graph_definition

OPERATION_NAMESPACE = uuid.UUID("6f0e3c4e-7a51-4d2b-9a3e-2f1d8c0b5e17")


def operation_id(execution_id: uuid.UUID, key: str) -> uuid.UUID:
    return uuid.uuid5(OPERATION_NAMESPACE, f"{execution_id}:{key}")


def describe_operation(op: RecoveryOperation) -> dict[str, Any]:
    decisions = op.decisions or {}
    planned = {k: v["decision"] for k, v in (op.planned.get("nodes") or {}).items()}

    def nodes(*wanted: str, source: dict[str, str]) -> list[str]:
        return sorted(k for k, v in source.items() if v in wanted)

    return {
        "operation_id": str(op.id),
        "execution_id": str(op.execution_id),
        "state": op.state,
        "plan_id": op.plan_id,
        "source_version": str(op.source_version),
        "target_version": str(op.target_version),
        "source_generation": op.source_generation,
        "target_generation": op.target_generation,
        "recovery_workflow_id": op.recovery_workflow_id,
        "planned_decisions": planned,
        "decisions": decisions,
        "reused": nodes("REUSE", source=decisions),
        "recomputed": nodes("RECOMPUTE", source=decisions),
        "awaiting_upstream": (
            nodes("WAIT_FOR_UPSTREAM", source=planned) if not decisions else []
        ),
        "deferred": nodes("DEFERRED", source=decisions),
        "error": op.error,
        "created_at": op.created_at.isoformat() if op.created_at else None,
        "completed_at": op.completed_at.isoformat() if op.completed_at else None,
    }


async def _fail(session, op: RecoveryOperation, kind: str, message: str) -> None:
    op.state = "FAILED"
    op.error = {"type": kind, "message": message}
    op.updated_at = op.completed_at = datetime.now(UTC)
    session.add(
        RecoveryEvent(
            operation_id=op.id,
            seq=-1,  # API-side events use negative sequence numbers
            kind="rejected",
            detail=op.error,
        )
    )
    await session.commit()


async def apply_transition(
    session,
    client,
    settings,
    preview,
    *,
    identity: str,
    expected_generation: int,
    plan_id: str,
    idempotency_key: str,
) -> tuple[dict[str, Any], bool]:
    """Request a transition. Returns (operation view, replayed)."""
    execution, source, target = preview.execution, preview.source, preview.target
    op_id = operation_id(execution.id, idempotency_key)
    fingerprint = digest(
        [str(target.id), expected_generation, plan_id, str(execution.id)]
    )
    existing = await session.get(RecoveryOperation, op_id)
    if existing is not None:
        if existing.request_fingerprint != fingerprint:
            raise ConflictError(
                "Idempotency key was already used for a different transition",
                {"operation_id": str(op_id)},
            )
        if existing.state != "REQUESTED":
            return describe_operation(existing), True
        op = existing  # the previous attempt may not have reached Temporal
    else:
        if expected_generation != execution.selected_generation:
            raise ConflictError(
                "The execution's selected generation changed; refresh the preview",
                {"selected_generation": execution.selected_generation},
            )
        if expected_generation != 0:
            raise ConflictError(
                "Chained configuration transitions (generation > 0) are not "
                "supported yet"
            )
        if preview.plan["plan_id"] != plan_id:
            raise ConflictError(
                "The recovery plan changed since it was previewed; review it again",
                {"plan_id": preview.plan["plan_id"]},
            )
        snapshot = await compile_graph_definition(
            session,
            GraphDefinition.model_validate(target.definition),
            workflow_id=str(target.id),
            name=target.name,
            version=target.version,
            owner=target.owner,
            routes=settings.task_routes,
            allowed_capabilities=settings.allowed_capabilities,
        )
        op = RecoveryOperation(
            id=op_id,
            execution_id=execution.id,
            owner=identity,
            idempotency_key=idempotency_key,
            request_fingerprint=fingerprint,
            plan_id=plan_id,
            source_version=source.id,
            target_version=target.id,
            source_generation=expected_generation,
            target_generation=expected_generation + 1,
            state="REQUESTED",
            planned=preview.plan,
            target_snapshot=asdict(snapshot),
            recovery_workflow_id=f"{execution.temporal_workflow_id}/recovery-{op_id}",
        )
        session.add(op)
        try:
            await session.commit()
        except IntegrityError:
            await session.rollback()
            raise ConflictError(
                "Another configuration transition of this execution is in progress"
            ) from None

    handle = client.get_workflow_handle(execution.temporal_workflow_id)
    try:
        description = await handle.describe(rpc_timeout=settings.temporal_rpc_timeout)
    except RPCError:
        description = None
    if description is None or description.status != WorkflowExecutionStatus.RUNNING:
        await _fail(
            session,
            op,
            "ExecutionNotActive",
            "Execution is not running; derived executions for completed runs "
            "are not supported yet",
        )
        raise ConflictError(
            "Only running executions accept configuration transitions",
            {"operation_id": str(op.id)},
        )

    affected = sorted(
        key
        for key, item in preview.plan["nodes"].items()
        if item["decision"] != "REUSE"
    )
    request = {
        "operation_id": str(op.id),
        "expected_generation": expected_generation,
        "target_snapshot": op.target_snapshot,
        "affected": affected,
        "recovery_workflow_id": op.recovery_workflow_id,
        "recovery": {
            "execution_id": str(execution.id),
            "operation_id": str(op.id),
            "source_version": str(source.id),
            "target_version": str(target.id),
            "expected_generation": expected_generation,
            "source_definition": source.definition,
            "target_definition": target.definition,
            "previous": preview.accepted,
            "profiles": preview.profiles,
            "parallelism": op.target_snapshot["max_concurrency"],
        },
    }
    from app.workflows.graph_workflow import GraphWorkflow

    try:
        await handle.start_update(
            GraphWorkflow.apply_configuration,
            request,
            id=str(op.id),
            wait_for_stage=WorkflowUpdateStage.ACCEPTED,
            rpc_timeout=settings.temporal_rpc_timeout,
        )
    except WorkflowUpdateFailedError as err:
        cause = err.cause
        message = cause.message if isinstance(cause, ApplicationError) else str(err)
        await _fail(session, op, "TransitionRejected", message)
        raise ConflictError(message, {"operation_id": str(op.id)}) from None
    await session.refresh(op)
    return describe_operation(op), existing is not None


async def get_operation(session, op_id: uuid.UUID, identity: str) -> RecoveryOperation:
    op = await session.get(RecoveryOperation, op_id)
    if op is None or op.owner != identity:
        raise NotFoundError("Unknown recovery operation")
    return op


async def timeline(session, op_id: uuid.UUID) -> list[dict[str, Any]]:
    rows = await session.scalars(
        select(RecoveryEvent)
        .where(RecoveryEvent.operation_id == op_id)
        .order_by(RecoveryEvent.seq)
    )
    return [
        {
            "seq": row.seq,
            "kind": row.kind,
            "node_id": row.node_id,
            "detail": row.detail,
            "recorded_at": row.recorded_at.isoformat(),
        }
        for row in rows
    ]


async def history(session, execution_id: uuid.UUID) -> list[dict[str, Any]]:
    rows = await session.scalars(
        select(RecoveryOperation)
        .where(RecoveryOperation.execution_id == execution_id)
        .order_by(RecoveryOperation.created_at, RecoveryOperation.id)
    )
    return [describe_operation(row) for row in rows]
