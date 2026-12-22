"""Temporal activity boundary for recovery operations.

Every activity here is idempotent under Temporal retries:

- ``recovery.record.v1`` appends timeline events keyed by (operation, seq)
  and only moves the lifecycle state forward;
- ``recovery.publish_generation.v1`` swaps the selected output set and
  completes the operation in one transaction, fenced by the generation;
- ``recovery.load_outputs.v1`` only reads;
- ``recovery.recompute_node.v1`` writes one lineage row per (run, node).
"""

from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.activities.persistence import session_factory
from app.db.models import (
    RECOVERY_STATES,
    RECOVERY_TERMINAL,
    OutputArtifact,
    OutputLineage,
    RecoveryEvent,
    RecoveryOperation,
)
from app.db.recovery_selection import RecoverySelectionConflict, publish_generation
from app.workflows.control_types import EXECUTION_WORKFLOW_PREFIX

PUBLISH_GENERATION = "recovery.publish_generation.v1"
RECORD_RECOVERY = "recovery.record.v1"
LOAD_OUTPUTS = "recovery.load_outputs.v1"
RECOMPUTE_NODE = "recovery.recompute_node.v1"


def _rejected(message: str, kind: str = "RecoveryNodeRejected") -> ApplicationError:
    return ApplicationError(message, type=kind, non_retryable=True)


def _root_scope(execution_id: UUID) -> None:
    root_id = (activity.info().workflow_id or "").split("/")[0]
    if root_id != f"{EXECUTION_WORKFLOW_PREFIX}{execution_id}":
        raise _rejected("Invalid recovery execution scope", "RecoveryScopeRejected")


async def _operation(session, operation_id: str, *, lock: bool = False):
    """The operation this recovery run belongs to (workflow ID must match)."""
    operation = await session.get(
        RecoveryOperation, UUID(operation_id), with_for_update=lock
    )
    if operation is None or operation.recovery_workflow_id != (
        activity.info().workflow_id or ""
    ):
        raise _rejected("Unknown recovery operation", "RecoveryScopeRejected")
    return operation


def _forward(current: str, new: str) -> bool:
    if current in RECOVERY_TERMINAL:
        return False
    if new in RECOVERY_TERMINAL:
        return True
    return RECOVERY_STATES.index(new) > RECOVERY_STATES.index(current)


@activity.defn(name=RECORD_RECOVERY)
async def record_recovery(request: dict) -> str:
    """Append timeline events and advance the lifecycle state (never backwards)."""
    async with session_factory().begin() as session:
        operation = await _operation(session, request["operation_id"], lock=True)
        events: list[dict[str, Any]] = request.get("events") or []
        if events:
            await session.execute(
                insert(RecoveryEvent)
                .values(
                    [
                        {
                            "operation_id": operation.id,
                            "seq": request["seq"] + i,
                            "kind": event["kind"],
                            "node_id": event.get("node_id"),
                            "detail": event.get("detail") or {},
                        }
                        for i, event in enumerate(events)
                    ]
                )
                .on_conflict_do_nothing()
            )
        state = request.get("state")
        if state is not None and _forward(operation.state, state):
            operation.state = state
            operation.updated_at = datetime.now(UTC)
            if request.get("error") is not None:
                operation.error = request["error"]
            if request.get("decisions") is not None:
                operation.decisions = request["decisions"]
            if state in RECOVERY_TERMINAL:
                operation.completed_at = operation.updated_at
        return operation.state


@activity.defn(name=PUBLISH_GENERATION)
async def publish_recovery_generation(request: dict) -> int:
    execution_id = UUID(request["execution_id"])
    _root_scope(execution_id)
    outputs = {node: UUID(ref) for node, ref in request["outputs"].items()}
    try:
        async with session_factory().begin() as session:
            operation = None
            if request.get("operation_id"):
                operation = await _operation(
                    session, request["operation_id"], lock=True
                )
                if operation.state == "COMPLETED":
                    return operation.target_generation
                if (
                    operation.state in RECOVERY_TERMINAL
                    or operation.execution_id != execution_id
                    or operation.source_generation != request["expected_generation"]
                ):
                    raise RecoverySelectionConflict("Recovery operation is not live")
            generation = await publish_generation(
                session,
                execution_id=execution_id,
                expected_generation=request["expected_generation"],
                outputs=outputs,
            )
            if operation is not None:
                # Same transaction as the selection swap: the operation is
                # COMPLETED exactly when its outputs became authoritative.
                operation.state = "COMPLETED"
                operation.decisions = request.get("decisions")
                operation.updated_at = operation.completed_at = datetime.now(UTC)
            return generation
    except RecoverySelectionConflict as err:
        raise _rejected(str(err), "RecoverySelectionConflict") from None


@activity.defn(name=LOAD_OUTPUTS)
async def load_recovery_outputs(request: dict) -> dict[str, Any]:
    """Payloads of selected references, for the execution that adopts them."""
    execution_id = UUID(request["execution_id"])
    _root_scope(execution_id)
    found: dict[str, Any] = {}
    async with session_factory()() as session:
        for node, ref in request["references"].items():
            row = await session.get(OutputLineage, UUID(ref))
            if (
                row is None
                or row.execution_id != execution_id
                or row.workflow_path
                or row.node_id != node
            ):
                raise _rejected(f"Invalid output reference for {node}")
            artifact = await session.get(
                OutputArtifact, (execution_id, row.output_hash)
            )
            if artifact is None:
                raise _rejected(f"Missing output artifact for {node}")
            found[node] = artifact.payload
    return found


@activity.defn(name=RECOMPUTE_NODE)
async def recompute_recovery_node(request: dict) -> dict:
    """Recompute a side-effect-free node from pinned records and artifact references.

    Conditional nodes are supported: the node's condition is re-evaluated on
    the selected upstream outputs. A condition that became false means the
    target version would skip the node, which recovery cannot express, so the
    node is rejected (``RecoveryBranchChanged``) instead of silently rerouted.
    """
    from app.db.models import (
        ExecutionBudget,
        ExecutionRecord,
        WorkflowRecord,
    )
    from app.registry.activities import get_activity
    from app.registry.definitions import validate_payload
    from app.registry.graph import GraphDefinition
    from app.services.recovery import contract, dependencies, digest, input_fingerprint
    from app.services.recovery_profile import runtime_profile
    from app.services.workflow_service import compile_graph_definition
    from app.settings import get_settings
    from app.workflows.conditions import evaluate
    from app.workflows.graph_mapping import resolve_graph_mapping

    info = activity.info()
    execution_id = UUID(request["execution_id"])
    version_id = UUID(request["version_id"])
    generation = request["generation"]
    node_id = request["node_id"]

    def reject(message):
        return ApplicationError(
            message, type="RecoveryNodeRejected", non_retryable=True
        )

    if (info.workflow_id or "").split("/")[
        0
    ] != f"{EXECUTION_WORKFLOW_PREFIX}{execution_id}":
        raise reject("Invalid recovery execution scope")
    if request.get("operation_id"):
        async with session_factory()() as session:
            operation = await _operation(session, request["operation_id"])
            if (
                operation.state in RECOVERY_TERMINAL
                or operation.execution_id != execution_id
                or operation.target_version != version_id
                or operation.target_generation != generation
            ):
                raise reject("Recovery operation is not live for this node")

    scope = (
        OutputLineage.execution_id == execution_id,
        OutputLineage.run_id == info.workflow_run_id,
        OutputLineage.node_id == node_id,
    )

    async with session_factory()() as session:
        execution = await session.get(ExecutionRecord, execution_id)
        target = await session.get(WorkflowRecord, version_id)
        if execution is None or target is None or execution.owner is None:
            raise reject("Recovery execution or version unavailable")
        source = await session.get(WorkflowRecord, execution.workflow_id)
        if (
            source is None
            or target.owner != execution.owner
            or source.owner != target.owner
            or source.name != target.name
        ):
            raise reject("Recovery version outside execution scope")
        if await session.get(ExecutionBudget, execution_id) is not None:
            raise reject("Budgeted recovery requires a budget-aware adapter")
        existing = await session.scalar(select(OutputLineage).where(*scope))
        if existing is not None:
            if existing.generation != generation or existing.version_id != version_id:
                raise reject("Conflicting recovery activity identity")
            return _recovery_record(existing)
        if execution.selected_generation + 1 != generation:
            raise reject("Recovery generation changed")
        definition = GraphDefinition.model_validate(target.definition)
        snapshot = await compile_graph_definition(
            session,
            definition,
            workflow_id=str(target.id),
            name=target.name,
            version=target.version,
            owner=target.owner,
            allowed_capabilities=get_settings().allowed_capabilities,
        )
        node = next((item for item in snapshot.nodes if item.id == node_id), None)
        if node is None or node.step is None:
            raise reject("Recovery requires an activity node")
        step = node.step
        registered = get_activity(step.activity, step.activity_version)
        profile = runtime_profile(step.activity, step.activity_version)
        if (
            registered is None
            or registered.side_effects not in {"none", "read_external"}
            or step.compensation is not None
            or profile.get("unversioned_external")
            or profile.get("llm_provider") not in {None, "mock"}
        ):
            raise reject("Recovery activity has unsupported provider or effects")
        raw_node = next(
            item for item in target.definition["nodes"] if item["id"] == node_id
        )
        upstream = request["upstream"]
        if set(upstream) != set(dependencies(raw_node)):
            raise reject("Recovery upstream set does not match the node contract")
        resolved = {}
        for key, ref in upstream.items():
            row = await session.get(OutputLineage, UUID(ref["reference"]))
            if (
                row is None
                or row.execution_id != execution_id
                or row.workflow_path
                or row.node_id != key
                or row.output_hash != ref["output_hash"]
                or row.generation > generation
            ):
                raise reject("Invalid recovery upstream output")
            artifact = await session.get(
                OutputArtifact, (execution_id, row.output_hash)
            )
            if artifact is None:
                raise reject("Recovery upstream artifact is missing")
            resolved[key] = artifact.payload
        if node.when is not None and not evaluate(
            node.when, initial=execution.input, outputs=resolved
        ):
            raise ApplicationError(
                f"Condition of {node_id} is false for the selected upstream "
                "outputs; the target version would skip it",
                type="RecoveryBranchChanged",
                non_retryable=True,
            )
        payload = validate_payload(
            registered.input_model,
            resolve_graph_mapping(
                node.input_mapping,
                initial=execution.input,
                outputs=resolved,
            ),
        )
        signature = contract(raw_node, target.definition.get("configuration") or {})
    hashes = {key: ref["output_hash"] for key, ref in upstream.items()}
    output = validate_payload(
        registered.output_model, await registered.function(payload)
    )
    content_hash = digest(output)
    async with session_factory().begin() as session:
        result = await session.execute(
            insert(OutputLineage)
            .values(
                execution_id=execution_id,
                version_id=version_id,
                run_id=info.workflow_run_id,
                workflow_path="",
                node_id=node_id,
                generation=generation,
                attempt=info.attempt,
                fingerprint=input_fingerprint(
                    digest([signature, profile]), digest([payload]), hashes
                ),
                output_hash=content_hash,
                started_at=info.started_time,
                details={
                    "contract_hash": signature,
                    "runtime_profile": profile,
                    "upstream_hashes": hashes,
                    "upstream_executions": {
                        key: ref["reference"] for key, ref in upstream.items()
                    },
                },
            )
            .on_conflict_do_nothing(constraint="uq_agent_run_node")
        )
        if getattr(result, "rowcount", 0):
            await session.execute(
                insert(OutputArtifact)
                .values(
                    execution_id=execution_id, content_hash=content_hash, payload=output
                )
                .on_conflict_do_nothing()
            )
        row = (await session.scalars(select(OutputLineage).where(*scope))).one()
        return _recovery_record(row)


def _recovery_record(row) -> dict:
    return {
        **row.details,
        "reference": str(row.id),
        "output_hash": row.output_hash,
        "execution_id": str(row.execution_id),
        "version_id": str(row.version_id),
        "generation": row.generation,
    }
