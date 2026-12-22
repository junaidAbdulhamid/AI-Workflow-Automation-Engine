"""Record the accepted result before acknowledging a version-pinned activity."""

import json
import logging
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from temporalio import activity
from temporalio.exceptions import ApplicationError
from temporalio.worker import ActivityInboundInterceptor, Interceptor

from app.activities.persistence import session_factory
from app.db.models import (
    ExecutionRecord,
    OutputArtifact,
    OutputLineage,
    RecoveryOperation,
    SelectedOutput,
    WorkflowRecord,
)
from app.observability.runtime import span
from app.services.recovery import contract, dependencies, digest, input_fingerprint
from app.services.recovery_profile import runtime_profile
from app.workflows.control_types import BUDGET_PAYLOAD_KEY, EXECUTION_WORKFLOW_PREFIX
from app.workflows.version_headers import (
    CONSUMED_HEADER,
    GENERATION_HEADER,
    PIN_HEADER,
    VersionInbound,
)

log = logging.getLogger(__name__)


class LineageInterceptor(Interceptor):
    def workflow_interceptor_class(self, input):
        return VersionInbound

    def intercept_activity(self, next):
        return Capture(next)


def snapshot_at(snapshot, path):
    for key in path:
        node = next(n for n in snapshot["nodes"] if n["id"] == key)
        snapshot = node["child"]["definition"]
    return snapshot


class Capture(ActivityInboundInterceptor):
    async def execute_activity(self, input):
        header = input.headers.get(PIN_HEADER)
        info = activity.info()
        root, *path = (info.workflow_id or "").split("/")
        if header is None or not root.startswith(EXECUTION_WORKFLOW_PREFIX):
            return await super().execute_activity(input)
        execution = UUID(root.removeprefix(EXECUTION_WORKFLOW_PREFIX))
        version = UUID(header.data.decode())
        generation_header = input.headers.get(GENERATION_HEADER)
        generation = int(generation_header.data) if generation_header else 0
        node_id = info.activity_id
        key = [
            OutputLineage.run_id == info.workflow_run_id,
            OutputLineage.node_id == node_id,
            OutputLineage.execution_id == execution,
            OutputLineage.version_id == version,
        ]
        async with session_factory()() as session:
            record = await session.get(ExecutionRecord, execution)
            if record is None or record.temporal_workflow_id != root:
                raise ApplicationError("Unknown execution scope", non_retryable=True)
            frozen = record.definition_snapshot
            if generation:
                # A node launched after a configuration transition: pinned to
                # the completed operation that created this generation.
                operation = await session.scalar(
                    select(RecoveryOperation).where(
                        RecoveryOperation.execution_id == execution,
                        RecoveryOperation.target_generation == generation,
                        RecoveryOperation.state == "COMPLETED",
                    )
                )
                if operation is None or operation.target_version != version:
                    raise ApplicationError(
                        "Configuration pin mismatch", non_retryable=True
                    )
                frozen = operation.target_snapshot
            snapshot = snapshot_at(frozen, path)
            if snapshot["workflow_id"] != str(version):
                raise ApplicationError("Configuration pin mismatch", non_retryable=True)
            accepted = await session.scalar(select(OutputLineage).where(*key))
            if accepted is not None:
                artifact = await session.get(
                    OutputArtifact, (execution, accepted.output_hash)
                )
                return artifact.payload
            definition = (await session.get(WorkflowRecord, version)).definition
            nodes = definition.get("nodes", definition.get("steps", []))
            idx = next(i for i, n in enumerate(nodes) if n["id"] == node_id)
            node = nodes[idx]
            parents = dependencies(node)
            if "steps" in definition and idx:
                parents = sorted(set(parents) | {nodes[idx - 1]["id"]})
            if generation:
                # Upstream may have been recomputed by a recovery run: use the
                # currently selected outputs, not this run's original rows.
                upstream_query = (
                    select(OutputLineage)
                    .join(SelectedOutput, SelectedOutput.lineage_id == OutputLineage.id)
                    .where(
                        SelectedOutput.execution_id == execution,
                        SelectedOutput.workflow_path == "/".join(path),
                        SelectedOutput.node_id.in_(parents),
                    )
                )
            else:
                upstream_query = select(OutputLineage).where(
                    OutputLineage.execution_id == execution,
                    OutputLineage.run_id == info.workflow_run_id,
                    OutputLineage.node_id.in_(parents),
                )
            previous = (await session.scalars(upstream_query)).all()
        hashes = {row.node_id: row.output_hash for row in previous}
        consumed = (
            json.loads(input.headers[CONSUMED_HEADER].data)
            if CONSUMED_HEADER in input.headers
            else {}
        )
        hashes.update(consumed)
        signature = contract(node, definition.get("configuration") or {})
        resolved = next(
            n
            for n in snapshot.get("nodes", snapshot.get("steps", []))
            if n["id"] == node_id
        )
        step = resolved.get("step", resolved)
        profile = runtime_profile(node["activity"], step.get("activity_version", 1))
        fingerprint = input_fingerprint(
            digest([signature, profile]),
            digest(
                [{k: v for k, v in input.args[0].items() if k != BUDGET_PAYLOAD_KEY}]
            ),
            hashes,
        )
        output = await super().execute_activity(input)
        content_hash = digest(output)
        attrs = {
            "execution_id": str(execution),
            "configuration_version": str(version),
            "agent_id": node_id,
            "generation": generation,
            "input_fingerprint": fingerprint,
            "output_hash": content_hash,
        }
        with span("engine.lineage.accept", attrs):
            async with session_factory().begin() as session:
                # Lock the execution row first. The inserts below take
                # foreign-key share locks on it; locking it only afterwards
                # deadlocked when parallel nodes of one execution committed
                # at the same time (both held the share lock, both waited to
                # upgrade). Publication takes the same lock first, so this
                # also orders captures against generation swaps.
                selected_generation = await session.scalar(
                    select(ExecutionRecord.selected_generation)
                    .where(ExecutionRecord.id == execution)
                    .with_for_update()
                )
                details = {
                    "contract_hash": signature,
                    "runtime_profile": profile,
                    "declared_versions": {
                        k: v
                        for k, v in (node.get("integrity") or {}).items()
                        if k != "bindings"
                    },
                    "upstream_hashes": hashes,
                    "consumed_hashes": consumed,
                    "consumed_executions": {
                        p.node_id: str(p.id)
                        for p in previous
                        if consumed.get(p.node_id) == p.output_hash
                    },
                    "upstream_executions": {p.node_id: str(p.id) for p in previous},
                    "bindings": list(
                        (node.get("integrity") or {}).get("bindings", {}).values()
                    ),
                }
                await session.execute(
                    insert(OutputLineage)
                    .values(
                        execution_id=execution,
                        version_id=version,
                        workflow_path="/".join(path),
                        run_id=info.workflow_run_id,
                        node_id=node_id,
                        attempt=info.attempt,
                        fingerprint=fingerprint,
                        output_hash=content_hash,
                        details=details,
                        started_at=info.started_time,
                        generation=generation,
                    )
                    .on_conflict_do_nothing(constraint="uq_agent_run_node")
                )
                row = (await session.scalars(select(OutputLineage).where(*key))).one()
                if row.output_hash == content_hash:
                    await session.execute(
                        insert(OutputArtifact)
                        .values(
                            execution_id=execution,
                            content_hash=content_hash,
                            payload=output,
                        )
                        .on_conflict_do_nothing()
                    )
                # Fencing: only a result of the currently selected generation
                # becomes authoritative. A late result from an older generation
                # keeps its lineage row (audit) but is never selected.
                if selected_generation == generation:
                    await session.execute(
                        insert(SelectedOutput)
                        .values(
                            execution_id=execution,
                            workflow_path="/".join(path),
                            node_id=node_id,
                            lineage_id=row.id,
                        )
                        .on_conflict_do_nothing()
                    )
                artifact = await session.get(
                    OutputArtifact, (execution, row.output_hash)
                )
                log.info(
                    "Accepted agent output",
                    extra={"integrity": {**attrs, "output_hash": row.output_hash}},
                )
                return artifact.payload
