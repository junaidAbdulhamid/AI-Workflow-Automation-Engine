"""Executions: idempotent startup, reconciliation, status and results.

Write order and failure handling
--------------------------------
1. The execution row (request, input, definition snapshot) is committed with
   ``start_state = pending`` *before* Temporal is called, so a Temporal
   workflow never exists without its row.
2. Temporal is started with a stable workflow ID derived from the execution
   ID, ``id_conflict_policy=USE_EXISTING`` and ``id_reuse_policy=
   REJECT_DUPLICATE``. Repeating the start is therefore always safe: it can
   only ever attach to the same single workflow.
3. Outcome of the start call:
   - success                -> ``started``
   - definite rejection     -> ``failed`` (Temporal did not start it). The
     client may retry with the same Idempotency-Key.
   - ambiguous (timeout, connection lost mid-call) -> stays ``pending``.
4. Reconciliation (on any read of the execution, on a duplicate request, or
   via ``scripts/reconcile_executions.py``): a ``pending`` row is resolved by
   asking Temporal. If the workflow exists the row becomes ``started``;
   otherwise the start is retried (safe, see 2).

Status is never stored: it always comes from Temporal (``describe``).

Module 2.2: graph definitions are compiled (children included) into a
``GraphSnapshot`` and started as ``GraphWorkflow``; step definitions keep
starting ``DynamicWorkflow`` exactly as before. Node states come from
Temporal too: the ``graph`` query while running, the result or failure
details once closed.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import uuid
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from temporalio.client import Client, WorkflowFailureError
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import (
    ApplicationError,
    FailureError,
    WorkflowAlreadyStartedError,
)
from temporalio.service import RPCError, RPCStatusCode

from app.db.models import (
    START_FAILED,
    START_PENDING,
    START_STARTED,
    ExecutionBudget,
    ExecutionRecord,
)
from app.registry.activities import get_activity
from app.registry.definitions import (
    DefinitionValidationError,
    InputValidationError,
    WorkflowDefinition,
    build_snapshot,
    describe_input_schema,
    validate_execution_input,
    validate_payload,
)
from app.registry.graph import GraphDefinition, graph_input_model, parse_definition
from app.registry.routing import TaskRoutes
from app.services import workflow_service
from app.services.errors import (
    ConflictError,
    DefinitionInvalidError,
    IdempotencyConflictError,
    InputInvalidError,
    NotFoundError,
    TemporalStartFailedError,
    TemporalUnavailableError,
)
from app.workflows.control_types import EXECUTION_WORKFLOW_PREFIX
from app.workflows.dynamic_types import (
    DefinitionSnapshot,
    DynamicWorkflowInput,
    DynamicWorkflowResult,
)
from app.workflows.dynamic_workflow import DynamicWorkflow
from app.workflows.graph_types import (
    CONTROL_SNAPSHOT_VERSION,
    GraphSnapshot,
    GraphWorkflowInput,
    GraphWorkflowResult,
    is_graph_snapshot,
)
from app.workflows.graph_workflow import GraphWorkflow

logger = logging.getLogger(__name__)

# Fixed namespace: execution IDs derived from (workflow ID, Idempotency-Key)
# must stay stable across processes and deployments.
EXECUTION_ID_NAMESPACE = uuid.UUID("7d0c1d5e-4f5a-4c7e-9a43-6a1f2b9d8e01")

# Statuses synthesised from start_state when Temporal has no workflow (yet).
STATUS_PENDING_START = "PENDING_START"
STATUS_START_FAILED = "START_FAILED"
STATUS_NOT_FOUND = "NOT_FOUND"  # started, but gone from Temporal (retention)
STATUS_UNKNOWN = "UNKNOWN"  # Temporal unreachable (list views only)

NON_TERMINAL_STATUSES = frozenset({"RUNNING", STATUS_PENDING_START})

# gRPC codes meaning the server processed and rejected the start request.
# Anything else (timeouts, UNAVAILABLE, UNKNOWN, ...) may or may not have
# reached Temporal, so it is treated as ambiguous.
_DEFINITE_START_FAILURES = frozenset(
    {
        RPCStatusCode.INVALID_ARGUMENT,
        RPCStatusCode.NOT_FOUND,
        RPCStatusCode.PERMISSION_DENIED,
        RPCStatusCode.UNAUTHENTICATED,
        RPCStatusCode.FAILED_PRECONDITION,
        RPCStatusCode.RESOURCE_EXHAUSTED,
        RPCStatusCode.OUT_OF_RANGE,
        RPCStatusCode.UNIMPLEMENTED,
    }
)


def _is_connect_failure(err: BaseException) -> bool:
    # A lazy client that cannot connect raises this before sending anything.
    return isinstance(err, RuntimeError) and "Failed client connect" in str(err)


def _is_temporal_connectivity_error(err: BaseException) -> bool:
    return isinstance(err, (RPCError, TimeoutError)) or _is_connect_failure(err)


def temporal_workflow_id(execution_id: uuid.UUID) -> str:
    return f"{EXECUTION_WORKFLOW_PREFIX}{execution_id}"


def derive_execution_id(
    workflow_id: uuid.UUID, idempotency_key: str | None
) -> uuid.UUID:
    if idempotency_key is None:
        return uuid.uuid4()
    return uuid.uuid5(EXECUTION_ID_NAMESPACE, f"{workflow_id}:{idempotency_key}")


def request_fingerprint(
    workflow_id: uuid.UUID, normalised_input: dict[str, Any], budget: dict | None = None
) -> str:
    request = {"workflow_id": str(workflow_id), "input": normalised_input}
    if budget:
        request["budget"] = budget
    canonical = json.dumps(
        request,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


def describe_failure(cause: BaseException) -> dict[str, Any]:
    """Turn a workflow failure into a JSON-safe error object."""
    if isinstance(cause, ApplicationError):
        details = cause.details[0] if cause.details else None
        return {
            "type": cause.type or "ApplicationError",
            "message": cause.message,
            "details": details,
        }
    message = cause.message if isinstance(cause, FailureError) else str(cause)
    return {"type": type(cause).__name__, "message": message, "details": None}


@dataclass
class ExecutionView:
    record: ExecutionRecord
    status: str
    temporal_started_at: datetime | None = None
    temporal_closed_at: datetime | None = None


@dataclass
class ExecutionOutcome:
    view: ExecutionView
    result: DynamicWorkflowResult | GraphWorkflowResult | None = None
    error: dict[str, Any] | None = None

    @property
    def finished(self) -> bool:
        return self.view.status not in NON_TERMINAL_STATUSES


class ExecutionService:
    def __init__(
        self,
        session: AsyncSession,
        client: Client,
        *,
        task_queue: str,
        rpc_timeout_seconds: float,
        routes: TaskRoutes | None = None,
        allowed_capabilities: frozenset[str] | None = None,
    ):
        self._session = session
        self._client = client
        self._task_queue = task_queue
        self._routes = routes
        self._allowed_capabilities = allowed_capabilities
        self._rpc_timeout_seconds = rpc_timeout_seconds
        self._rpc_timeout = timedelta(seconds=rpc_timeout_seconds)

    # ------------------------------------------------------------------ start

    async def start_execution(
        self,
        workflow_id: uuid.UUID,
        raw_input: Any,
        idempotency_key: str | None,
        *,
        owner: str | None = None,
        budget: dict | None = None,
        budget_rates: dict | None = None,
    ) -> tuple[ExecutionView, bool]:
        """Record and start an execution. Returns (view, replayed)."""
        workflow = await workflow_service.get_workflow(self._session, workflow_id)
        if owner is not None and workflow.owner != owner and not workflow.shared:
            raise NotFoundError("Workflow not found")
        parsed = parse_definition(workflow.definition)
        snapshot: DefinitionSnapshot | GraphSnapshot
        if isinstance(parsed, GraphDefinition):
            snapshot, normalised_input = await self._prepare_graph(
                workflow, parsed, raw_input
            )
        else:
            snapshot, normalised_input = self._prepare_steps(
                workflow, parsed, raw_input
            )

        if (
            isinstance(snapshot, GraphSnapshot)
            and snapshot.snapshot_version >= CONTROL_SNAPSHOT_VERSION
            and owner is None
        ):
            raise NotFoundError("Workflow requires an authenticated execution owner")
        if budget and owner is None:
            raise InputInvalidError(
                "Execution budgets require an authenticated identity"
            )
        fingerprint = request_fingerprint(workflow.id, normalised_input, budget)
        scoped_key = (
            hashlib.sha256(json.dumps([owner, idempotency_key]).encode()).hexdigest()
            if owner is not None and idempotency_key is not None
            else idempotency_key
        )
        execution_id = derive_execution_id(workflow.id, scoped_key)

        record = await self._session.get(ExecutionRecord, execution_id)
        replayed = record is not None
        if record is None:
            record, created = await self._insert(
                execution_id=execution_id,
                workflow_id=workflow.id,
                workflow_version=workflow.version,
                snapshot=snapshot,
                normalised_input=normalised_input,
                idempotency_key=scoped_key,
                fingerprint=fingerprint,
                owner=owner,
                budget={**(budget_rates or {}), **budget} if budget else None,
            )
            replayed = not created

        if record.owner != owner:
            raise NotFoundError("Execution not found")
        if record.request_hash != fingerprint:
            raise IdempotencyConflictError(
                "Idempotency-Key was already used with a different request",
                {"execution_id": str(record.id)},
            )

        if record.start_state == START_FAILED:
            # Explicit retry of a start that Temporal rejected earlier.
            record.start_state, record.start_error = START_PENDING, None
            await self._session.commit()

        if record.start_state == START_PENDING:
            await self._ensure_started(record)

        if record.start_state == START_FAILED:
            raise TemporalStartFailedError(
                "Temporal did not start the execution; retry with the same "
                "Idempotency-Key",
                {"execution_id": str(record.id), "reason": record.start_error},
            )
        return await self._view(record, may_start=False), replayed

    def _prepare_steps(
        self, workflow, definition: WorkflowDefinition, raw_input: Any
    ) -> tuple[DefinitionSnapshot, dict[str, Any]]:
        try:
            snapshot = build_snapshot(
                workflow_id=str(workflow.id),
                name=workflow.name,
                version=workflow.version,
                definition=definition,
                routes=self._routes,
            )
        except DefinitionValidationError as err:
            # E.g. an activity was removed from the registry after creation.
            raise DefinitionInvalidError(
                "Stored workflow definition is no longer valid",
                [
                    {"loc": i.loc, "code": i.code, "message": i.message}
                    for i in err.issues
                ],
            ) from None
        first = get_activity(
            snapshot.steps[0].activity, snapshot.steps[0].activity_version
        )
        assert first is not None  # build_snapshot resolved it
        try:
            normalised = validate_execution_input(definition, first, raw_input)
        except InputValidationError as err:
            raise InputInvalidError(
                err.message
                or f"Input does not match {describe_input_schema(definition, first)}",
                err.errors,
            ) from None
        return snapshot, normalised

    async def _prepare_graph(
        self, workflow, definition: GraphDefinition, raw_input: Any
    ) -> tuple[GraphSnapshot, dict[str, Any]]:
        """Compile the graph (children re-read and re-checked) and its input."""
        try:
            snapshot = await workflow_service.compile_graph_definition(
                self._session,
                definition,
                workflow_id=str(workflow.id),
                name=workflow.name,
                version=workflow.version,
                owner=workflow.owner,
                routes=self._routes,
                allowed_capabilities=self._allowed_capabilities,
            )
        except DefinitionInvalidError as err:
            raise DefinitionInvalidError(
                "Stored workflow definition is no longer valid", err.details
            ) from None
        try:
            normalised = validate_payload(graph_input_model(definition), raw_input)
        except InputValidationError as err:
            raise InputInvalidError(
                err.message
                or (
                    "Input does not match the workflow's declared inputs"
                    if definition.inputs
                    else "Input does not match an empty object (this workflow "
                    "declares no inputs)"
                ),
                err.errors,
            ) from None
        return snapshot, normalised

    async def _insert(
        self,
        *,
        execution_id: uuid.UUID,
        workflow_id: uuid.UUID,
        workflow_version: int,
        snapshot: DefinitionSnapshot | GraphSnapshot,
        normalised_input: dict[str, Any],
        idempotency_key: str | None,
        fingerprint: str,
        owner: str | None,
        budget: dict | None,
    ) -> tuple[ExecutionRecord, bool]:
        """Insert the row; returns (record, created)."""
        record = ExecutionRecord(
            id=execution_id,
            workflow_id=workflow_id,
            workflow_version=workflow_version,
            owner=owner,
            definition_snapshot=asdict(snapshot),
            temporal_workflow_id=temporal_workflow_id(execution_id),
            input=normalised_input,
            idempotency_key=idempotency_key,
            request_hash=fingerprint,
            start_state=START_PENDING,
        )
        self._session.add(record)
        try:
            if budget is not None:
                await self._session.flush()
                self._session.add(
                    ExecutionBudget(execution_id=execution_id, limits=budget)
                )
            await self._session.commit()
            return record, True
        except IntegrityError:
            # A concurrent request with the same Idempotency-Key won the race.
            await self._session.rollback()
            existing = await self._session.get(ExecutionRecord, execution_id)
            if existing is None:
                raise
            return existing, False

    async def _ensure_started(self, record: ExecutionRecord) -> None:
        """Start (or attach to) the Temporal workflow; update start_state."""
        budget = (
            await self._session.get(ExecutionBudget, record.id)
            if record.owner
            else None
        )
        budget_id = str(record.id) if budget is not None else None
        lifetime = budget.limits.get("lifetime_seconds") if budget is not None else None
        if is_graph_snapshot(record.definition_snapshot):
            run: Any = GraphWorkflow.run
            arg: Any = GraphWorkflowInput(
                execution_id=str(record.id),
                capture_lineage=True,
                definition=GraphSnapshot.from_dict(record.definition_snapshot),
                input=record.input,
                owner=record.owner,
                budget_id=budget_id,
                lifetime_seconds=lifetime,
            )
        else:
            run = DynamicWorkflow.run
            arg = DynamicWorkflowInput(
                execution_id=str(record.id),
                capture_lineage=True,
                definition=DefinitionSnapshot.from_dict(record.definition_snapshot),
                input=record.input,
                budget_id=budget_id,
                lifetime_seconds=lifetime,
                execution_control=record.owner is not None,
            )
        try:
            handle = await self._client.start_workflow(
                run,
                arg,
                id=record.temporal_workflow_id,
                task_queue=self._task_queue,
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
                rpc_timeout=self._rpc_timeout,
            )
        except WorkflowAlreadyStartedError:
            # A closed workflow with this ID exists: an earlier attempt
            # (whose response was lost) did start it.
            await self._set_start_state(record, START_STARTED)
            return
        except Exception as err:
            if _is_connect_failure(err) or (
                isinstance(err, RPCError) and err.status in _DEFINITE_START_FAILURES
            ):
                logger.warning("Execution %s: start rejected: %s", record.id, err)
                await self._set_start_state(record, START_FAILED, error=str(err))
                return
            if _is_temporal_connectivity_error(err):
                logger.warning(
                    "Execution %s: start outcome unknown, left pending: %s",
                    record.id,
                    err,
                )
                return
            raise
        await self._set_start_state(
            record, START_STARTED, run_id=handle.first_execution_run_id
        )

    async def _set_start_state(
        self,
        record: ExecutionRecord,
        state: str,
        *,
        run_id: str | None = None,
        error: str | None = None,
    ) -> None:
        record.start_state = state
        record.start_error = error
        if run_id:
            record.temporal_run_id = run_id
        await self._session.commit()

    # ----------------------------------------------------------------- status

    async def _describe(self, record: ExecutionRecord):
        handle = self._client.get_workflow_handle(record.temporal_workflow_id)
        return await handle.describe(rpc_timeout=self._rpc_timeout)

    async def _view(
        self,
        record: ExecutionRecord,
        *,
        may_start: bool = True,
        may_write: bool = True,
    ) -> ExecutionView:
        """Current status from Temporal, reconciling a pending start if allowed.

        ``may_write`` lets a pending row be marked started once Temporal shows
        the workflow; ``may_start`` additionally retries the start when the
        workflow is absent. Raises TemporalUnavailableError if Temporal cannot
        be reached (except for pending rows, reported as PENDING_START).
        """
        if record.start_state == START_FAILED:
            return ExecutionView(record, STATUS_START_FAILED)
        try:
            try:
                description = await self._describe(record)
            except RPCError as err:
                if err.status != RPCStatusCode.NOT_FOUND:
                    raise
                if record.start_state == START_STARTED:
                    return ExecutionView(record, STATUS_NOT_FOUND)
                if not may_start:
                    return ExecutionView(record, STATUS_PENDING_START)
                # Pending and absent from Temporal: complete the start now.
                await self._ensure_started(record)
                if record.start_state == START_FAILED:
                    return ExecutionView(record, STATUS_START_FAILED)
                if record.start_state == START_PENDING:
                    return ExecutionView(record, STATUS_PENDING_START)
                description = await self._describe(record)
        except Exception as err:
            if _is_temporal_connectivity_error(err):
                if record.start_state == START_PENDING:
                    return ExecutionView(record, STATUS_PENDING_START)
                raise TemporalUnavailableError(
                    "Temporal is unavailable; execution status unknown",
                    {"execution_id": str(record.id)},
                ) from err
            raise

        if record.start_state == START_PENDING and may_write:
            # The ambiguous start did reach Temporal.
            await self._set_start_state(
                record, START_STARTED, run_id=description.run_id
            )
        status = description.status.name if description.status else STATUS_UNKNOWN
        return ExecutionView(
            record,
            status,
            temporal_started_at=description.start_time,
            temporal_closed_at=description.close_time,
        )

    async def get_execution(
        self, execution_id: uuid.UUID, *, owner: str | None = None
    ) -> ExecutionView:
        return await self._view(await self._get_record(execution_id, owner=owner))

    async def list_executions(
        self,
        *,
        workflow_id: uuid.UUID | None,
        limit: int,
        offset: int,
        owner: str | None = None,
    ) -> tuple[list[ExecutionView], int]:
        scope = ExecutionRecord.owner == owner
        query = select(ExecutionRecord).where(scope)
        count = select(func.count()).select_from(ExecutionRecord).where(scope)
        if workflow_id is not None:
            query = query.where(ExecutionRecord.workflow_id == workflow_id)
            count = count.where(ExecutionRecord.workflow_id == workflow_id)
        records: Sequence[ExecutionRecord] = (
            await self._session.scalars(
                query.order_by(ExecutionRecord.created_at.desc(), ExecutionRecord.id)
                .limit(limit)
                .offset(offset)
            )
        ).all()
        total = (await self._session.scalar(count)) or 0

        # Status lookups run concurrently and share one DB session, so the
        # list view is read-only: it never reconciles (that writes the row).
        async def view(record: ExecutionRecord) -> ExecutionView:
            try:
                return await self._view(record, may_start=False, may_write=False)
            except TemporalUnavailableError:
                return ExecutionView(record, STATUS_UNKNOWN)

        views = await asyncio.gather(*(view(r) for r in records))
        return list(views), total

    # ----------------------------------------------------------------- result

    async def get_result(
        self, execution_id: uuid.UUID, *, owner: str | None = None
    ) -> ExecutionOutcome:
        """Result of a finished execution; never waits for a running one."""
        view = await self._view(await self._get_record(execution_id, owner=owner))
        record = view.record
        if view.status in NON_TERMINAL_STATUSES:
            return ExecutionOutcome(view)
        if view.status == STATUS_START_FAILED:
            return ExecutionOutcome(
                view,
                error={
                    "type": "StartFailed",
                    "message": record.start_error,
                    "details": None,
                },
            )
        if view.status == STATUS_NOT_FOUND:
            return ExecutionOutcome(
                view,
                error={
                    "type": "NotFound",
                    "message": "Execution is no longer retained by Temporal",
                    "details": None,
                },
            )

        handle = self._client.get_workflow_handle(
            record.temporal_workflow_id,
            result_type=(
                GraphWorkflowResult
                if is_graph_snapshot(record.definition_snapshot)
                else DynamicWorkflowResult
            ),
        )
        try:
            # The workflow is closed, so this returns promptly; the timeout
            # guards against a misbehaving server, not a running workflow.
            result = await asyncio.wait_for(
                handle.result(rpc_timeout=self._rpc_timeout),
                timeout=self._rpc_timeout_seconds,
            )
        except WorkflowFailureError as err:
            return ExecutionOutcome(view, error=describe_failure(err.cause))
        except Exception as err:
            if _is_temporal_connectivity_error(err):
                raise TemporalUnavailableError(
                    "Temporal is unavailable; result unknown",
                    {"execution_id": str(record.id)},
                ) from err
            raise
        return ExecutionOutcome(view, result=result)

    # ------------------------------------------------------------------ nodes

    async def get_nodes(
        self, execution_id: uuid.UUID, *, owner: str | None = None
    ) -> dict[str, Any]:
        """Node-level state of a graph execution, as Temporal reports it.

        Running: the workflow's ``graph`` query (needs a worker). Closed: the
        result or the failure details, which carry every node's state, with
        the query as a fallback (a cancelled run has no failure details).
        """
        record = await self._get_record(execution_id, owner=owner)
        if not is_graph_snapshot(record.definition_snapshot):
            raise ConflictError(
                "Execution runs a sequential (steps) definition; node states "
                "exist only for graph definitions. Use /result for steps.",
                {"execution_id": str(record.id)},
            )
        outcome = await self.get_result(execution_id, owner=owner)
        nodes: list[dict[str, Any]] | None = None
        compensation: Any = None
        source = "query"
        if isinstance(outcome.result, GraphWorkflowResult):
            nodes = [asdict(n) for n in outcome.result.nodes]
            source = "result"
        elif outcome.error and isinstance(outcome.error.get("details"), dict):
            details = outcome.error["details"]
            if "nodes" in details:
                nodes = details["nodes"]
                compensation = details.get("compensation")
                source = "failure"
        if nodes is None and outcome.view.status not in (
            STATUS_PENDING_START,
            STATUS_START_FAILED,
            STATUS_NOT_FOUND,
        ):
            handle = self._client.get_workflow_handle(record.temporal_workflow_id)
            try:
                state = await asyncio.wait_for(
                    handle.query(GraphWorkflow.graph, rpc_timeout=self._rpc_timeout),
                    timeout=self._rpc_timeout_seconds,
                )
                nodes, compensation = state["nodes"], state["compensation"]
            except Exception as err:  # noqa: BLE001
                logger.info("Node query for %s failed: %s", record.id, err)
                source = "unavailable"
        if nodes is None:
            source = "unavailable" if source == "query" else source
        snapshot_nodes = {
            n["id"]: n for n in record.definition_snapshot.get("nodes", [])
        }
        return {
            "view": outcome.view,
            "source": source,
            "nodes": nodes,
            "compensation": compensation,
            "dependencies": {k: v["depends_on"] for k, v in snapshot_nodes.items()},
        }

    # ---------------------------------------------------------- reconciliation

    async def reconcile_pending(self, *, limit: int = 100) -> dict[str, int]:
        """Resolve executions whose start outcome is still unknown."""
        records = (
            await self._session.scalars(
                select(ExecutionRecord)
                .where(ExecutionRecord.start_state == START_PENDING)
                .order_by(ExecutionRecord.created_at)
                .limit(limit)
            )
        ).all()
        counts = {"checked": len(records), "started": 0, "failed": 0, "pending": 0}
        for record in records:
            try:
                await self._view(record)
            except TemporalUnavailableError:
                pass
            counts[record.start_state] += 1
        return counts

    async def _get_record(
        self, execution_id: uuid.UUID, *, owner: str | None = None
    ) -> ExecutionRecord:
        record = await self._session.get(ExecutionRecord, execution_id)
        if record is None or record.owner != owner:
            raise NotFoundError(f"Execution {execution_id} not found")
        return record
