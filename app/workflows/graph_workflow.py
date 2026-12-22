"""GraphWorkflow: a deterministic DAG scheduler over a frozen GraphSnapshot.

Scheduling (completion-driven, no batch barriers)
-------------------------------------------------
Every node starts ``PENDING``. The scheduler loop:

1. **Settle** pending nodes whose dependencies are all terminal, in the
   snapshot's topological order: skip them (upstream skipped / failed, or
   their condition is false) or mark them ``READY``. A skip cascades within
   the same pass because dependents come later in the order.
2. **Launch** ``READY`` nodes in topological order while fewer than
   ``max_concurrency`` are ``RUNNING``. Each runs as its own asyncio task:
   an activity (with its frozen retry, timeout, cancellation and task queue
   options) or a child workflow.
3. **Wait** until at least one running node finishes, record its outcome,
   and go back to 1. A node therefore starts as soon as *its own*
   dependencies are done, not when a whole "level" is done.

Determinism: the loop reads only the snapshot, the execution input and
recorded activity/child results. Completions are processed in the order
Temporal delivers them (identical on replay), ties are broken by the
topological order, and conditions/mappings are pure functions. Counters
(``started_seq``/``finished_seq``) replace clock reads.

Failure and cancellation
------------------------
- ``fail_fast`` (default): the first failure stops the graph. Running nodes
  are cancelled (nodes that wait for cancellation are awaited to their
  final outcome), pending nodes are skipped (``aborted``), compensations run
  in reverse completion order, and the workflow fails with
  ``NodeFailedError`` carrying every node's state and the original error.
- ``finish_independent``: a failed node's dependents are skipped
  (``upstream_failed``); unrelated branches finish. Then the workflow
  compensates and fails the same way.
- Workflow cancellation: running nodes are cancelled and awaited, pending
  nodes skipped, compensations run, and the workflow ends ``CANCELED``.

Retries and timeouts are Temporal's (per activity, frozen in the snapshot);
the scheduler never retries a node itself.
"""

from __future__ import annotations

import asyncio
from dataclasses import asdict, replace
from datetime import timedelta
from functools import partial
from typing import Any

from temporalio import workflow
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    ChildWorkflowError,
    is_cancelled_exception,
)

with workflow.unsafe.imports_passed_through():
    from app.services.recovery import digest
    from app.workflows.approval import (
        PROJECT_APPROVAL,
        approval_error,
        content_hash,
        validate_content,
    )
    from app.workflows.conditions import evaluate
    from app.workflows.deadline import run_with_lifetime
    from app.workflows.dynamic_types import (
        CANCEL_WAIT,
        INVALID_DEFINITION_ERROR,
        DefinitionSnapshot,
        DynamicWorkflowInput,
    )
    from app.workflows.dynamic_workflow import (
        DynamicWorkflow,
        _CompletedDespiteCancel,
        _error_type,
        _execute_step,
        _had_no_effect,
        _root_cause_message,
        _Undo,
        run_compensations,
    )
    from app.workflows.graph_mapping import resolve_graph_mapping
    from app.workflows.graph_types import (
        CANCELLED,
        COMPLETED,
        CONTROL_SNAPSHOT_VERSION,
        FAIL_FAST,
        FAILED,
        JOIN_ANY,
        MAX_GRAPH_NODES,
        NODE_APPROVAL,
        NODE_CHILD,
        NODE_FAILED_ERROR,
        PARENT_CLOSE_REQUEST_CANCEL,
        PENDING,
        READY,
        RUNNING,
        SKIP_ABORTED,
        SKIP_CONDITION_FALSE,
        SKIP_UPSTREAM_FAILED,
        SKIP_UPSTREAM_SKIPPED,
        SKIPPED,
        TERMINAL_STATES,
        WAITING_APPROVAL,
        GraphSnapshot,
        GraphWorkflowInput,
        GraphWorkflowResult,
        NodeSnapshot,
        NodeState,
    )
    from app.workflows.mapping import INPUT_MAPPING_ERROR, MappingResolutionError
    from app.workflows.recovery_generation import RecoveryGenerationWorkflow
    from app.workflows.version_headers import consumed_hashes, pinned_version

# Configuration transitions (state-integrity Module 2). The handler only runs
# when an ``apply_configuration`` Update arrives, so histories without one
# replay unchanged; the marker guards future changes to the handler itself.
CONFIGURATION_TRANSITION_PATCH = "configuration-transition-v1"
LOAD_RECOVERY_OUTPUTS = "recovery.load_outputs.v1"
RECOVERY_CONFLICT = "RecoveryConflict"

_OK = "ok"
_FAILED = "failed"
_CANCELLED = "cancelled"
_SKIPPED = "skipped"


def _child_error(err: ChildWorkflowError) -> tuple[str, str]:
    cause = err.cause
    if isinstance(cause, ApplicationError):
        return cause.type or "ApplicationError", cause.message
    return type(cause).__name__ if cause else "ChildWorkflowError", str(cause or err)


@workflow.defn
class GraphWorkflow:
    def __init__(self) -> None:
        self._states: dict[str, NodeState] = {}
        self._done: list[tuple[str, str, Any]] = []
        self._compensation: dict[str, Any] | None = None
        self._seq = 0
        self._approvals: dict[str, dict[str, Any]] = {}
        self._approval_specs: dict[str, dict[str, Any]] = {}
        self._cancel_requested = False
        self._control_enabled = False
        self._closing = False
        # Configuration transitions.
        self._lineage = False
        self._generation = 0
        self._pin: tuple[str, int] | None = None
        self._paused = False
        self._wake = False
        self._transition: dict[str, Any] | None = None
        self._transition_task: asyncio.Future[Any] | None = None
        self._applied: dict[str, dict[str, Any]] = {}
        self._transitions: list[dict[str, Any]] = []
        self._live_nodes: dict[str, NodeSnapshot] = {}
        self._live_outputs: dict[str, dict[str, Any]] = {}
        self._live_running: dict[str, asyncio.Task[None]] = {}
        self._snapshot: GraphSnapshot | None = None

    # ------------------------------------------------------------- queries

    @workflow.query
    def graph(self) -> dict[str, Any]:
        """Live node states (Temporal is the source of truth for the API)."""
        return {
            "nodes": [asdict(s) for s in self._states.values()],
            "compensation": self._compensation,
            "generation": self._generation,
            "transitions": list(self._transitions),
            "transition_in_progress": (
                self._transition["operation_id"] if self._transition else None
            ),
        }

    @workflow.query
    def compensation(self) -> dict[str, Any] | None:
        return self._compensation

    @workflow.query
    def approvals(self) -> list[dict[str, Any]]:
        return list(self._approvals.values())

    @workflow.signal
    def request_execution_cancel(self) -> None:
        """Asynchronously notify the scheduler that the owner requested cancellation."""
        if self._control_enabled and not self._closing:
            self._cancel_requested = True

    def _check_decision(self, request: dict[str, Any]) -> dict[str, Any]:
        node_id = request.get("node_id")
        if not isinstance(node_id, str) or node_id not in self._approvals:
            raise approval_error("Unknown approval node", "ApprovalNotFound")
        record = self._approvals[node_id]
        request_id = request.get("request_id")
        reviewer = request.get("reviewer")
        if not isinstance(reviewer, str) or (
            reviewer != record["owner"] and reviewer not in record["reviewers"]
        ):
            raise approval_error("Reviewer is not assigned", "ApprovalForbidden")
        if not isinstance(request_id, str) or not 1 <= len(request_id) <= 128:
            raise approval_error("Invalid decision request identity")
        if request.get("content_version") != record["content_version"]:
            raise approval_error("Approval content version changed", "ApprovalConflict")
        decision = request.get("decision")
        edited = request.get("edited_output")
        if decision not in ("approved", "rejected"):
            raise approval_error("Unknown approval decision")
        if edited is not None:
            spec = self._approval_specs[node_id]
            if (
                decision != "approved"
                or not spec["allow_edit"]
                or not isinstance(edited, dict)
            ):
                raise approval_error("This decision does not allow edited output")
            editable = spec.get("editable_fields")
            original = record["content"]
            if editable is not None and any(
                edited.get(key) != original.get(key)
                for key in spec["fields"]
                if key not in editable
            ):
                raise approval_error("Edited output changes an immutable field")
            try:
                validate_content(edited, spec["fields"])
            except ValueError as err:
                raise approval_error(str(err)) from None
        if record["status"] != "pending":
            if (
                record.get("request_id") == request_id
                and record.get("reviewer") == reviewer
                and record["status"] == decision
                and record.get("edited_output") == edited
            ):
                return record
            raise approval_error("Approval already resolved", "ApprovalConflict")
        if (
            self._cancel_requested
            or self._closing
            or workflow.time() >= record["deadline"]
        ):
            raise approval_error("Approval is no longer open", "ApprovalConflict")
        return record

    @workflow.update
    def decide_approval(self, request: dict[str, Any]) -> dict[str, Any]:
        record = self._check_decision(request)
        if record["status"] == "pending":
            record.update(
                status=request["decision"],
                request_id=request["request_id"],
                reviewer=request["reviewer"],
                edited_output=request.get("edited_output"),
                approved_content_version=(
                    content_hash(request["edited_output"])
                    if request.get("edited_output") is not None
                    else record["content_version"]
                    if request["decision"] == "approved"
                    else None
                ),
                resolved_at=workflow.time(),
                revision=2,
            )
        return dict(record)

    @decide_approval.validator
    def validate_decision(self, request: dict[str, Any]) -> None:
        self._check_decision(request)

    # ---------------------------------------------- configuration transitions

    def _check_transition(
        self, request: dict[str, Any], *, inflight: bool = False
    ) -> None:
        """Reject stale, concurrent or unsupported transitions (no side effects).

        ``inflight``: re-check by the running handler itself after quiescing.
        """

        def conflict(message: str) -> ApplicationError:
            return ApplicationError(message, type=RECOVERY_CONFLICT, non_retryable=True)

        operation = request.get("operation_id")
        if not isinstance(operation, str) or not operation:
            raise conflict("A transition needs an operation_id")
        if operation in self._applied and not inflight:
            return  # duplicate request: answered from the recorded result
        if not (self._lineage and self._control_enabled and self._snapshot):
            raise conflict("This execution does not support configuration transitions")
        if self._closing or self._cancel_requested:
            raise conflict("Execution is closing")
        if self._transition is not None and not inflight:
            raise conflict(
                f"Transition {self._transition['operation_id']} is in progress"
            )
        if request.get("expected_generation") != self._generation:
            raise conflict(
                f"Execution generation is {self._generation}, not "
                f"{request.get('expected_generation')}; refresh the preview"
            )
        if any(state.status == FAILED for state in self._states.values()):
            raise conflict("Failed nodes must be resolved before a transition")
        target = request.get("target_snapshot") or {}
        target_ids = [n.get("id") for n in target.get("nodes", [])]
        if sorted(target_ids) != sorted(self._states):
            raise conflict("The target version must keep the same node IDs")
        snap = self._snapshot
        assert snap is not None
        if (
            target.get("max_concurrency") != snap.max_concurrency
            or target.get("failure_policy") != snap.failure_policy
            or target.get("output_node") != snap.output_node
        ):
            raise conflict("The target version changes graph-level execution settings")
        # An open approval shows content derived from its upstream outputs: it
        # cannot stay open if any of its ancestors may change.
        affected = set(request.get("affected") or [])
        for node_id, state in self._states.items():
            if state.status == WAITING_APPROVAL and self._ancestors(node_id) & affected:
                raise conflict(
                    f"Approval {node_id!r} is open and depends on changed nodes"
                )

    def _ancestors(self, node_id: str) -> set[str]:
        found: set[str] = set()
        pending = list(self._live_nodes[node_id].depends_on)
        while pending:
            key = pending.pop()
            if key not in found:
                found.add(key)
                pending.extend(self._live_nodes[key].depends_on)
        return found

    def _busy(self) -> bool:
        """Activity or child nodes still running (open approvals do not count)."""
        return any(
            self._live_nodes[key].kind != NODE_APPROVAL
            and self._states[key].status == RUNNING
            for key in self._live_running
        )

    @workflow.update
    async def apply_configuration(self, request: dict[str, Any]) -> dict[str, Any]:
        """Move this running execution to another configuration version.

        Quiesces the scheduler (in-flight activities finish under the current
        generation), recovers the completed nodes in a child
        ``RecoveryGenerationWorkflow`` (reuse what is still valid, recompute
        the rest, publish atomically), adopts the published outputs, and
        resumes: nodes that had not run yet now run on the target version.
        """
        workflow.patched(CONFIGURATION_TRANSITION_PATCH)
        operation = request["operation_id"]
        if operation in self._applied:
            return self._applied[operation]
        self._transition = request
        self._paused = True
        try:
            await workflow.wait_condition(lambda: not self._busy() or self._closing)
            self._check_transition(request, inflight=True)
            scope = sorted(
                key for key, state in self._states.items() if state.status == COMPLETED
            )
            self._transition_task = asyncio.ensure_future(
                workflow.execute_child_workflow(
                    RecoveryGenerationWorkflow.run,
                    {**request["recovery"], "scope": scope},
                    id=request["recovery_workflow_id"],
                    parent_close_policy=workflow.ParentClosePolicy.REQUEST_CANCEL,
                    cancellation_type=(
                        workflow.ChildWorkflowCancellationType.WAIT_CANCELLATION_COMPLETED
                    ),
                )
            )
            try:
                result = await self._transition_task
            except ChildWorkflowError as err:
                cause = err.cause
                message = (
                    cause.message if isinstance(cause, ApplicationError) else str(err)
                )
                self._transitions.append(
                    {"operation_id": operation, "state": "FAILED", "error": message}
                )
                raise ApplicationError(
                    message, type="RecoveryFailed", non_retryable=True
                ) from None
            decisions: dict[str, str] = result["decisions"]
            recomputed = {
                key: value["reference"]
                for key, value in result["outputs"].items()
                if decisions.get(key) == "RECOMPUTE"
            }
            payloads = (
                await workflow.execute_activity(
                    LOAD_RECOVERY_OUTPUTS,
                    {
                        "execution_id": request["recovery"]["execution_id"],
                        "references": recomputed,
                    },
                    start_to_close_timeout=timedelta(seconds=30),
                    result_type=dict,
                )
                if recomputed
                else {}
            )
            self._adopt(request, result["generation"], decisions, payloads)
            reply = {
                "operation_id": operation,
                "state": "COMPLETED",
                "generation": result["generation"],
                "decisions": decisions,
            }
            self._applied[operation] = reply
            self._transitions.append(dict(reply))
            return reply
        finally:
            self._transition = None
            self._transition_task = None
            self._paused = False
            self._wake = True

    @apply_configuration.validator
    def validate_configuration(self, request: dict[str, Any]) -> None:
        self._check_transition(request)

    def _adopt(
        self,
        request: dict[str, Any],
        generation: int,
        decisions: dict[str, str],
        payloads: dict[str, Any],
    ) -> None:
        target = GraphSnapshot.from_dict(request["target_snapshot"])
        self._snapshot = target
        for node in target.nodes:
            self._live_nodes[node.id] = node
            state = self._states[node.id]
            if decisions.get(node.id) == "RECOMPUTE":
                self._live_outputs[node.id] = payloads[node.id]
                state.generation = generation
            if state.status not in TERMINAL_STATES:
                state.activity = node.step.activity if node.step else state.activity
                state.task_queue = node.step.task_queue if node.step else None
        self._generation = generation
        self._pin = (request["recovery"]["target_version"], generation)

    async def _project_approval(self, record: dict[str, Any]) -> None:
        try:
            await workflow.execute_activity(
                PROJECT_APPROVAL,
                dict(record),
                start_to_close_timeout=timedelta(seconds=10),
                schedule_to_close_timeout=timedelta(seconds=30),
            )
        except ActivityError as error:
            if is_cancelled_exception(error):
                raise asyncio.CancelledError() from None
            workflow.logger.warning("Approval projection deferred: %s", error)

    async def _run_approval(
        self, input: GraphWorkflowInput, node: NodeSnapshot, content: dict[str, Any]
    ) -> tuple[str, Any]:
        spec = node.approval
        assert spec is not None
        try:
            validate_content(content, spec["fields"])
        except ValueError as err:
            return _FAILED, ("InvalidApprovalContent", str(err), True)
        now = workflow.time()
        record = {
            "execution_id": input.execution_id.split("/")[0],
            "workflow_id": workflow.info().workflow_id,
            "run_id": workflow.info().run_id,
            "node_id": node.id,
            "owner": input.owner,
            "reviewers": spec["reviewers"],
            "allow_edit": spec["allow_edit"],
            "editable_fields": spec.get("editable_fields"),
            "fields": spec["fields"],
            "content": content,
            "content_version": content_hash(content),
            "opened_at": now,
            "deadline": now + spec["deadline_seconds"],
            "status": "pending",
            "revision": 1,
        }
        self._approvals[node.id] = record
        self._approval_specs[node.id] = spec
        self._states[node.id].status = WAITING_APPROVAL
        opening = asyncio.create_task(self._project_approval(dict(record)))
        try:
            if record["status"] == "pending":
                await workflow.wait_condition(
                    lambda: record["status"] != "pending",
                    timeout=timedelta(
                        seconds=max(0, record["deadline"] - workflow.time())
                    ),
                )
        except TimeoutError:
            if record["status"] == "pending":
                record.update(status="expired", resolved_at=workflow.time(), revision=2)
        except asyncio.CancelledError:
            if record["status"] == "pending":
                record.update(
                    status="cancelled", resolved_at=workflow.time(), revision=2
                )
            await self._project_approval(record)
            raise
        finally:
            if not opening.done():
                opening.cancel()
            try:
                await opening
            except asyncio.CancelledError:
                pass
        await self._project_approval(record)
        if record["status"] == "approved":
            edited = record["edited_output"]
            return _OK, content if edited is None else edited
        reason = record["status"]
        policy = spec["on_expiration"] if reason == "expired" else spec["on_rejection"]
        if policy == "skip":
            return _SKIPPED, f"approval_{reason}"
        return _FAILED, (
            "ApprovalExpired" if reason == "expired" else "ApprovalRejected",
            f"Approval {reason}",
            True,
        )

    # ----------------------------------------------------------------- run

    @workflow.run
    async def run(self, input: GraphWorkflowInput) -> GraphWorkflowResult:
        return await run_with_lifetime(self._run(input), input.lifetime_seconds)

    async def _run(self, input: GraphWorkflowInput) -> GraphWorkflowResult:
        snap = input.definition
        self._control_enabled = (
            snap.snapshot_version >= CONTROL_SNAPSHOT_VERSION
            or input.budget_id is not None
            or input.owner is not None
        )
        if not 1 <= len(snap.nodes) <= MAX_GRAPH_NODES or snap.max_concurrency < 1:
            raise ApplicationError(
                f"Graph must have 1-{MAX_GRAPH_NODES} nodes and concurrency >= 1",
                type=INVALID_DEFINITION_ERROR,
                non_retryable=True,
            )
        order = [n.id for n in snap.nodes]
        nodes = {n.id: n for n in snap.nodes}
        self._lineage = input.capture_lineage
        self._snapshot = snap
        self._live_nodes = nodes
        for node in snap.nodes:
            self._states[node.id] = NodeState(
                node_id=node.id,
                kind=node.kind,
                depends_on=list(node.depends_on),
                activity=(
                    node.step.activity
                    if node.step is not None
                    else f"{node.child.workflow_name} v{node.child.workflow_version}"
                    if node.child is not None
                    else None
                ),
                task_queue=node.step.task_queue if node.step is not None else None,
            )
        workflow.logger.info(
            "GraphWorkflow %s: %s v%d, %d nodes, concurrency %d, %s",
            input.execution_id,
            snap.workflow_name,
            snap.workflow_version,
            len(order),
            snap.max_concurrency,
            snap.failure_policy,
        )

        saga = any(n.step is not None and n.step.compensation for n in snap.nodes)
        undo: list[_Undo] = []
        outputs: dict[str, dict[str, Any]] = {}
        running: dict[str, asyncio.Task[None]] = {}
        self._live_outputs = outputs
        self._live_running = running
        failures: list[str] = []
        first_error: dict[str, str] | None = None
        aborting = False
        cancelled = False

        def abort() -> None:
            nonlocal aborting
            if self._control_enabled and aborting:
                return
            aborting = True
            self._closing = True
            for node_id in order:
                state = self._states[node_id]
                if state.status in (PENDING, READY):
                    state.status, state.skip_reason = SKIPPED, SKIP_ABORTED
            for task in running.values():
                task.cancel()
            if self._transition_task is not None:
                self._transition_task.cancel()

        while True:
            if self._cancel_requested and not cancelled:
                cancelled = True
                abort()
            if not aborting and not self._paused:
                self._settle(snap, nodes, order, input.input, outputs)
                for node_id in order:
                    if (
                        not self._control_enabled
                        and len(running) >= snap.max_concurrency
                    ):
                        break
                    if (
                        self._control_enabled
                        and nodes[node_id].kind != NODE_APPROVAL
                        and sum(nodes[key].kind != NODE_APPROVAL for key in running)
                        >= snap.max_concurrency
                    ):
                        continue
                    if self._states[node_id].status != READY:
                        continue
                    node = nodes[node_id]
                    try:
                        consumed: set[str] = set()
                        node_input = resolve_graph_mapping(
                            node.input_mapping,
                            initial=input.input,
                            outputs=outputs,
                            consumed=consumed,
                        )
                    except MappingResolutionError as err:
                        # Nothing was started: a failure with no effect.
                        self._finish(node_id, FAILED)
                        self._states[node_id].error = {
                            "type": INPUT_MAPPING_ERROR,
                            "message": str(err),
                        }
                        failures.append(node_id)
                        first_error = first_error or self._states[node_id].error
                        if snap.failure_policy == FAIL_FAST:
                            abort()
                            break
                        continue
                    self._seq += 1
                    self._states[node_id].status = RUNNING
                    self._states[node_id].started_seq = self._seq
                    # asyncio tasks inherit the context at creation, isolating parallel branches.
                    token = consumed_hashes.set(
                        {key: digest(outputs[key]) for key in sorted(consumed)}
                        if input.capture_lineage
                        else None
                    )
                    pin = pinned_version.set(self._pin)
                    try:
                        task = asyncio.create_task(
                            self._run_node(input, node, node_input)
                        )
                    finally:
                        pinned_version.reset(pin)
                        consumed_hashes.reset(token)
                    running[node_id] = task
                    if self._control_enabled:
                        task.add_done_callback(
                            partial(self._report_unstarted_cancel, node_id)
                        )
                if not aborting:
                    # Failures above may have unblocked skips; settle again
                    # before deciding whether anything is left to do.
                    self._settle(snap, nodes, order, input.input, outputs)
            if not running and self._transition is None:
                stuck = [n for n in order if self._states[n].status in (PENDING, READY)]
                if aborting or not stuck:
                    break
                # Unreachable for a validated (acyclic) snapshot: settling
                # decides every node whose dependencies are terminal, and
                # READY nodes start while nothing runs. Fail loudly rather
                # than loop forever.
                raise ApplicationError(
                    f"Scheduler made no progress; unresolved nodes: {stuck}",
                    type=INVALID_DEFINITION_ERROR,
                    non_retryable=True,
                )

            try:
                await workflow.wait_condition(
                    lambda: (
                        bool(self._done)
                        or (self._cancel_requested and not self._closing)
                        or self._wake
                    )
                )
                self._wake = False
            except asyncio.CancelledError:
                cancelled = True
                workflow.logger.info(
                    "GraphWorkflow %s cancelled; stopping %d running node(s)",
                    input.execution_id,
                    len(running),
                )
                abort()
                continue

            while self._done:
                node_id, outcome, value = self._done.pop(0)
                running.pop(node_id, None)
                node = nodes[node_id]
                state = self._states[node_id]
                compensable = node.step is not None and node.step.compensation
                if outcome == _OK:
                    outputs[node_id] = value
                    self._finish(node_id, COMPLETED)
                    if compensable:
                        assert node.step is not None
                        undo.append(_Undo(node.step, "completed"))
                    continue
                if outcome == _CANCELLED:
                    self._finish(node_id, CANCELLED)
                    if compensable:
                        assert node.step is not None
                        undo.append(_Undo(node.step, "ambiguous"))
                    continue
                if outcome == _SKIPPED:
                    self._finish(node_id, SKIPPED)
                    state.skip_reason = value
                    continue
                # Failed.
                err_type, message, no_effect = value
                self._finish(node_id, FAILED)
                state.error = {"type": err_type, "message": message}
                if compensable and not no_effect:
                    assert node.step is not None
                    undo.append(_Undo(node.step, "ambiguous"))
                if aborting:
                    continue  # a node that failed while being cancelled
                failures.append(node_id)
                first_error = first_error or state.error
                if snap.failure_policy == FAIL_FAST:
                    abort()

        self._closing = True
        if self._transition is not None:
            # A transition interrupted by cancellation or failure: let its
            # handler observe the cancelled recovery before the run closes.
            await workflow.wait_condition(lambda: self._transition is None)
        if (cancelled or failures) and saga:
            if self._control_enabled:
                cleanup = asyncio.create_task(run_compensations(undo))
                try:
                    self._compensation = await asyncio.shield(cleanup)
                except asyncio.CancelledError:
                    cancelled = True
                    self._compensation = await cleanup
            else:
                self._compensation = await run_compensations(undo)
        if cancelled:
            raise asyncio.CancelledError()
        if failures:
            first = failures[0]
            assert first_error is not None
            label = self._states[first].activity
            details: dict[str, Any] = {
                "failed_nodes": failures,
                "nodes": [asdict(self._states[n]) for n in order],
                "completed_outputs": outputs,
                "original_error": first_error,
            }
            if saga:
                details["compensation"] = self._compensation
            raise ApplicationError(
                f"Node '{first}' ({label}) failed: {first_error['message']}",
                details,
                type=NODE_FAILED_ERROR,
                non_retryable=True,
            )

        if snap.output_node is not None:
            output = outputs.get(snap.output_node, {})
        else:
            depended = {d for n in snap.nodes for d in n.depends_on}
            output = {
                n: outputs[n] for n in order if n not in depended and n in outputs
            }
        return GraphWorkflowResult(
            execution_id=input.execution_id,
            nodes=[self._states[n] for n in order],
            outputs=outputs,
            output=output,
            generation=self._generation,
        )

    # ------------------------------------------------------------- helpers

    def _report_unstarted_cancel(self, node_id: str, task: asyncio.Task) -> None:
        if task.cancelled():
            self._done.append((node_id, _CANCELLED, None))

    def _finish(self, node_id: str, status: str) -> None:
        self._seq += 1
        state = self._states[node_id]
        state.status = status
        state.finished_seq = self._seq

    def _settle(
        self,
        snap: GraphSnapshot,
        nodes: dict[str, NodeSnapshot],
        order: list[str],
        initial: dict[str, Any],
        outputs: dict[str, dict[str, Any]],
    ) -> None:
        """Decide every pending node whose dependencies are all terminal."""
        for node_id in order:
            state = self._states[node_id]
            if state.status != PENDING:
                continue
            node = nodes[node_id]
            deps = [self._states[d].status for d in node.depends_on]
            if not all(s in TERMINAL_STATES for s in deps):
                continue
            if any(s in (FAILED, CANCELLED) for s in deps) or any(
                self._states[d].skip_reason == SKIP_UPSTREAM_FAILED
                for d in node.depends_on
            ):
                state.status, state.skip_reason = SKIPPED, SKIP_UPSTREAM_FAILED
                continue
            if any(
                nodes[dep].kind == NODE_APPROVAL and self._states[dep].status == SKIPPED
                for dep in node.depends_on
            ):
                state.status, state.skip_reason = SKIPPED, SKIP_UPSTREAM_SKIPPED
                continue
            skipped = [s == SKIPPED for s in deps]
            if (node.join == JOIN_ANY and skipped and all(skipped)) or (
                node.join != JOIN_ANY and any(skipped)
            ):
                state.status, state.skip_reason = SKIPPED, SKIP_UPSTREAM_SKIPPED
                continue
            if node.when is not None:
                state.condition_result = evaluate(
                    node.when, initial=initial, outputs=outputs
                )
                if not state.condition_result:
                    state.status, state.skip_reason = SKIPPED, SKIP_CONDITION_FALSE
                    continue
            state.status = READY

    async def _run_node(
        self, input: GraphWorkflowInput, node: NodeSnapshot, node_input: dict
    ) -> None:
        """Run one node; report its outcome on ``self._done`` (never raises)."""
        try:
            if node.kind == NODE_APPROVAL:
                outcome, result = await self._run_approval(input, node, node_input)
                self._done.append((node.id, outcome, result))
                return
            if node.kind == NODE_CHILD:
                result = await self._run_child(input, node, node_input)
            else:
                assert node.step is not None
                try:
                    step = (
                        replace(node.step, cancellation=CANCEL_WAIT)
                        if self._control_enabled
                        else node.step
                    )
                    result = await _execute_step(step, node_input, input.budget_id)
                except _CompletedDespiteCancel as done:
                    result = done.result
            self._done.append((node.id, _OK, result))
        except ActivityError as err:
            if is_cancelled_exception(err):
                self._done.append((node.id, _CANCELLED, None))
            else:
                self._done.append(
                    (
                        node.id,
                        _FAILED,
                        (
                            _error_type(err),
                            _root_cause_message(err),
                            node.step is None or _had_no_effect(err, node.step),
                        ),
                    )
                )
        except ChildWorkflowError as err:
            if is_cancelled_exception(err):
                self._done.append((node.id, _CANCELLED, None))
            else:
                err_type, message = _child_error(err)
                # The child compensates its own steps; for the parent the
                # child node itself has no compensation.
                self._done.append((node.id, _FAILED, (err_type, message, True)))
        except asyncio.CancelledError:
            self._done.append((node.id, _CANCELLED, None))

    async def _run_child(
        self, input: GraphWorkflowInput, node: NodeSnapshot, node_input: dict
    ) -> dict[str, Any]:
        child = node.child
        assert child is not None
        # Stable identity: the parent's workflow ID plus the node ID. A retry
        # of the parent's workflow task (or a replay) addresses the same child.
        child_id = f"{workflow.info().workflow_id}/{node.id}"
        self._states[node.id].child_workflow_id = child_id
        policy = (
            workflow.ParentClosePolicy.REQUEST_CANCEL
            if self._control_enabled
            or child.parent_close_policy == PARENT_CLOSE_REQUEST_CANCEL
            else workflow.ParentClosePolicy.TERMINATE
        )
        timeout = (
            None
            if self._control_enabled
            else timedelta(seconds=child.execution_timeout_seconds)
        )
        lifetime = child.execution_timeout_seconds if self._control_enabled else None
        wait = workflow.ChildWorkflowCancellationType.WAIT_CANCELLATION_COMPLETED
        execution_id = f"{input.execution_id}/{node.id}"
        if child.kind == "graph":
            graph_result = await workflow.execute_child_workflow(
                GraphWorkflow.run,
                GraphWorkflowInput(
                    execution_id=execution_id,
                    capture_lineage=input.capture_lineage,
                    definition=GraphSnapshot.from_dict(child.definition),
                    input=node_input,
                    owner=input.owner,
                    budget_id=input.budget_id,
                    lifetime_seconds=lifetime,
                ),
                id=child_id,
                parent_close_policy=policy,
                execution_timeout=timeout,
                cancellation_type=wait,
            )
            return dict(graph_result.output)
        steps_result = await workflow.execute_child_workflow(
            DynamicWorkflow.run,
            DynamicWorkflowInput(
                execution_id=execution_id,
                capture_lineage=input.capture_lineage,
                definition=DefinitionSnapshot.from_dict(child.definition),
                input=node_input,
                budget_id=input.budget_id,
                lifetime_seconds=lifetime,
                execution_control=self._control_enabled,
            ),
            id=child_id,
            parent_close_policy=policy,
            execution_timeout=timeout,
            cancellation_type=wait,
        )
        return dict(steps_result.output)
