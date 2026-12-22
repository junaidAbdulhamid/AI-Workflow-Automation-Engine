"""Durable orchestration of one recovery operation: plan, recompute, publish.

Lifecycle (persisted by ``recovery.record.v1``, observable via the ``status``
query): VALIDATING -> PLANNING -> INVALIDATING -> RECOMPUTING -> VERIFYING ->
COMPLETED, or FAILED / CANCELLED. The workflow is deterministic: the planner
and executor are pure, and every database read or write is an activity.

Selection is only replaced by the final, fenced publication, so a partially
recovered output set is never authoritative. A worker crash at any point
resumes from history: recomputed nodes are not rerun (their activities
completed), and the recompute activity itself is idempotent per (run, node).

Requests without ``operation_id`` (the original Module 1 test path) still run,
without lifecycle persistence.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from app.services.recovery_executor import RecoveryBlocked, recompute_generation

RECORD = "recovery.record.v1"
RECOMPUTE = "recovery.recompute_node.v1"
PUBLISH = "recovery.publish_generation.v1"
BOOKKEEPING = RetryPolicy(maximum_attempts=10, maximum_interval=timedelta(seconds=10))


def _error(err: BaseException) -> dict[str, str]:
    cause: BaseException = err
    while isinstance(cause, ActivityError) and cause.cause is not None:
        cause = cause.cause
    if isinstance(cause, ApplicationError):
        return {"type": cause.type or "ApplicationError", "message": cause.message}
    return {"type": type(cause).__name__, "message": str(cause)}


@workflow.defn
class RecoveryGenerationWorkflow:
    def __init__(self) -> None:
        self.phase = "REQUESTED"
        self._seq = 0
        self._decisions: dict[str, str] = {}

    @workflow.query
    def status(self) -> str:
        return self.phase

    @workflow.query
    def progress(self) -> dict[str, Any]:
        return {"state": self.phase, "decisions": dict(self._decisions)}

    async def _record(
        self,
        request: dict[str, Any],
        *,
        state: str | None = None,
        events: list[dict[str, Any]] | None = None,
        error: dict[str, str] | None = None,
    ) -> None:
        if state is not None:
            self.phase = state
        if not request.get("operation_id"):
            return
        events = events or []
        seq = self._seq
        self._seq += len(events)
        await workflow.execute_activity(
            RECORD,
            {
                "operation_id": request["operation_id"],
                "seq": seq,
                "events": events,
                "state": state,
                "error": error,
                "decisions": dict(self._decisions) if state else None,
            },
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=BOOKKEEPING,
        )

    @workflow.run
    async def run(self, request: dict[str, Any]) -> dict[str, Any]:
        generation = request["expected_generation"] + 1
        try:
            return await self._run(request, generation)
        except asyncio.CancelledError:
            # Cancellation is delivered once; bookkeeping can still run.
            await self._record(
                request,
                state="CANCELLED",
                events=[{"kind": "cancelled", "detail": {}}],
                error={"type": "Cancelled", "message": "Recovery was cancelled"},
            )
            raise
        except (RecoveryBlocked, ActivityError, ApplicationError) as err:
            error = _error(err)
            await self._record(
                request,
                state="FAILED",
                events=[{"kind": "failed", "detail": error}],
                error=error,
            )
            raise ApplicationError(
                f"Recovery failed: {error['message']}",
                error,
                type="RecoveryFailed",
                non_retryable=True,
            ) from None

    async def _run(self, request: dict[str, Any], generation: int) -> dict[str, Any]:
        await self._record(
            request,
            state="VALIDATING",
            events=[
                {
                    "kind": "requested",
                    "detail": {
                        "source_version": request["source_version"],
                        "target_version": request["target_version"],
                        "source_generation": request["expected_generation"],
                        "target_generation": generation,
                    },
                }
            ],
        )
        await self._record(request, state="PLANNING")
        planned = False

        async def emit(events: list[dict[str, Any]]) -> None:
            nonlocal planned
            if not events:
                return
            if not planned and events[0]["kind"] == "plan_generated":
                planned = True
                await self._record(request, state="INVALIDATING", events=events)
                return
            if self.phase == "INVALIDATING" and any(
                e["kind"] == "scheduled" for e in events
            ):
                await self._record(request, state="RECOMPUTING", events=events)
                return
            await self._record(request, events=events)

        async def execute(node: str, upstream: dict[str, Any]) -> dict[str, Any]:
            return await workflow.execute_activity(
                RECOMPUTE,
                {
                    "execution_id": request["execution_id"],
                    "operation_id": request.get("operation_id"),
                    "version_id": request["target_version"],
                    "generation": generation,
                    "node_id": node,
                    "upstream": upstream,
                },
                activity_id=f"generation-{generation}-{node}",
                start_to_close_timeout=timedelta(minutes=5),
                retry_policy=RetryPolicy(maximum_attempts=3),
                result_type=dict,
            )

        outputs, decisions = await recompute_generation(
            execution_id=request["execution_id"],
            source_version=request["source_version"],
            target_version=request["target_version"],
            source_definition=request["source_definition"],
            target_definition=request["target_definition"],
            previous=request["previous"],
            profiles=request["profiles"],
            parallelism=request["parallelism"],
            execute=execute,
            scope=request.get("scope"),
            emit=emit,
        )
        self._decisions = dict(decisions)
        await self._record(
            request,
            state="VERIFYING",
            events=[
                {
                    "kind": "verifying",
                    "detail": {
                        "reused": sorted(
                            k for k, v in decisions.items() if v == "REUSE"
                        ),
                        "recomputed": sorted(
                            k for k, v in decisions.items() if v == "RECOMPUTE"
                        ),
                        "deferred": sorted(
                            k for k, v in decisions.items() if v == "DEFERRED"
                        ),
                    },
                }
            ],
        )
        published = await workflow.execute_activity(
            PUBLISH,
            {
                "execution_id": request["execution_id"],
                "operation_id": request.get("operation_id"),
                "expected_generation": request["expected_generation"],
                "outputs": {
                    node: output["reference"] for node, output in outputs.items()
                },
                "decisions": dict(decisions),
            },
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(maximum_attempts=5),
            result_type=int,
        )
        self.phase = "COMPLETED"
        if request.get("operation_id"):
            await self._record(
                request,
                events=[
                    {"kind": "completed_recovery", "detail": {"generation": published}}
                ],
            )
        return {"generation": published, "decisions": decisions, "outputs": outputs}
