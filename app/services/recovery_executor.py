"""Execute a recovery plan through caller-provided durable activity operations.

Pure orchestration logic: it runs inside ``RecoveryGenerationWorkflow`` (so it
must stay deterministic) and talks to the outside world only through the
``execute`` and ``emit`` callables, which the workflow backs with activities.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Collection
from typing import Any

from app.services.recovery import contract, dependencies, plan


class RecoveryBlocked(ValueError):
    """Recovery cannot produce a consistent output set."""


Emit = Callable[[list[dict[str, Any]]], Awaitable[None]]


async def _no_events(_: list[dict[str, Any]]) -> None:
    return None


async def recompute_generation(
    *,
    execution_id: str,
    source_version: str,
    target_version: str,
    source_definition: dict,
    target_definition: dict,
    previous: dict,
    profiles: dict,
    execute: Callable[[str, dict], Awaitable[dict]],
    parallelism: int = 4,
    scope: Collection[str] | None = None,
    emit: Emit = _no_events,
) -> tuple[dict, dict]:
    """Return selected references and decisions for a verified generation.

    ``scope`` limits recovery to the nodes that already produced an output
    (an active execution's completed nodes); nodes outside it are left to the
    execution, which runs them later under the target version. ``emit``
    receives the backend timeline, one batch per dependency level.

    The activity adapter receives the selected upstream references and returns
    durable lineage metadata. Publication is a separate, fenced operation.
    """
    if parallelism < 1:
        raise ValueError("Parallelism must be positive")
    in_scope = set(scope) if scope is not None else None

    def wanted(node: str) -> bool:
        return in_scope is None or node in in_scope

    def preview(refreshed):
        return plan(
            execution_id,
            source_version,
            target_version,
            source_definition,
            target_definition,
            previous,
            refreshed,
            profiles,
        )

    initial = preview({})
    await emit(
        [
            {
                "kind": "plan_generated",
                "detail": {
                    "plan_id": initial["plan_id"],
                    "changed_fields": initial["changed_fields"],
                    "decisions": {
                        node: item["decision"]
                        for node, item in initial["nodes"].items()
                        if wanted(node)
                    },
                },
            }
        ]
    )
    blocked = sorted(
        node
        for node, item in initial["nodes"].items()
        if item["decision"] == "BLOCKED" and wanted(node)
    )
    if blocked:
        reasons = {node: initial["nodes"][node]["reason"] for node in blocked}
        await emit([{"kind": "blocked", "detail": {"nodes": reasons}}])
        raise RecoveryBlocked(
            "Blocked recovery nodes: "
            + ", ".join(f"{node} ({reasons[node]})" for node in blocked)
        )
    await emit(
        [
            {
                "kind": "invalidated",
                "node_id": node,
                "detail": {"reason": item["reason"], "decision": item["decision"]},
            }
            for node, item in initial["nodes"].items()
            if wanted(node) and item["decision"] in ("RECOMPUTE", "WAIT_FOR_UPSTREAM")
        ]
    )

    fresh: dict[str, dict] = {}
    decisions: dict[str, str] = {}
    selected: dict[str, dict] = {}
    nodes = {node["id"]: node for node in target_definition["nodes"]}
    semaphore = asyncio.Semaphore(parallelism)

    async def execute_node(node, upstream):
        async with semaphore:
            record = await execute(node, upstream)
        if (
            record.get("execution_id") != execution_id
            or record.get("version_id") != target_version
            or record.get("runtime_profile") != profiles[node]
            or record.get("contract_hash")
            != contract(nodes[node], target_definition.get("configuration") or {})
            or record.get("upstream_hashes")
            != {key: output["output_hash"] for key, output in upstream.items()}
            or not record.get("reference")
            or not record.get("output_hash")
        ):
            raise RecoveryBlocked(f"Invalid recovery lineage for {node}")
        return record

    for group in initial["parallel_groups"]:
        current = preview(fresh)
        pending = {}
        events: list[dict[str, Any]] = []
        for node in group:
            if not wanted(node):
                decisions[node] = "DEFERRED"
                continue
            item = current["nodes"][node]
            parents = dependencies(nodes[node])
            missing = [p for p in parents if p not in selected]
            if missing:
                # A completed node whose upstream was skipped or is outside the
                # scope: its inputs cannot be re-derived consistently.
                await emit(events)
                raise RecoveryBlocked(
                    f"Recovery of {node} needs outputs that do not exist: "
                    + ", ".join(missing)
                )
            upstream = {parent: selected[parent] for parent in parents}
            first = initial["nodes"][node]["decision"]
            if item["decision"] == "REUSE":
                selected[node] = item["output"]
                decisions[node] = "REUSE"
                kind = "early_termination" if first != "REUSE" else "reused"
                events.append(
                    {
                        "kind": kind,
                        "node_id": node,
                        "detail": {
                            "reason": item["reason"],
                            "output_hash": item["output"]["output_hash"],
                            "planned": first,
                        },
                    }
                )
            elif item["decision"] == "RECOMPUTE":
                pending[node] = upstream
                events.append(
                    {
                        "kind": "scheduled",
                        "node_id": node,
                        "detail": {
                            "reason": item["reason"],
                            "upstream_hashes": {
                                k: v["output_hash"] for k, v in upstream.items()
                            },
                        },
                    }
                )
            else:
                await emit(events)
                raise RecoveryBlocked(f"Recovery stalled at {node}: {item['reason']}")
        await emit(events)
        records = await asyncio.gather(
            *(execute_node(node, upstream) for node, upstream in pending.items()),
            return_exceptions=True,
        )
        completions: list[dict[str, Any]] = []
        for node, record in zip(pending, records, strict=True):
            if isinstance(record, BaseException):
                raise record
            fresh[node] = record
            selected[node] = {
                "reference": record["reference"],
                "output_hash": record["output_hash"],
            }
            decisions[node] = "RECOMPUTE"
            before = (previous.get(node) or {}).get("output_hash")
            completions.append(
                {
                    "kind": "completed",
                    "node_id": node,
                    "detail": {
                        "output_hash": record["output_hash"],
                        "previous_output_hash": before,
                        "output_changed": before != record["output_hash"],
                        "reference": record["reference"],
                    },
                }
            )
        await emit(completions)

    return selected, decisions
