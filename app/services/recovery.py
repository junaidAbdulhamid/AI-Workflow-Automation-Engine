"""Pure recovery planning for one execution and a fixed pair of workflow versions."""

from __future__ import annotations

import hashlib
import json
import re
from graphlib import TopologicalSorter
from typing import Any


def digest(value: Any) -> str:
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(data.encode()).hexdigest()


def pointer(path: str) -> list[str]:
    if not path.startswith("/") or re.search(r"~(?![01])", path):
        raise ValueError("Configuration paths must be JSON pointers")
    return [part.replace("~1", "/").replace("~0", "~") for part in path[1:].split("/")]


def lookup(config: dict, path: str):
    value = config
    for key in pointer(path):
        if isinstance(value, list):
            if not key.isdecimal() or str(int(key)) != key:
                raise KeyError(key)
            value = value[int(key)]
        else:
            value = value[key]
    return value


def differences(old, new, path="") -> list[dict]:
    """Return ordered JSON pointer changes without disclosing field values."""
    if isinstance(old, dict) and isinstance(new, dict):
        changes = []
        for key in sorted(old.keys() | new.keys()):
            child = path + "/" + key.replace("~", "~0").replace("/", "~1")
            if key not in old or key not in new:
                changes.append(
                    {"path": child, "kind": "added" if key in new else "removed"}
                )
            else:
                changes.extend(differences(old[key], new[key], child))
        return changes
    if isinstance(old, list) and isinstance(new, list):
        return differences(dict(enumerated(old)), dict(enumerated(new)), path)
    return [] if digest(old) == digest(new) else [{"path": path, "kind": "changed"}]


def enumerated(values):
    return ((str(i), v) for i, v in enumerate(values))


def input_fingerprint(contract_hash, payload_hash, upstream_hashes):
    return digest(["agent-input-v1", contract_hash, payload_hash, upstream_hashes])


def dependencies(node):
    """Include transitive output references used directly in mappings or conditions."""
    found = set(node.get("depends_on", []))

    def visit(value):
        if isinstance(value, str) and value.startswith("$steps."):
            found.add(value.split(".")[1])
        elif isinstance(value, dict):
            for child in value.values():
                visit(child)
        elif isinstance(value, list):
            for child in value:
                visit(child)

    for value in (node.get("input") or {}).values():
        if isinstance(value, str):
            visit(value)
        elif isinstance(value, dict) and "$coalesce" in value:
            visit(value["$coalesce"])

    def condition(expr):
        if isinstance(expr, dict):
            for key, value in expr.items():
                if key == "ref":
                    visit(value)
                elif key != "value":
                    condition(value)
        elif isinstance(expr, list):
            for child in expr:
                condition(child)

    condition(node.get("when"))
    return sorted(found)


def downstream(nodes, key, *, transitive=True):
    reverse = {node["id"]: set() for node in nodes}
    for node in nodes:
        for parent in dependencies(node):
            reverse[parent].add(node["id"])
    found = set()
    pending = list(reverse[key])
    while pending:
        child = pending.pop()
        if child not in found:
            found.add(child)
            if transitive:
                pending.extend(reverse[child])
    return sorted(found)


def groups(nodes):
    by_id = {node["id"]: node for node in nodes}
    if len(by_id) != len(nodes):
        raise ValueError("Duplicate node ID")
    graph = {key: dependencies(value) for key, value in by_id.items()}
    if any(parent not in graph for parents in graph.values() for parent in parents):
        raise ValueError("Unknown upstream node")
    sorter = TopologicalSorter(graph)
    sorter.prepare()
    levels = []
    while sorter.is_active():
        ready = sorted(sorter.get_ready())
        levels.append(ready)
        sorter.done(*ready)
    return levels


def contract(node, config):
    declaration = node.get("integrity") or {}
    fields = {
        path: digest(lookup(config, path))
        for path in declaration.get("bindings", {}).values()
    }
    return digest([node, fields])


def plan(
    execution,
    source,
    target,
    original,
    candidate,
    selected,
    refreshed=None,
    profiles=None,
):
    """Refreshed entries are trusted target-generation results supplied by Module 2."""
    refreshed = refreshed or {}
    profiles = profiles or {}
    nodes = {node["id"]: node for node in candidate["nodes"]}
    levels = groups(candidate["nodes"])
    changes = differences(
        original.get("configuration", {}), candidate.get("configuration", {})
    )
    results = {}
    available = {}
    for level in levels:
        for key in level:
            node = nodes[key]
            row = selected.get(key)
            parents = dependencies(node)
            refs = {p: available[p] for p in parents if p in available}
            current = contract(node, candidate.get("configuration", {}))
            replacement = refreshed.get(key)
            refreshed_valid = (
                replacement
                and replacement["contract_hash"] == current
                and replacement["upstream_hashes"]
                == {p: r["output_hash"] for p, r in refs.items()}
                and len(refs) == len(parents)
                and replacement["version_id"] == target
                and replacement["execution_id"] == execution
                and replacement.get("runtime_profile") == profiles.get(key)
            )
            if refreshed_valid:
                row = replacement
            if not node.get("activity"):
                state, reason = "BLOCKED", "requires execution-control decision"
            elif any(results[parent]["decision"] == "BLOCKED" for parent in parents):
                state, reason = "BLOCKED", "requires blocked upstream decision"
            elif not profiles.get(key, {}).get("available"):
                state, reason = "BLOCKED", "target worker profile unavailable"
            elif profiles[key].get("side_effects") in {
                "write_external",
                "write_internal",
            }:
                state, reason = "BLOCKED", "side effect requires reconciliation"
            elif len(refs) != len(parents):
                state, reason = "WAIT_FOR_UPSTREAM", "await upstream output hashes"
            elif (
                (not node.get("integrity") and not refreshed_valid)
                or not row
                or row["execution_id"] != execution
                or row["version_id"] not in (source, target)
            ):
                state, reason = (
                    "RECOMPUTE",
                    "missing scoped lineage or dependency declaration",
                )
            elif (
                profiles[key].get("unversioned_external") and not refreshed_valid
            ) or profiles[key] != row.get("runtime_profile"):
                state, reason = (
                    "RECOMPUTE",
                    "runtime dependencies changed or external data lacks an immutable revision",
                )
            elif row["version_id"] != target and any(
                original.get(field) != candidate.get(field)
                for field in ("inputs", "capabilities")
            ):
                state, reason = (
                    "RECOMPUTE",
                    "workflow input or permission contract changed",
                )
            elif row["contract_hash"] != current:
                state, reason = (
                    "RECOMPUTE",
                    "configuration binding or node contract changed",
                )
            elif row["upstream_hashes"] != {
                p: r["output_hash"] for p, r in refs.items()
            }:
                state, reason = "RECOMPUTE", "upstream content changed"
            else:
                state, reason = "REUSE", "tracked inputs and upstream content match"
                available[key] = {
                    "output_hash": row["output_hash"],
                    "reference": row["reference"],
                }
            paths = (node.get("integrity") or {}).get("bindings", {}).values()
            affected = [
                change["path"]
                for change in changes
                if any(
                    change["path"] == path
                    or change["path"].startswith(path + "/")
                    or path.startswith(change["path"] + "/")
                    for path in paths
                )
            ]
            results[key] = {
                "decision": state,
                "reason": reason,
                "upstream": refs,
                "changed_dependencies": affected,
            }
            if key in available:
                results[key]["output"] = available[key]
    body = {
        "execution_id": execution,
        "source_version": source,
        "target_version": target,
        "changed_fields": changes,
        "parallel_groups": levels,
        "nodes": results,
    }
    return {"plan_id": digest(body), **body}
