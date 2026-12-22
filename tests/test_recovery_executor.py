import json
from copy import deepcopy

import pytest

from app.services.recovery import contract, digest
from app.services.recovery_executor import recompute_generation
from tests.test_state_integrity import EXAMPLE


@pytest.mark.parametrize("same_output", [True, False])
async def test_executor_reevaluates_using_completed_output_hashes(same_output):
    old = json.loads(EXAMPLE.read_text())["definition"]
    new = deepcopy(old)
    new["configuration"]["search"]["year"] = "2026"
    nodes = {node["id"]: node for node in old["nodes"]}
    profile = {"available": True}
    previous = {
        key: {
            "execution_id": "execution",
            "version_id": "old",
            "contract_hash": contract(node, old["configuration"]),
            "runtime_profile": profile,
            "upstream_hashes": {
                parent: digest(parent) for parent in node.get("depends_on", [])
            },
            "reference": key,
            "output_hash": digest(key),
        }
        for key, node in nodes.items()
    }
    calls = []

    async def run(key, upstream):
        calls.append(key)
        return {
            **previous[key],
            "version_id": "new",
            "contract_hash": contract(nodes[key], new["configuration"]),
            "upstream_hashes": {
                parent: record["output_hash"] for parent, record in upstream.items()
            },
            "reference": f"new-{key}",
            "output_hash": digest(key if same_output else f"new-{key}"),
        }

    outputs, decisions = await recompute_generation(
        execution_id="execution",
        source_version="old",
        target_version="new",
        source_definition=old,
        target_definition=new,
        previous=previous,
        profiles=dict.fromkeys(nodes, profile),
        execute=run,
    )
    assert calls == (["retrieval"] if same_output else ["retrieval", "report"])
    assert decisions["compliance"] == "REUSE"
    assert outputs["retrieval"]["reference"] == "new-retrieval"


def _fixture(same_output=True):
    old = json.loads(EXAMPLE.read_text())["definition"]
    new = deepcopy(old)
    new["configuration"]["search"]["year"] = "2026"
    nodes = {node["id"]: node for node in old["nodes"]}
    profile = {"available": True}
    previous = {
        key: {
            "execution_id": "execution",
            "version_id": "old",
            "contract_hash": contract(node, old["configuration"]),
            "runtime_profile": profile,
            "upstream_hashes": {
                parent: digest(parent) for parent in node.get("depends_on", [])
            },
            "reference": key,
            "output_hash": digest(key),
        }
        for key, node in nodes.items()
    }

    async def run(key, upstream):
        return {
            **previous[key],
            "version_id": "new",
            "contract_hash": contract(nodes[key], new["configuration"]),
            "upstream_hashes": {p: r["output_hash"] for p, r in upstream.items()},
            "reference": f"new-{key}",
            "output_hash": digest(key if same_output else f"new-{key}"),
        }

    return old, new, nodes, profile, previous, run


async def test_executor_emits_timeline_with_early_termination():
    old, new, nodes, profile, previous, run = _fixture(same_output=True)
    events = []

    async def emit(batch):
        events.extend(batch)

    _, decisions = await recompute_generation(
        execution_id="execution",
        source_version="old",
        target_version="new",
        source_definition=old,
        target_definition=new,
        previous=previous,
        profiles=dict.fromkeys(nodes, profile),
        execute=run,
        emit=emit,
    )
    kinds = [(e["kind"], e.get("node_id")) for e in events]
    assert kinds[0] == ("plan_generated", None)
    assert ("invalidated", "retrieval") in kinds
    assert ("invalidated", "report") in kinds  # planned as WAIT_FOR_UPSTREAM
    assert ("reused", "compliance") in kinds
    assert ("scheduled", "retrieval") in kinds
    completed = next(e for e in events if e["kind"] == "completed")
    assert completed["detail"]["output_changed"] is False
    # Same retrieval hash: report is not rerun (early termination).
    assert ("early_termination", "report") in kinds
    assert decisions == {
        "retrieval": "RECOMPUTE",
        "compliance": "REUSE",
        "report": "REUSE",
    }


async def test_executor_defers_nodes_outside_scope_and_ignores_their_blocks():
    old, new, nodes, profile, previous, run = _fixture(same_output=False)
    profiles = dict.fromkeys(nodes, profile)
    profiles["report"] = {"available": False}  # BLOCKED, but not yet run
    outputs, decisions = await recompute_generation(
        execution_id="execution",
        source_version="old",
        target_version="new",
        source_definition=old,
        target_definition=new,
        previous={k: v for k, v in previous.items() if k != "report"},
        profiles=profiles,
        execute=run,
        scope={"retrieval", "compliance"},
    )
    assert decisions == {
        "retrieval": "RECOMPUTE",
        "compliance": "REUSE",
        "report": "DEFERRED",
    }
    assert set(outputs) == {"retrieval", "compliance"}


async def test_executor_blocks_in_scope_nodes_with_missing_upstream():
    from app.services.recovery_executor import RecoveryBlocked

    old, new, nodes, profile, previous, run = _fixture()
    with pytest.raises(RecoveryBlocked):
        await recompute_generation(
            execution_id="execution",
            source_version="old",
            target_version="new",
            source_definition=old,
            target_definition=new,
            previous=previous,
            profiles=dict.fromkeys(nodes, profile),
            execute=run,
            scope={"report"},  # its upstream is outside the scope
        )
