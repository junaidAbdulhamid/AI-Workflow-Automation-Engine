import json
from copy import deepcopy
from graphlib import CycleError
from pathlib import Path

import pytest

from app.services.recovery import (
    contract,
    differences,
    digest,
    groups,
    input_fingerprint,
    plan,
)

EXAMPLE = Path(__file__).parents[1] / "examples/recovery-branches.json"


def test_branched_preview_and_early_stop():
    original = json.loads(EXAMPLE.read_text())["definition"]
    candidate = deepcopy(original)
    candidate["configuration"]["search"]["year"] = "2026"
    selected = {}
    for n in original["nodes"]:
        key = n["id"]
        selected[key] = {
            "runtime_profile": {"available": True},
            "version_id": "v1",
            "execution_id": "e",
            "reference": key,
            "contract_hash": contract(n, original["configuration"]),
            "output_hash": digest(key),
            "upstream_hashes": {p: digest(p) for p in n.get("depends_on", [])},
        }

    def preview(refreshed=None):
        return plan(
            "e",
            "v1",
            "v2",
            original,
            candidate,
            selected,
            refreshed,
            {n["id"]: {"available": True} for n in candidate["nodes"]},
        )

    before = preview()
    assert {k: v["decision"] for k, v in before["nodes"].items()} == {
        "retrieval": "RECOMPUTE",
        "compliance": "REUSE",
        "report": "WAIT_FOR_UPSTREAM",
    }
    fresh = {
        **selected["retrieval"],
        "version_id": "v2",
        "contract_hash": contract(candidate["nodes"][0], candidate["configuration"]),
    }
    assert preview({"retrieval": fresh})["nodes"]["report"]["decision"] == "REUSE"
    fresh["output_hash"] = digest("different")
    assert preview({"retrieval": fresh})["nodes"]["report"]["decision"] == "RECOMPUTE"
    assert before == preview()
    selected["compliance"]["execution_id"] = "other"
    assert preview()["nodes"]["compliance"]["decision"] == "RECOMPUTE"


def test_diff_hash_and_validation():
    assert differences({"x": {}}, {"x": {"a/b": None}}) == [
        {"kind": "added", "path": "/x/a~1b"}
    ]
    assert digest({"a": 1, "b": 2}) == digest({"b": 2, "a": 1})
    assert input_fingerprint("c", "a", {}) != input_fingerprint("c", "a", {"p": "x"})
    for nodes in ([{"id": "x"}, {"id": "x"}], [{"id": "x", "depends_on": ["y"]}]):
        with pytest.raises(ValueError):
            groups(nodes)
    with pytest.raises(CycleError):
        groups([{"id": "x", "depends_on": ["x"]}])


def test_diamond_lookup_and_missing_metadata():
    from app.services.recovery import downstream

    nodes = [
        {"id": "a"},
        {"id": "b", "depends_on": ["a"]},
        {"id": "c", "depends_on": ["a"]},
        {"id": "d", "depends_on": ["b", "c"]},
    ]
    assert groups(nodes) == [["a"], ["b", "c"], ["d"]]
    assert downstream(nodes, "a", transitive=False) == ["b", "c"]
    assert downstream(nodes, "a") == ["b", "c", "d"]


def test_fingerprint_is_stable_across_processes_and_tracks_only_bound_config():
    import subprocess
    import sys

    definition = json.loads(EXAMPLE.read_text())["definition"]
    node = definition["nodes"][0]
    config = definition["configuration"]
    signature = contract(node, config)
    assert signature == contract(node, {**config, "extra": None})
    assert signature != contract(node, {"search": {"year": "2027"}})
    command = [
        sys.executable,
        "-c",
        "from app.services.recovery import digest; print(digest({'b':2,'a':1}))",
    ]
    assert subprocess.check_output(command, text=True).strip() == digest(
        {"a": 1, "b": 2}
    )
    assert digest("first draft") != digest("second draft")


def test_parent_binding_and_nested_array_change():
    from app.services.recovery import lookup

    assert lookup({"a/b": [{"~": None}]}, "/a~1b/0/~0") is None
    assert differences({"a": [None]}, {"a": []}) == [
        {"kind": "removed", "path": "/a/0"}
    ]
