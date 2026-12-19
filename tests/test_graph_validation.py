"""Module 2.2 unit tests: graph schema, validation, compilation, conditions,
coalesce mappings and task-queue routing. No Temporal, no database."""

from __future__ import annotations

import json

import pytest
from pydantic import ValidationError

from app.registry.definitions import (
    DefinitionValidationError,
    WorkflowDefinition,
    build_snapshot,
)
from app.registry.graph import (
    CompileContext,
    GraphDefinition,
    StoredWorkflow,
    compile_graph,
    describe_plan,
    parse_definition,
    topological_order,
)
from app.registry.routing import make_routes, routing_problems
from app.workflows.conditions import check_condition, evaluate
from app.workflows.graph_mapping import resolve_graph_mapping
from app.workflows.graph_types import GraphSnapshot, NodeSnapshot
from app.workflows.mapping import MappingResolutionError

SEARCH = {"activity": "tools.web_search", "input": {"query": "Acme Corp"}}
RAG = {"activity": "rag.query", "input": {"question": "What does Acme do?"}}


def node(node_id: str, base: dict | None = None, **extra) -> dict:
    return {"id": node_id, **json.loads(json.dumps(base or SEARCH)), **extra}


def compile_nodes(nodes: list[dict], **top) -> GraphSnapshot:
    return compile_graph(
        GraphDefinition.model_validate({"nodes": nodes, **top}),
        workflow_id="wf",
        name="parent",
        version=1,
        ctx=top.pop("_ctx", None) if "_ctx" in top else None,
    )


def issues(nodes: list[dict], ctx: CompileContext | None = None, **top) -> list:
    with pytest.raises(DefinitionValidationError) as exc:
        compile_graph(
            GraphDefinition.model_validate({"nodes": nodes, **top}),
            workflow_id="wf",
            name="parent",
            version=1,
            ctx=ctx,
        )
    return exc.value.issues


def codes(found: list) -> set[str]:
    return {i.code for i in found}


# ------------------------------------------------------------ schema / kinds


def test_step_definitions_still_parse_as_steps():
    parsed = parse_definition({"steps": [{"id": "a", "activity": "research_company"}]})
    assert isinstance(parsed, WorkflowDefinition)
    assert parsed.model_dump(mode="json") == {
        "steps": [{"id": "a", "activity": "research_company"}]
    }


def test_graph_definitions_parse_and_round_trip_minimally():
    raw = {"nodes": [node("a"), node("b", depends_on=["a"])]}
    parsed = parse_definition(raw)
    assert isinstance(parsed, GraphDefinition)
    dumped = parsed.model_dump(mode="json")
    assert dumped["nodes"][0] == {"id": "a", **SEARCH}
    assert dumped["nodes"][1]["depends_on"] == ["a"]
    assert "join" not in dumped["nodes"][1]  # default omitted


def test_node_must_name_exactly_one_target():
    with pytest.raises(ValidationError, match="exactly one"):
        GraphDefinition.model_validate({"nodes": [{"id": "a"}]})
    with pytest.raises(ValidationError, match="exactly one"):
        GraphDefinition.model_validate(
            {"nodes": [node("a", workflow={"name": "x", "version": 1})]}
        )


@pytest.mark.parametrize(
    "top,match",
    [
        ({"max_concurrency": 0}, "greater than or equal"),
        ({"max_concurrency": 11}, "less than or equal"),
        ({"failure_policy": "retry_forever"}, "fail_fast"),
    ],
)
def test_bounded_graph_settings(top, match):
    with pytest.raises(ValidationError, match=match):
        GraphDefinition.model_validate({"nodes": [node("a")], **top})


def test_node_count_and_dependency_limits():
    with pytest.raises(ValidationError):
        GraphDefinition.model_validate({"nodes": [node(f"n{i}") for i in range(51)]})
    many = [node(f"n{i}") for i in range(21)]
    many.append(node("sink", depends_on=[f"n{i}" for i in range(21)]))
    with pytest.raises(ValidationError):
        GraphDefinition.model_validate({"nodes": many})


# ------------------------------------------------------------------ structure


def test_duplicate_ids_missing_and_self_dependencies():
    found = issues(
        [
            node("a"),
            node("a"),
            node("b", depends_on=["ghost"]),
            node("c", depends_on=["c"]),
        ]
    )
    assert {"duplicate_node_id", "missing_dependency", "self_dependency"} <= codes(
        found
    )


def test_cycle_is_detected_and_named():
    found = issues(
        [
            node("a", depends_on=["c"]),
            node("b", depends_on=["a"]),
            node("c", depends_on=["b"]),
            node("d"),
        ]
    )
    (cycle,) = [i for i in found if i.code == "circular_dependency"]
    assert cycle.message == "Circular dependency: a -> c -> b -> a"


def test_topological_order_is_deterministic_and_keeps_definition_order():
    definition = GraphDefinition.model_validate(
        {
            "nodes": [
                node("report", depends_on=["web", "kb"]),
                node("web"),
                node("kb", RAG),
                node("extra"),
            ]
        }
    )
    order, cycle = topological_order(definition)
    assert cycle == []
    # Ready nodes start in definition order: "report" (index 0) becomes ready
    # after web and kb and precedes "extra" (index 3).
    assert [definition.nodes[i].id for i in order] == ["web", "kb", "report", "extra"]


def test_join_any_needs_two_dependencies_and_output_must_exist():
    found = issues([node("a"), node("b", depends_on=["a"], join="any")], output="zz")
    assert {"invalid_join", "unknown_output_node"} <= codes(found)


# --------------------------------------------------------- activities / caps


def test_unknown_and_compensation_only_activities():
    found = issues(
        [
            node("a", {"activity": "shell.exec", "input": {}}),
            node("b", {"activity": "records.delete_report", "input": {}}),
        ]
    )
    assert {"unknown_activity", "compensation_only_activity"} <= codes(found)


def test_declared_capabilities_must_cover_every_activity():
    found = issues([node("a"), node("b", RAG)], capabilities=["network:web_search"])
    (issue,) = [i for i in found if i.code == "capability_not_declared"]
    assert "network:rag_service" in issue.message


def test_server_capability_policy_is_enforced():
    ctx = CompileContext(allowed_capabilities=frozenset({"network:web_search"}))
    found = issues([node("a"), node("b", RAG)], ctx=ctx)
    assert codes(found) == {"capability_not_allowed"}
    found = issues([node("a")], ctx=ctx, capabilities=["llm:invoke"])
    assert "capability_not_allowed" in codes(found)


def test_unknown_declared_capability():
    assert "unknown_capability" in codes(issues([node("a")], capabilities=["root"]))


def test_effective_capabilities_are_recorded():
    snap = compile_nodes([node("a"), node("b", RAG)])
    assert snap.capabilities == ["network:rag_service", "network:web_search"]


# -------------------------------------------------------------------- mapping

SUMMARY_OF = {"activity": "llm.summarize", "input": {"text": "$steps.kb.answer"}}


def test_mappings_are_type_checked_against_upstream_outputs():
    found = issues(
        [
            node("kb", RAG),
            node(
                "s",
                {"activity": "llm.summarize", "input": {"text": "$steps.kb.nope"}},
                depends_on=["kb"],
            ),
        ]
    )
    assert codes(found) == {"invalid_path"}


def test_reference_must_be_upstream():
    found = issues([node("kb", RAG), node("s", SUMMARY_OF)])  # no depends_on
    assert codes(found) == {"reference_not_upstream"}


def test_reference_to_possibly_skipped_node_needs_coalesce():
    gate = {"ref": "$steps.web.query", "op": "eq", "value": "x"}
    branch = [
        node("web"),
        node("kb", RAG, depends_on=["web"], when=gate),
        node("other", depends_on=["web"]),
        node("s", SUMMARY_OF, depends_on=["kb", "other"], join="any"),
    ]
    assert codes(issues(branch)) == {"reference_may_be_skipped"}
    # With join 'all' the dependent is skipped together with kb: allowed.
    branch[3] = node("s", SUMMARY_OF, depends_on=["kb", "other"])
    compile_nodes(branch)
    # A coalesce over both branches is allowed after join 'any'.
    branch[3] = node(
        "s",
        {
            "activity": "llm.summarize",
            "input": {
                "text": {"$coalesce": ["$steps.kb.answer", "$steps.other.query"]}
            },
        },
        depends_on=["kb", "other"],
        join="any",
    )
    compile_nodes(branch)


def test_unconditional_ancestor_is_always_readable():
    compile_nodes(
        [
            node("kb", RAG),
            node("web", depends_on=["kb"]),
            node("s", SUMMARY_OF, depends_on=["web"]),  # kb is transitive
        ]
    )


def test_malformed_coalesce_and_missing_required_field():
    found = issues(
        [
            node("kb", RAG),
            node(
                "s",
                {"activity": "llm.summarize", "input": {"text": {"$coalesce": ["x"]}}},
                depends_on=["kb"],
            ),
            node("t", {"activity": "llm.summarize", "input": {}}, depends_on=["kb"]),
        ]
    )
    assert {"invalid_coalesce", "missing_input_field"} <= codes(found)


def test_input_reference_requires_declared_inputs():
    found = issues([node("a", {**SEARCH, "input": {"query": "$input.company"}})])
    assert codes(found) == {"undeclared_inputs"}
    compile_nodes(
        [node("a", {**SEARCH, "input": {"query": "$input.company"}})],
        inputs={"company": {"type": "string"}},
    )


# ----------------------------------------------------------------- conditions


@pytest.mark.parametrize(
    "condition,code",
    [
        (
            {"ref": "$steps.kb.answer", "op": "matches", "value": "x"},
            "invalid_condition",
        ),
        ({"ref": "$steps.kb.answer", "op": "eq"}, "invalid_condition"),
        ({"all": []}, "invalid_condition"),
        (
            {"ref": "$steps.kb.citations", "op": "gt", "value": 1},
            "condition_type_mismatch",
        ),
        ({"ref": "$steps.kb.nope", "op": "exists"}, "invalid_condition_reference"),
        ({"ref": "$steps.later.query", "op": "exists"}, "reference_not_upstream"),
        ({"ref": "__import__('os')", "op": "exists"}, "invalid_condition"),
    ],
)
def test_invalid_conditions_are_rejected(condition, code):
    found = issues(
        [
            node("kb", RAG),
            node("gated", depends_on=["kb"], when=condition),
            node("later"),
        ]
    )
    assert code in codes(found)


def test_condition_grammar_bounds():
    deep: dict = {"ref": "$input.x", "op": "exists"}
    for _ in range(6):
        deep = {"not": deep}
    assert check_condition(deep)
    wide = {"any": [{"ref": "$input.x", "op": "exists"}] * 21}
    assert any("at most" in i.message for i in check_condition(wide))


OUTPUTS = {
    "c": {
        "label": "negative",
        "confidence": 0.82,
        "flag": True,
        "tags": ["a", "b"],
        "empty": [],
    }
}


@pytest.mark.parametrize(
    "condition,expected",
    [
        ({"ref": "$steps.c.label", "op": "eq", "value": "negative"}, True),
        ({"ref": "$steps.c.label", "op": "ne", "value": "negative"}, False),
        ({"ref": "$steps.c.confidence", "op": "gte", "value": 0.8}, True),
        ({"ref": "$steps.c.confidence", "op": "lt", "value": "0.9"}, False),  # types
        ({"ref": "$steps.c.flag", "op": "eq", "value": 1}, False),  # bool != int
        ({"ref": "$steps.c.flag", "op": "eq", "value": True}, True),
        ({"ref": "$steps.c.label", "op": "in", "value": ["neutral", "negative"]}, True),
        ({"ref": "$steps.c.label", "op": "not_in", "value": ["negative"]}, False),
        ({"ref": "$steps.c.tags", "op": "contains", "value": "b"}, True),
        ({"ref": "$steps.c.label", "op": "contains", "value": "neg"}, True),
        ({"ref": "$steps.c.empty", "op": "empty"}, True),
        ({"ref": "$steps.c.tags", "op": "not_empty"}, True),
        ({"ref": "$steps.skipped.x", "op": "exists"}, False),
        ({"ref": "$steps.skipped.x", "op": "ne", "value": 1}, False),  # no value
        ({"ref": "$steps.skipped.x", "op": "empty"}, False),
        (
            {
                "all": [
                    {"ref": "$steps.c.label", "op": "eq", "value": "negative"},
                    {"not": {"ref": "$steps.c.confidence", "op": "lt", "value": 0.5}},
                ]
            },
            True,
        ),
        (
            {
                "any": [
                    {"ref": "$steps.skipped.x", "op": "exists"},
                    {"ref": "$input.mode", "op": "eq", "value": "deep"},
                ]
            },
            True,
        ),
    ],
)
def test_condition_evaluation(condition, expected):
    assert check_condition(condition) == []
    assert evaluate(condition, initial={"mode": "deep"}, outputs=OUTPUTS) is expected


# ------------------------------------------------------------------- coalesce


def test_coalesce_takes_the_first_resolvable_reference():
    mapping = {
        "text": {"$coalesce": ["$steps.kb.answer", "$steps.web.query"]},
        "max_words": 50,
        "literal": "$$5",
    }
    out = resolve_graph_mapping(
        mapping, initial={}, outputs={"web": {"query": "fallback"}}
    )
    assert out == {"literal": "$5", "max_words": 50, "text": "fallback"}
    with pytest.raises(MappingResolutionError, match="none of"):
        resolve_graph_mapping(mapping, initial={}, outputs={})


# ------------------------------------------------------------------ children


def stored(name: str, version: int, definition: dict, **kw) -> StoredWorkflow:
    return StoredWorkflow(
        id=f"id-{name}-{version}",
        name=name,
        version=version,
        owner=kw.get("owner", "local"),
        shared=kw.get("shared", False),
        definition=definition,
    )


STEPS_CHILD = {
    "steps": [{"id": "s", "activity": "rag.query", "input": {"question": "q"}}]
}


def child_node(name="child", version=1, **extra) -> dict:
    return {"id": "sub", "workflow": {"name": name, "version": version}, **extra}


def test_child_workflow_is_resolved_and_embedded():
    ctx = CompileContext(children={("child", 1): stored("child", 1, STEPS_CHILD)})
    snap = compile_graph(
        GraphDefinition.model_validate(
            {"nodes": [child_node(), node("after", depends_on=["sub"])]}
        ),
        workflow_id="wf",
        name="parent",
        version=1,
        ctx=ctx,
    )
    sub = snap.nodes[0]
    assert sub.kind == "child" and sub.child is not None
    assert sub.child.kind == "steps"
    assert sub.child.definition["steps"][0]["activity_type"] == "rag.query.v1"
    assert sub.child.parent_close_policy == "terminate"
    assert snap.capabilities == ["network:rag_service", "network:web_search"]


@pytest.mark.parametrize(
    "children,owner,code",
    [
        ({}, "local", "unknown_child_workflow"),
        (
            {("child", 1): stored("child", 1, STEPS_CHILD, owner="bob")},
            "alice",
            "child_not_accessible",
        ),
        (
            {
                ("child", 1): stored(
                    "child", 1, {"steps": [{"id": "x", "activity": "nope"}]}
                )
            },
            "local",
            "invalid_child_workflow",
        ),
    ],
)
def test_child_workflow_errors(children, owner, code):
    ctx = CompileContext(owner=owner, children=children)
    assert code in codes(issues([child_node()], ctx=ctx))


def test_shared_child_of_another_owner_is_allowed():
    ctx = CompileContext(
        owner="alice",
        children={
            ("child", 1): stored("child", 1, STEPS_CHILD, owner="bob", shared=True)
        },
    )
    compile_graph(
        GraphDefinition.model_validate({"nodes": [child_node()]}),
        workflow_id="wf",
        name="parent",
        version=1,
        ctx=ctx,
    )


def test_recursion_is_rejected():
    # parent -> child -> parent (any version) is recursion by name.
    child = {"nodes": [{"id": "loop", "workflow": {"name": "parent", "version": 1}}]}
    ctx = CompileContext(
        children={
            ("child", 1): stored("child", 1, child),
            ("parent", 1): stored("parent", 1, {"nodes": [child_node()]}),
        }
    )
    found = issues([child_node()], ctx=ctx)
    assert codes(found) == {"invalid_child_workflow"}
    assert "recursive_child_workflow" not in codes(found)  # reported nested
    assert "would run itself: parent -> child -> parent" in found[0].message
    # Direct self-reference.
    assert codes(issues([child_node(name="parent")])) == {"recursive_child_workflow"}


def test_nesting_depth_is_limited():
    def level(n: int) -> dict:
        return {
            "nodes": [{"id": "sub", "workflow": {"name": f"w{n + 1}", "version": 1}}]
        }

    children = {(f"w{n}", 1): stored(f"w{n}", 1, level(n)) for n in range(1, 4)}
    children[("w4", 1)] = stored("w4", 1, STEPS_CHILD)
    found = issues([child_node(name="w1")], ctx=CompileContext(children=children))
    # parent(0) -> w1 -> w2 -> w3 -> w4 would be a fourth level.
    assert "nest at most 3 levels deep" in found[0].message


def test_child_cannot_escalate_capabilities():
    ctx = CompileContext(children={("child", 1): stored("child", 1, STEPS_CHILD)})
    found = issues([child_node()], ctx=ctx, capabilities=["network:web_search"])
    assert codes(found) == {"child_capability_escalation"}


# ------------------------------------------------------------------- routing


def test_routing_freezes_queues_only_when_pools_are_split():
    definition = WorkflowDefinition.model_validate(
        {
            "steps": [
                {
                    "id": "save",
                    "activity": "records.save_report",
                    "input": {"title": "t", "body": "b"},
                    "compensation": {"activity": "records.delete_report"},
                },
                {"id": "sum", "activity": "llm.summarize", "input": {"text": "x"}},
            ]
        }
    )
    default = build_snapshot(
        workflow_id="w",
        name="n",
        version=1,
        definition=definition,
        routes=make_routes("main"),
    )
    assert [s.task_queue for s in default.steps] == [None, None]
    split = build_snapshot(
        workflow_id="w",
        name="n",
        version=1,
        definition=definition,
        routes=make_routes("main", "llm-q", "data-q"),
    )
    assert [s.task_queue for s in split.steps] == ["data-q", "llm-q"]
    assert split.steps[0].compensation.task_queue == "data-q"


def test_routing_problems_reject_bad_queue_names():
    assert routing_problems(make_routes("main", "bad queue")) != []
    assert routing_problems(make_routes("main", "llm.v1", "data_1")) == []


def test_graph_nodes_get_routed_queues_and_plan_levels():
    snap = compile_graph(
        GraphDefinition.model_validate(
            {
                "nodes": [
                    node("web"),
                    node("kb", RAG),
                    node("s", SUMMARY_OF, depends_on=["kb", "web"]),
                ],
                "max_concurrency": 2,
            }
        ),
        workflow_id="wf",
        name="p",
        version=1,
        ctx=CompileContext(routes=make_routes("main", "llm-q", "data-q")),
    )
    assert {n.id: n.step.task_queue for n in snap.nodes} == {
        "web": "data-q",
        "kb": "data-q",
        "s": "llm-q",
    }
    plan = describe_plan(snap)
    assert plan["levels"] == [["web", "kb"], ["s"]]
    assert plan["max_concurrency"] == 2


def test_graph_snapshot_round_trips_through_dict():
    from dataclasses import asdict

    snap = compile_nodes(
        [
            node("web"),
            node(
                "s",
                SUMMARY_OF | {"input": {"text": "$steps.web.query"}},
                depends_on=["web"],
            ),
        ]
    )
    again = GraphSnapshot.from_dict(json.loads(json.dumps(asdict(snap))))
    assert again == snap
    assert isinstance(again.nodes[0], NodeSnapshot)
