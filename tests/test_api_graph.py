"""Module 2.2 through the API (PostgreSQL + Temporal): graph definitions,
validation before submission, execution, node-level status, child workflows,
ownership, and backward compatibility of sequential definitions. Every
provider is a mock."""

from __future__ import annotations

import asyncio
import json
import uuid
from pathlib import Path

import pytest_asyncio
from temporalio import activity
from temporalio.worker import Worker

from app.registry.graph import parse_definition
from app.workflows.dynamic_workflow import DynamicWorkflow
from app.workflows.graph_workflow import GraphWorkflow

from .conftest import RESEARCH_PIPELINE
from .test_api_executions import TERMINAL, wait_for_status
from .test_failure_recovery_workflow import replacing
from .test_graph_workflow import Probe, search_stub

EXAMPLES = Path(__file__).parent.parent / "examples"


def example(name: str) -> dict:
    return json.loads((EXAMPLES / name).read_text())


@pytest_asyncio.fixture
async def http_api(api, local_env, dynamic_worker, activity_db):
    def factory(**kwargs):
        kwargs.setdefault("client", local_env.client)
        return api(**kwargs)

    return factory


def unique(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


async def create(http, definition, *, name=None, owner=None, shared=False):
    headers = {"X-Owner": owner} if owner else {}
    return await http.post(
        "/workflows",
        json={
            "name": name or unique("graph"),
            "definition": definition,
            "shared": shared,
        },
        headers=headers,
    )


async def run(http, workflow_id, payload) -> dict:
    started = await http.post(
        f"/workflows/{workflow_id}/execute", json={"input": payload}
    )
    assert started.status_code == 202, started.text
    execution_id = started.json()["execution_id"]
    await wait_for_status(http, execution_id, TERMINAL, within=60)
    return (await http.get(f"/executions/{execution_id}/result")).json()


# ---------------------------------------------------------------- examples


async def test_parallel_research_example_end_to_end(http_api):
    ex = example("parallel_company_research.json")
    async with http_api() as http:
        created = await create(http, ex["definition"])
        assert created.status_code == 201, created.text
        body = created.json()
        # Stored normalised: defaults that change behaviour are written out,
        # so a stored version keeps its meaning if a default changes later.
        assert body["definition"] == parse_definition(ex["definition"]).model_dump(
            mode="json"
        )
        assert body["definition"]["failure_policy"] == "fail_fast"
        assert body["definition"]["nodes"] == ex["definition"]["nodes"]
        assert (body["owner"], body["shared"]) == ("local", False)

        result = await run(http, body["id"], ex["example_input"])
        assert result["status"] == "COMPLETED", result
        data = result["result"]
        nodes = {n["node_id"]: n for n in data["nodes"]}
        assert all(n["status"] == "COMPLETED" for n in nodes.values())
        assert data["output"]["valid"] in (True, False)  # report.validate output
        # 'steps' lists completed nodes in completion order for older clients.
        assert {s["step_id"] for s in data["steps"]} == set(nodes)

        state = (await http.get(f"/executions/{result['execution_id']}/nodes")).json()
        assert state["source"] == "result"
        assert state["dependencies"]["report"] == ["agent", "kb", "web_summary"]
        execution = (await http.get(f"/executions/{result['execution_id']}")).json()
        assert execution["kind"] == "graph"
        assert execution["definition_snapshot"]["kind"] == "graph"


async def test_nested_financial_example_runs_children(http_api):
    ex = example("nested_financial_research.json")
    async with http_api() as http:
        child_name = unique("company-financials")
        (child_spec,) = ex["children"]
        child = await create(http, child_spec["definition"], name=child_name)
        assert child.status_code == 201, child.text
        definition = json.loads(
            json.dumps(ex["definition"]).replace("company-financials", child_name)
        )
        parent = await create(http, definition)
        assert parent.status_code == 201, parent.text

        result = await run(http, parent.json()["id"], ex["example_input"])
        assert result["status"] == "COMPLETED", result
        nodes = {n["node_id"]: n for n in result["result"]["nodes"]}
        temporal_id = f"dynamic-execution-{result['execution_id']}"
        assert nodes["a"]["child_workflow_id"] == f"{temporal_id}/a"
        assert nodes["b"]["child_workflow_id"] == f"{temporal_id}/b"
        assert nodes["a"]["activity"] == f"{child_name} v1"


async def test_rag_fallback_branch_is_selected_from_recorded_output(
    api, local_env, activity_db
):
    """A stub RAG service abstains: the web branch runs, the KB branch is skipped."""
    ex = example("conditional_rag_fallback.json")

    @activity.defn(name="rag.query.v1")
    async def abstaining_rag(payload: dict) -> dict:
        return {
            "question": payload["question"],
            "answer": "I don't know.",
            "citations": [],
            "abstained": True,
            "truncated": False,
        }

    task_queue = f"api-graph-{uuid.uuid4()}"
    async with (
        Worker(
            local_env.client,
            task_queue=task_queue,
            workflows=[GraphWorkflow, DynamicWorkflow],
            activities=replacing(abstaining_rag),
        ),
        api(client=local_env.client, task_queue=task_queue) as http,
    ):
        created = await create(http, ex["definition"])
        result = await run(http, created.json()["id"], ex["example_input"])
        state = (await http.get(f"/executions/{result['execution_id']}/nodes")).json()
    assert result["status"] == "COMPLETED", result
    nodes = {n["node_id"]: n for n in state["nodes"]}
    assert nodes["from_kb"]["status"] == "SKIPPED"
    assert nodes["from_kb"]["skip_reason"] == "condition_false"
    assert nodes["web"]["condition_result"] is True
    assert nodes["from_web"]["status"] == "COMPLETED"
    assert nodes["answer"]["status"] == "COMPLETED"


# ------------------------------------------------------- live node states


async def test_node_states_of_a_running_graph_come_from_the_query(
    api, local_env, activity_db
):
    probe = Probe()
    task_queue = f"api-graph-{uuid.uuid4()}"
    definition = {
        "nodes": [
            {"id": "slow", "activity": "tools.web_search", "input": {"query": "slow"}},
            {
                "id": "after",
                "activity": "tools.web_search",
                "depends_on": ["slow"],
                "input": {"query": "after"},
            },
        ]
    }
    async with (
        Worker(
            local_env.client,
            task_queue=task_queue,
            workflows=[GraphWorkflow, DynamicWorkflow],
            activities=replacing(search_stub(probe, {"slow": 2.0})),
        ),
        api(client=local_env.client, task_queue=task_queue) as http,
    ):
        created = await create(http, definition)
        started = await http.post(
            f"/workflows/{created.json()['id']}/execute", json={"input": {}}
        )
        execution_id = started.json()["execution_id"]
        for _ in range(100):
            if ("start", "slow") in probe.events:
                break
            await asyncio.sleep(0.05)
        live = (await http.get(f"/executions/{execution_id}/nodes")).json()
        await wait_for_status(http, execution_id, TERMINAL)
    assert live["status"] == "RUNNING"
    assert live["source"] == "query"
    nodes = {n["node_id"]: n for n in live["nodes"]}
    assert nodes["slow"]["status"] == "RUNNING"
    assert nodes["after"]["status"] == "PENDING"


# -------------------------------------------------------------- validation


async def test_validate_endpoint_returns_the_plan(api):
    ex = example("parallel_company_research.json")
    async with api() as http:
        ok = await http.post(
            "/workflows/validate", json={"definition": ex["definition"]}
        )
        steps = await http.post(
            "/workflows/validate", json={"definition": RESEARCH_PIPELINE}
        )
        cyclic = await http.post(
            "/workflows/validate",
            json={
                "definition": {
                    "nodes": [
                        {
                            "id": "a",
                            "activity": "tools.web_search",
                            "depends_on": ["b"],
                            "input": {"query": "x"},
                        },
                        {
                            "id": "b",
                            "activity": "tools.web_search",
                            "depends_on": ["a"],
                            "input": {"query": "y"},
                        },
                    ]
                }
            },
        )
        listed = (await http.get("/workflows")).json()
    assert ok.status_code == 200, ok.text
    plan = ok.json()["plan"]
    assert plan["levels"][0] == ["web", "kb", "agent"]
    assert plan["max_concurrency"] == 3
    assert steps.json() == {"valid": True, "kind": "steps", "plan": None}
    assert cyclic.status_code == 422
    (issue,) = cyclic.json()["error"]["details"]
    assert issue["code"] == "circular_dependency"
    assert listed["total"] == 0  # validation stores nothing


async def test_invalid_graph_is_rejected_before_submission(api):
    async with api() as http:
        response = await create(
            http,
            {
                "nodes": [
                    {"id": "kb", "activity": "rag.query", "input": {"question": "q"}},
                    {
                        "id": "s",
                        "activity": "llm.summarize",
                        "input": {"text": "$steps.kb.answer"},  # not upstream
                        "when": {"ref": "$steps.kb.answer", "op": "eval", "value": 1},
                    },
                ]
            },
        )
    assert response.status_code == 422
    found = {d["code"] for d in response.json()["error"]["details"]}
    assert found == {"reference_not_upstream", "invalid_condition"}


# --------------------------------------------------------------- ownership


async def test_child_ownership_and_sharing(api):
    async with api() as http:
        private = await create(
            http, RESEARCH_PIPELINE, name=unique("bobs"), owner="bob"
        )
        shared = await create(
            http, RESEARCH_PIPELINE, name=unique("shared"), owner="bob", shared=True
        )

        def parent(child: dict) -> dict:
            return {
                "nodes": [
                    {
                        "id": "sub",
                        "workflow": {
                            "name": child["name"],
                            "version": child["version"],
                        },
                        "input": {"company_name": "Acme Corp"},
                    }
                ]
            }

        denied = await create(http, parent(private.json()), owner="alice")
        allowed = await create(http, parent(shared.json()), owner="alice")
        own = await create(http, parent(private.json()), owner="bob")
        bad_header = await create(http, RESEARCH_PIPELINE, owner="not ok!")
        missing = await create(
            http, parent({"name": private.json()["name"], "version": 99}), owner="bob"
        )
    assert denied.status_code == 422
    assert denied.json()["error"]["details"][0]["code"] == "child_not_accessible"
    assert allowed.status_code == 201, allowed.text
    assert allowed.json()["owner"] == "alice"
    assert own.status_code == 201
    assert bad_header.status_code == 422
    assert missing.json()["error"]["details"][0]["code"] == "unknown_child_workflow"


# ------------------------------------------------- backward compatibility


async def test_sequential_definitions_are_unchanged(http_api):
    async with http_api() as http:
        created = await create(http, RESEARCH_PIPELINE)
        assert created.json()["definition"] == RESEARCH_PIPELINE
        result = await run(http, created.json()["id"], {"company_name": "Acme Corp"})
        nodes = await http.get(f"/executions/{result['execution_id']}/nodes")
        execution = (await http.get(f"/executions/{result['execution_id']}")).json()
    assert result["status"] == "COMPLETED"
    assert [s["step_id"] for s in result["result"]["steps"]] == [
        "research",
        "analyze",
        "report",
    ]
    assert result["result"]["nodes"] is None
    assert execution["kind"] == "steps"
    assert "task_queue" in execution["definition_snapshot"]["steps"][0]
    assert execution["definition_snapshot"]["steps"][0]["task_queue"] is None
    assert nodes.status_code == 409


async def test_activities_endpoint_lists_pools(api):
    async with api() as http:
        items = {a["name"]: a for a in (await http.get("/activities")).json()["items"]}
    assert items["llm.summarize"]["pool"] == "llm"
    assert items["agent.research"]["pool"] == "llm"
    assert items["rag.query"]["pool"] == "data"
    assert items["records.save_report"]["pool"] == "data"
