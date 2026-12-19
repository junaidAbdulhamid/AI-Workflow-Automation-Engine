"""Module 2.2 GraphWorkflow integration tests on a real Temporal dev server.

Paid providers are mocks (conftest). Activities are replaced by stubs
registered under the real activity type names where a test needs timing,
failures or observation; database tests use the real Saga activities.
"""

from __future__ import annotations

import asyncio
import dataclasses
import uuid
from typing import Any

import pytest
from temporalio import activity
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError, CancelledError
from temporalio.worker import Replayer, Worker

from app.activities.heartbeat import heartbeating
from app.db.models import SavedReport
from app.integrations import errors as ie
from app.registry.activities import worker_activities
from app.registry.graph import (
    CompileContext,
    GraphDefinition,
    StoredWorkflow,
    compile_graph,
)
from app.registry.routing import make_routes
from app.workflows.dynamic_workflow import DynamicWorkflow
from app.workflows.graph_types import (
    CANCELLED,
    COMPLETED,
    FAILED,
    NODE_FAILED_ERROR,
    SKIP_ABORTED,
    SKIP_CONDITION_FALSE,
    SKIP_UPSTREAM_FAILED,
    SKIP_UPSTREAM_SKIPPED,
    SKIPPED,
    GraphSnapshot,
    GraphWorkflowInput,
    GraphWorkflowResult,
)
from app.workflows.graph_workflow import GraphWorkflow

from .test_failure_recovery_workflow import FAST, count, replacing

WORKFLOWS = [GraphWorkflow, DynamicWorkflow]


def fast(step, **overrides):
    step = dataclasses.replace(step, **{**FAST, **overrides})
    if step.compensation is not None:
        step.compensation = dataclasses.replace(step.compensation, **FAST)
    return step


def apply_fast(snapshot: GraphSnapshot, **overrides) -> GraphSnapshot:
    for node in snapshot.nodes:
        if node.step is not None:
            node.step = fast(node.step, **overrides)
    return snapshot


def graph(nodes: list[dict], ctx: CompileContext | None = None, **top) -> GraphSnapshot:
    return apply_fast(
        compile_graph(
            GraphDefinition.model_validate({"nodes": nodes, **top}),
            workflow_id="wf",
            name="graph-test",
            version=1,
            ctx=ctx,
        )
    )


def search(node_id: str, query: str | None = None, **extra) -> dict:
    return {
        "id": node_id,
        "activity": "tools.web_search",
        "input": {"query": query or node_id},
        **extra,
    }


class Probe:
    """Observes stub activities: start/end order and peak concurrency."""

    def __init__(self) -> None:
        self.events: list[tuple[str, str]] = []
        self.active = 0
        self.peak = 0
        self.queues: dict[str, str] = {}
        self.attempts: dict[str, int] = {}


def search_stub(
    probe: Probe,
    delays: dict[str, float] | None = None,
    fail: set[str] | None = None,
    flaky: set[str] | None = None,
):
    delays, fail, flaky = delays or {}, fail or set(), flaky or set()

    @activity.defn(name="tools.web_search.v1")
    async def web_search(payload: dict) -> dict:
        query = payload["query"]
        info = activity.info()
        probe.queues[query] = info.task_queue
        probe.attempts[query] = info.attempt
        probe.active += 1
        probe.peak = max(probe.peak, probe.active)
        probe.events.append(("start", query))
        try:
            async with heartbeating(0.1, {"query": query}):
                await asyncio.sleep(delays.get(query, 0.05))
            if query in fail:
                raise ApplicationError("search refused", type=ie.SEARCH_REQUEST_ERROR)
            if query in flaky and info.attempt == 1:
                raise ApplicationError("try again", type=ie.TRANSIENT_SERVICE_ERROR)
        except asyncio.CancelledError:
            probe.events.append(("cancelled", query))
            raise
        finally:
            probe.active -= 1
        probe.events.append(("end", query))
        return {"query": query, "provider": "stub", "results": []}

    return web_search


async def run_graph(env, snapshot, payload=None, activities=None, task_queue=None):
    task_queue = task_queue or f"graph-{uuid.uuid4()}"
    async with Worker(
        env.client,
        task_queue=task_queue,
        workflows=WORKFLOWS,
        activities=activities or worker_activities(),
    ):
        handle = await env.client.start_workflow(
            GraphWorkflow.run,
            GraphWorkflowInput(
                execution_id="exec", definition=snapshot, input=payload or {}
            ),
            id=f"dynamic-execution-{uuid.uuid4()}",
            task_queue=task_queue,
            result_type=GraphWorkflowResult,
        )
        try:
            outcome: Any = await handle.result()
        except WorkflowFailureError as err:
            outcome = err.cause
        state = await handle.query(GraphWorkflow.graph)
        return outcome, handle, {n["node_id"]: n for n in state["nodes"]}


def by_id(result: GraphWorkflowResult) -> dict[str, Any]:
    return {n.node_id: n for n in result.nodes}


# ------------------------------------------------------ parallel / scheduling


async def test_independent_nodes_run_in_parallel_within_the_limit(local_env):
    probe = Probe()
    snapshot = graph(
        [search(f"n{i}") for i in range(5)],
        max_concurrency=2,
    )
    delays = {f"n{i}": 0.3 for i in range(5)}
    result, _, _ = await run_graph(
        local_env, snapshot, activities=replacing(search_stub(probe, delays))
    )
    assert isinstance(result, GraphWorkflowResult)
    assert probe.peak == 2  # parallel, but never above max_concurrency
    assert all(n.status == COMPLETED for n in result.nodes)
    # No output node: the output is every sink's output.
    assert sorted(result.output) == [f"n{i}" for i in range(5)]


async def test_fan_out_then_fan_in(local_env):
    probe = Probe()
    snapshot = graph(
        [
            search("web"),
            {"id": "kb", "activity": "rag.query", "input": {"question": "Acme?"}},
            search("news"),
            {
                "id": "report",
                "activity": "llm.generate_report",
                "depends_on": ["web", "kb", "news"],
                "input": {
                    "topic": "Acme",
                    "analysis": "$steps.news.query",
                    "rag_answer": "$steps.kb.answer",
                    "sources": [],
                },
            },
        ],
        output="report",
    )
    result, _, _ = await run_graph(
        local_env,
        snapshot,
        activities=replacing(search_stub(probe, {"web": 0.3, "news": 0.2})),
    )
    assert isinstance(result, GraphWorkflowResult), result
    nodes = by_id(result)
    assert probe.peak == 2  # web and news overlapped (kb is the real mock)
    report_start = nodes["report"].started_seq
    assert all(nodes[n].finished_seq < report_start for n in ("web", "kb", "news"))
    assert result.output["topic"] == "Acme"  # the output node's output
    assert result.output == result.outputs["report"]


async def test_scheduling_is_completion_driven(local_env):
    """A node starts when *its* dependencies finish, not when a level does."""
    probe = Probe()
    snapshot = graph(
        [
            search("slow"),
            search("fast"),
            search("after_fast", "after_fast", depends_on=["fast"]),
        ]
    )
    result, _, _ = await run_graph(
        local_env,
        snapshot,
        activities=replacing(search_stub(probe, {"slow": 1.5, "fast": 0.05})),
    )
    assert isinstance(result, GraphWorkflowResult)
    events = probe.events
    assert events.index(("start", "after_fast")) < events.index(("end", "slow"))


# ------------------------------------------------------- branches and joins

BRANCHES = [
    {
        "id": "triage",
        "activity": "llm.classify",
        "input": {"text": "$input.text", "labels": ["negative", "positive"]},
    },
    {
        "id": "escalate",
        "activity": "llm.summarize",
        "depends_on": ["triage"],
        "when": {"ref": "$steps.triage.primary_label", "op": "eq", "value": "negative"},
        "input": {"text": "$input.text", "focus": "complaints"},
    },
    {
        "id": "escalate_more",
        "activity": "llm.summarize",
        "depends_on": ["escalate"],
        "input": {"text": "$steps.escalate.summary"},
    },
    {
        "id": "thank",
        "activity": "llm.summarize",
        "depends_on": ["triage"],
        "when": {
            "not": {
                "ref": "$steps.triage.primary_label",
                "op": "eq",
                "value": "negative",
            }
        },
        "input": {"text": "$input.text", "focus": "praise"},
    },
    {
        "id": "reply",
        "activity": "llm.summarize",
        "depends_on": ["escalate_more", "thank"],
        "join": "any",
        "input": {
            "text": {
                "$coalesce": ["$steps.escalate_more.summary", "$steps.thank.summary"]
            }
        },
    },
]


def classify_stub(label: str):
    @activity.defn(name="llm.classify.v1")
    async def classify(payload: dict) -> dict:
        return {
            "labels": [label],
            "primary_label": label,
            "confidence": 0.9,
            "rationale": "stub",
            "model": "stub",
        }

    return classify


@pytest.mark.parametrize("label", ["negative", "positive"])
async def test_conditional_branch_skips_and_joins(local_env, label):
    snapshot = graph(BRANCHES, inputs={"text": {"type": "string"}}, output="reply")
    payload = {"text": "The delivery was late and the box was damaged."}
    result, _, _ = await run_graph(
        local_env, snapshot, payload, activities=replacing(classify_stub(label))
    )
    assert isinstance(result, GraphWorkflowResult), result
    nodes = by_id(result)
    if label == "negative":
        taken, skipped = ("escalate", "escalate_more"), ("thank",)
        assert nodes["escalate"].condition_result is True
        assert nodes["thank"].condition_result is False
    else:
        taken, skipped = ("thank",), ("escalate", "escalate_more")
        # The dependent of the skipped branch is skipped without evaluation.
        assert nodes["escalate_more"].skip_reason == SKIP_UPSTREAM_SKIPPED
        assert nodes["escalate_more"].condition_result is None
    assert all(nodes[n].status == COMPLETED for n in taken)
    assert all(nodes[n].status == SKIPPED for n in skipped)
    first_skip = skipped[0]
    assert nodes[first_skip].skip_reason == SKIP_CONDITION_FALSE
    # The join ran once, on whichever branch completed.
    assert nodes["reply"].status == COMPLETED
    assert result.output == result.outputs["reply"]


async def test_join_any_is_skipped_when_every_branch_is_skipped(local_env):
    never = {"ref": "$input.mode", "op": "eq", "value": "never"}
    snapshot = graph(
        [
            search("a", when=never),
            search("b", when=never),
            search("merge", "merge", depends_on=["a", "b"], join="any"),
        ],
        inputs={"mode": {"type": "string"}},
    )
    result, _, _ = await run_graph(
        local_env,
        snapshot,
        {"mode": "normal"},
        activities=replacing(search_stub(Probe())),
    )
    assert isinstance(result, GraphWorkflowResult)
    nodes = by_id(result)
    assert nodes["merge"].status == SKIPPED
    assert nodes["merge"].skip_reason == SKIP_UPSTREAM_SKIPPED
    assert result.output == {}  # the only sink was skipped


# ---------------------------------------------------- failures and retries


async def test_fail_fast_cancels_running_and_skips_pending(local_env):
    probe = Probe()
    snapshot = graph(
        [
            search("bad"),
            search("slow"),
            search("after_slow", "after_slow", depends_on=["slow"]),
        ]
    )
    apply_fast(snapshot, heartbeat_seconds=1)  # cancellation reaches "slow" fast
    cause, _, states = await run_graph(
        local_env,
        snapshot,
        activities=replacing(search_stub(probe, {"slow": 30}, fail={"bad"})),
    )
    assert isinstance(cause, ApplicationError)
    assert cause.type == NODE_FAILED_ERROR
    assert "Node 'bad' (tools.web_search) failed: search refused" == cause.message
    details = cause.details[0]
    assert details["failed_nodes"] == ["bad"]
    assert details["original_error"]["type"] == ie.SEARCH_REQUEST_ERROR
    nodes = {n["node_id"]: n for n in details["nodes"]}
    assert nodes["bad"]["status"] == FAILED
    assert nodes["slow"]["status"] == CANCELLED
    assert nodes["after_slow"]["status"] == SKIPPED
    assert nodes["after_slow"]["skip_reason"] == SKIP_ABORTED
    assert ("cancelled", "slow") in probe.events  # the activity really stopped
    assert states == nodes  # the query agrees with the failure details


async def test_finish_independent_completes_unaffected_branches(local_env):
    snapshot = graph(
        [
            search("bad"),
            search("after_bad", "after_bad", depends_on=["bad"]),
            search("ok"),
            search("after_ok", "after_ok", depends_on=["ok"]),
        ],
        failure_policy="finish_independent",
    )
    cause, _, _ = await run_graph(
        local_env, snapshot, activities=replacing(search_stub(Probe(), fail={"bad"}))
    )
    assert isinstance(cause, ApplicationError) and cause.type == NODE_FAILED_ERROR
    details = cause.details[0]
    nodes = {n["node_id"]: n for n in details["nodes"]}
    assert nodes["after_bad"]["skip_reason"] == SKIP_UPSTREAM_FAILED
    assert nodes["after_ok"]["status"] == COMPLETED
    assert sorted(details["completed_outputs"]) == ["after_ok", "ok"]


async def test_retryable_node_failure_is_retried_by_temporal(local_env):
    probe = Probe()
    snapshot = graph([search("flaky"), search("other")])
    result, _, _ = await run_graph(
        local_env, snapshot, activities=replacing(search_stub(probe, flaky={"flaky"}))
    )
    assert isinstance(result, GraphWorkflowResult)
    assert probe.attempts == {"flaky": 2, "other": 1}


async def test_input_mapping_failure_fails_the_node_without_running_it(local_env):
    snapshot = graph(
        [
            search("a"),
            {
                "id": "b",
                "activity": "llm.summarize",
                "depends_on": ["a"],
                "input": {"text": "$steps.a.results.0.title"},  # results is empty
            },
        ]
    )
    cause, _, _ = await run_graph(
        local_env, snapshot, activities=replacing(search_stub(Probe()))
    )
    assert isinstance(cause, ApplicationError)
    assert cause.details[0]["original_error"]["type"] == "InputMappingError"


# ------------------------------------------------------------ compensation

SAVE = {
    "activity": "records.save_report",
    "compensation": {"activity": "records.delete_report"},
}


def save(node_id: str, **extra) -> dict:
    return {
        "id": node_id,
        **SAVE,
        "input": {"title": node_id, "body": f"body of {node_id}"},
        **extra,
    }


async def test_parallel_failure_compensates_completed_nodes(local_env, activity_db):
    snapshot = graph(
        [
            save("save_a"),
            save("save_b"),
            search("bad", depends_on=["save_a", "save_b"]),
        ]
    )
    cause, _, _ = await run_graph(
        local_env,
        snapshot,
        activities=replacing(search_stub(Probe(), fail={"bad"})),
    )
    details = cause.details[0]
    compensation = details["compensation"]
    assert compensation["status"] == "COMPENSATED"
    # Reverse completion order: the later-finishing save is undone first.
    nodes = {n["node_id"]: n for n in details["nodes"]}
    finished = sorted(("save_a", "save_b"), key=lambda n: nodes[n]["finished_seq"])
    assert [s["step_id"] for s in compensation["steps"]] == finished[::-1]
    assert details["original_error"]["type"] == ie.SEARCH_REQUEST_ERROR
    assert await count(activity_db, SavedReport) == 0


async def test_cancelling_a_graph_compensates_and_cancels(local_env, activity_db):
    probe = Probe()
    snapshot = graph([save("save_a"), search("slow", depends_on=["save_a"])])
    apply_fast(snapshot, heartbeat_seconds=1)
    task_queue = f"graph-{uuid.uuid4()}"
    async with Worker(
        local_env.client,
        task_queue=task_queue,
        workflows=WORKFLOWS,
        activities=replacing(search_stub(probe, {"slow": 30})),
    ):
        handle = await local_env.client.start_workflow(
            GraphWorkflow.run,
            GraphWorkflowInput(execution_id="exec", definition=snapshot, input={}),
            id=f"dynamic-execution-{uuid.uuid4()}",
            task_queue=task_queue,
        )
        for _ in range(200):
            if ("start", "slow") in probe.events:
                break
            await asyncio.sleep(0.05)
        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as exc_info:
            await handle.result()
        state = await handle.query(GraphWorkflow.graph)
    assert isinstance(exc_info.value.cause, CancelledError)
    assert ("cancelled", "slow") in probe.events
    nodes = {n["node_id"]: n for n in state["nodes"]}
    assert nodes["slow"]["status"] == CANCELLED
    assert state["compensation"]["status"] == "COMPENSATED"
    assert await count(activity_db, SavedReport) == 0


# ---------------------------------------------------------- child workflows

CHILD_STEPS = {
    "inputs": {"company": {"type": "string"}},
    "steps": [
        {
            "id": "search",
            "activity": "tools.web_search",
            "input": {"query": "$input.company"},
        }
    ],
}
CHILD_GRAPH = {
    "inputs": {"topic": {"type": "string"}},
    "nodes": [
        {"id": "kb", "activity": "rag.query", "input": {"question": "$input.topic"}},
    ],
    "output": "kb",
}


def child_ctx() -> CompileContext:
    def stored(name, definition):
        return StoredWorkflow(
            id=f"id-{name}",
            name=name,
            version=1,
            owner="local",
            shared=False,
            definition=definition,
        )

    return CompileContext(
        children={
            ("steps-child", 1): stored("steps-child", CHILD_STEPS),
            ("graph-child", 1): stored("graph-child", CHILD_GRAPH),
        }
    )


def apply_fast_children(snapshot: GraphSnapshot) -> GraphSnapshot:
    for node in snapshot.nodes:
        if node.child is not None:
            definition = node.child.definition
            for step in definition.get("steps", []):
                step.update(FAST)
            for child_node in definition.get("nodes", []):
                if child_node.get("step"):
                    child_node["step"].update(FAST)
    return snapshot


async def test_child_workflows_run_in_parallel_and_propagate_results(local_env):
    snapshot = apply_fast_children(
        graph(
            [
                {
                    "id": "acme",
                    "workflow": {"name": "steps-child", "version": 1},
                    "input": {"company": "Acme Corp"},
                },
                {
                    "id": "policy",
                    "workflow": {"name": "graph-child", "version": 1},
                    "input": {"topic": "travel policy"},
                },
                {
                    "id": "brief",
                    "activity": "llm.summarize",
                    "depends_on": ["acme", "policy"],
                    "input": {
                        "text": "$steps.policy.answer",
                        "focus": "$steps.acme.query",
                    },
                },
            ],
            ctx=child_ctx(),
        )
    )
    result, handle, _ = await run_graph(local_env, snapshot)
    assert isinstance(result, GraphWorkflowResult), result
    nodes = by_id(result)
    assert nodes["acme"].child_workflow_id == f"{handle.id}/acme"
    assert nodes["policy"].child_workflow_id == f"{handle.id}/policy"
    assert result.outputs["acme"]["query"] == "Acme Corp"  # last step's output
    assert "answer" in result.outputs["policy"]  # the child's output node
    child = local_env.client.get_workflow_handle(f"{handle.id}/policy")
    description = await child.describe()
    assert description.workflow_type == "GraphWorkflow"
    assert description.parent_id == handle.id


async def test_child_failure_fails_the_parent_node(local_env):
    snapshot = apply_fast_children(
        graph(
            [
                {
                    "id": "acme",
                    "workflow": {"name": "steps-child", "version": 1},
                    "input": {"company": "Acme Corp"},
                }
            ],
            ctx=child_ctx(),
        )
    )
    cause, _, _ = await run_graph(
        local_env,
        snapshot,
        activities=replacing(search_stub(Probe(), fail={"Acme Corp"})),
    )
    assert isinstance(cause, ApplicationError) and cause.type == NODE_FAILED_ERROR
    error = cause.details[0]["original_error"]
    assert error["type"] == "StepFailedError"  # the child's own failure type
    assert "search refused" in error["message"]


# ------------------------------------------------------------------ routing


async def test_nodes_run_on_their_pools_task_queues(local_env):
    """Orchestration, LLM and data pools as three separate workers."""
    suffix = uuid.uuid4().hex[:8]
    routes = make_routes(f"orch-{suffix}", f"llm-{suffix}", f"data-{suffix}")
    snapshot = graph(
        [
            search("web"),
            {
                "id": "sum",
                "activity": "llm.summarize",
                "depends_on": ["web"],
                "input": {"text": "$steps.web.query"},
            },
        ],
        ctx=CompileContext(routes=routes),
    )
    probe = Probe()
    llm_queues: list[str] = []

    @activity.defn(name="llm.summarize.v1")
    async def summarize(payload: dict) -> dict:
        llm_queues.append(activity.info().task_queue)
        return {"summary": "s", "key_points": [], "word_count": 1, "model": "stub"}

    async with (
        Worker(local_env.client, task_queue=routes.orchestration, workflows=WORKFLOWS),
        Worker(local_env.client, task_queue=routes.llm, activities=[summarize]),
        Worker(
            local_env.client, task_queue=routes.data, activities=[search_stub(probe)]
        ),
    ):
        handle = await local_env.client.start_workflow(
            GraphWorkflow.run,
            GraphWorkflowInput(execution_id="exec", definition=snapshot, input={}),
            id=f"dynamic-execution-{uuid.uuid4()}",
            task_queue=routes.orchestration,
            result_type=GraphWorkflowResult,
        )
        result = await asyncio.wait_for(handle.result(), 30)
    assert all(n.status == COMPLETED for n in result.nodes)
    assert probe.queues == {"web": routes.data}
    assert llm_queues == [routes.llm]
    assert {n.node_id: n.task_queue for n in result.nodes} == {
        "web": routes.data,
        "sum": routes.llm,
    }


# ------------------------------------------------------------- determinism


async def test_parallel_branching_history_replays(local_env, activity_db):
    snapshot = graph(
        [*BRANCHES, save("save_a", depends_on=["triage"])],
        inputs={"text": {"type": "string"}},
    )
    _, handle, _ = await run_graph(
        local_env,
        snapshot,
        {"text": "Late delivery."},
        activities=replacing(classify_stub("negative")),
    )
    history = await handle.fetch_history()
    replay = await Replayer(workflows=WORKFLOWS).replay_workflow(
        history, raise_on_replay_failure=False
    )
    assert replay.replay_failure is None
