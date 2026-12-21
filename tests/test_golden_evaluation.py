"""Run golden definitions through actual Temporal workers."""

import asyncio
import uuid

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.worker import Replayer

from app.registry.definitions import (
    build_snapshot,
    resolve_definition,
    validate_execution_input,
    validate_payload,
)
from app.registry.graph import (
    CompileContext,
    compile_graph,
    graph_input_model,
    parse_definition,
)
from app.temporal.worker import build_worker
from app.workflows.dynamic_types import DynamicWorkflowInput
from app.workflows.dynamic_workflow import DynamicWorkflow
from app.workflows.graph_types import GraphWorkflowInput
from app.workflows.graph_workflow import GraphWorkflow
from evaluation.scoring import load_dataset, semantic_score

DATASET, _ = load_dataset()
CASES = [case for case in DATASET["cases"] if "workflow" in case]


@pytest.mark.parametrize("case", CASES, ids=[case["id"] for case in CASES])
async def test_golden_case(case, request, local_env):
    definition = parse_definition(DATASET["workflows"][case["workflow"]])
    identity = str(uuid.uuid4())
    queue = f"golden-{identity}"
    if "nodes" in DATASET["workflows"][case["workflow"]]:
        snapshot = compile_graph(
            definition,
            workflow_id=identity,
            name=case["id"],
            version=1,
            ctx=CompileContext(),
        )
        payload = validate_payload(graph_input_model(definition), case["input"])
        arg = GraphWorkflowInput(identity, snapshot, payload)
        workflow = GraphWorkflow
    else:
        snapshot = build_snapshot(
            workflow_id=identity, name=case["id"], version=1, definition=definition
        )
        payload = validate_execution_input(
            definition, resolve_definition(definition)[0], case["input"]
        )
        arg = DynamicWorkflowInput(identity, snapshot, payload)
        workflow = DynamicWorkflow
    async with build_worker(local_env.client, queue):
        handle = await local_env.client.start_workflow(
            workflow.run, arg, id=identity, task_queue=queue
        )
        try:
            result = await asyncio.wait_for(handle.result(), timeout=30)
        except WorkflowFailureError:
            request.node.user_properties.append(
                ("workflow_status", (await handle.describe()).status.name)
            )
            raise
        history = await handle.fetch_history()
    request.node.user_properties.append(("workflow_status", "COMPLETED"))
    if case.get("semantic"):
        score = semantic_score(result.output, case["semantic"])
        request.node.user_properties.append(("semantic_score", score))
        assert score >= 2 / 3
    for key, expected in case["expected"].items():
        assert result.output[key] == expected
    states = {node.node_id: node.status for node in getattr(result, "nodes", [])}
    for node, status in case.get("states", {}).items():
        assert states[node] == status
    scheduled = {}
    completed = {}
    for event in history.events:
        if event.HasField("activity_task_scheduled_event_attributes"):
            scheduled[event.activity_task_scheduled_event_attributes.activity_id] = (
                event.event_id
            )
        if event.HasField("activity_task_completed_event_attributes"):
            completed[
                event.activity_task_completed_event_attributes.scheduled_event_id
            ] = event.event_id
    for node in case.get("never_scheduled", []):
        assert node not in scheduled
    for node, parents in case.get("dependencies", {}).items():
        for parent in parents:
            assert completed[scheduled[parent]] < scheduled[node]
    if case["id"] == "parallel-fan-in":
        assert max(scheduled["left"], scheduled["right"]) < min(
            completed[scheduled["left"]], completed[scheduled["right"]]
        )
        await Replayer(workflows=[GraphWorkflow]).replay_workflow(history)
