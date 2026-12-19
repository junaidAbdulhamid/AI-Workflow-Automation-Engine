"""Replay compatibility: Module 1.3 workflow code vs. Module 1.2 histories.

``fixtures/dynamic_workflow_v1_history.json`` was recorded from a completed
DynamicWorkflow run with the Module 1.2 code (snapshot without input
mappings, versions or frozen error lists). Replaying it with the current
code proves an in-flight 1.2 execution would continue without a
non-determinism error, so no ``workflow.patched`` marker is needed for the
1.3 changes. The Module 2.1 section below does the same for 1.3 histories.
"""

from __future__ import annotations

import base64
import json
from pathlib import Path

import pytest
from temporalio.client import WorkflowHistory
from temporalio.worker import Replayer

from app.workflows.dynamic_types import DefinitionSnapshot
from app.workflows.dynamic_workflow import DynamicWorkflow

FIXTURE = Path(__file__).parent / "fixtures" / "dynamic_workflow_v1_history.json"


def history() -> WorkflowHistory:
    return WorkflowHistory.from_json("dynamic-v1", FIXTURE.read_text())


def recorded_input() -> dict:
    started = json.loads(FIXTURE.read_text())["events"][0]
    payloads = started["workflowExecutionStartedEventAttributes"]["input"]["payloads"]
    return json.loads(base64.b64decode(payloads[0]["data"]))


def test_fixture_is_a_module_12_history():
    snapshot = recorded_input()["definition"]
    step_keys = set(snapshot["steps"][0])
    assert "input_mapping" not in step_keys
    assert "non_retryable_error_types" not in step_keys
    assert "snapshot_version" not in snapshot
    # ...and it still loads into the current dataclasses with 1.2 defaults.
    loaded = DefinitionSnapshot.from_dict(snapshot)
    assert loaded.snapshot_version == 1
    assert all(s.input_mapping is None for s in loaded.steps)


async def test_module_12_history_replays_with_current_code():
    result = await Replayer(workflows=[DynamicWorkflow]).replay_workflow(
        history(), raise_on_replay_failure=False
    )
    assert result.replay_failure is None


# ---------------------------------------------------------- Module 2.1
# Histories recorded with the Module 1.3 code *before* the 2.1 changes: a
# completed AI workflow (agent, RAG, LLM report, validation) and a pipeline
# that failed after exhausting retries. Replaying them with the 2.1 workflow
# (frozen timeouts, cancellation handling, Saga) proves in-flight 1.3
# executions continue without non-determinism errors.

V13_FIXTURES = (
    "dynamic_workflow_v13_ai_history.json",
    "dynamic_workflow_v13_failed_history.json",
)


@pytest.mark.parametrize("fixture", V13_FIXTURES)
async def test_module_13_histories_replay_with_current_code(fixture):
    recorded = WorkflowHistory.from_json(
        fixture, (FIXTURE.parent / fixture).read_text()
    )
    result = await Replayer(workflows=[DynamicWorkflow]).replay_workflow(
        recorded, raise_on_replay_failure=False
    )
    assert result.replay_failure is None


@pytest.mark.parametrize("fixture", V13_FIXTURES)
def test_module_13_snapshots_load_without_saga_settings(fixture):
    started = json.loads((FIXTURE.parent / fixture).read_text())["events"][0]
    payload = started["workflowExecutionStartedEventAttributes"]["input"]
    data = json.loads(base64.b64decode(payload["payloads"][0]["data"]))
    snapshot = DefinitionSnapshot.from_dict(data["definition"])
    assert snapshot.snapshot_version == 2
    assert all(s.compensation is None for s in snapshot.steps)
    assert all(s.cancellation is None for s in snapshot.steps)


# Module 2.1 histories, recorded with the Module 2.1 DynamicWorkflow code
# (before the Module 2.2 changes: the "compensate:" activity ID, the
# cancel-after-completion handling and the task-queue option). They cover a
# completed Saga with a heartbeating step, a failure whose compensations ran
# under the old "compensate-<id>" activity IDs, and a cancellation that
# compensated. Replaying them proves in-flight 2.1 executions continue
# without non-determinism errors (the patch markers keep the old paths).

V21_FIXTURES = (
    "dynamic_workflow_v21_saga_completed_history.json",
    "dynamic_workflow_v21_saga_compensated_history.json",
    "dynamic_workflow_v21_saga_cancelled_history.json",
)


@pytest.mark.parametrize("fixture", V21_FIXTURES)
async def test_module_21_histories_replay_with_current_code(fixture):
    recorded = WorkflowHistory.from_json(
        fixture, (FIXTURE.parent / fixture).read_text()
    )
    result = await Replayer(workflows=[DynamicWorkflow]).replay_workflow(
        recorded, raise_on_replay_failure=False
    )
    assert result.replay_failure is None


def test_module_21_fixture_used_the_old_compensation_ids():
    history = json.loads(
        (
            FIXTURE.parent / "dynamic_workflow_v21_saga_compensated_history.json"
        ).read_text()
    )
    scheduled = [
        e["activityTaskScheduledEventAttributes"]["activityId"]
        for e in history["events"]
        if "activityTaskScheduledEventAttributes" in e
    ]
    assert "compensate-notify" in scheduled and "compensate-save" in scheduled
    assert not any("marker" in json.dumps(e).lower() for e in history["events"])
