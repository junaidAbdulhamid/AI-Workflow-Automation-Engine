"""Replay compatibility: Module 1.3 workflow code vs. Module 1.2 histories.

``fixtures/dynamic_workflow_v1_history.json`` was recorded from a completed
DynamicWorkflow run with the Module 1.2 code (snapshot without input
mappings, versions or frozen error lists). Replaying it with the current
code proves an in-flight 1.2 execution would continue without a
non-determinism error, so no ``workflow.patched`` marker is needed for the
1.3 changes.
"""

from __future__ import annotations

import base64
import json
from pathlib import Path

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
