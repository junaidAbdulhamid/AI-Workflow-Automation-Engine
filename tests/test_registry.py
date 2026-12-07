"""Unit tests: definition validation and the activity allowlist (no I/O)."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from app.registry.activities import ACTIVITY_REGISTRY
from app.registry.definitions import (
    DefinitionValidationError,
    InputValidationError,
    WorkflowDefinition,
    build_snapshot,
    resolve_definition,
    validate_initial_input,
)
from app.workflows.dynamic_types import MAX_WORKFLOW_STEPS


def definition(*steps: tuple[str, str]) -> WorkflowDefinition:
    return WorkflowDefinition.model_validate(
        {"steps": [{"id": i, "activity": a} for i, a in steps]}
    )


PIPELINE = definition(
    ("research", "research_company"),
    ("analyze", "analyze_research"),
    ("report", "generate_report"),
)


def issue_codes(err: DefinitionValidationError) -> list[str]:
    return [i.code for i in err.issues]


def test_valid_pipeline_resolves_to_snapshot():
    snapshot = build_snapshot(
        workflow_id="wf-1", name="pipeline", version=2, definition=PIPELINE
    )
    assert snapshot.workflow_version == 2
    assert [s.activity_type for s in snapshot.steps] == [
        "dynamic.research_company",
        "dynamic.analyze_research",
        "dynamic.generate_report",
    ]
    research = snapshot.steps[0]
    assert research.start_to_close_seconds == 30
    assert research.heartbeat_seconds == 5
    assert research.retry_max_attempts == 3


def test_single_step_definition_is_valid():
    assert len(resolve_definition(definition(("r", "research_company")))) == 1


@pytest.mark.parametrize(
    "activity",
    [
        "send_email",
        "os.system",
        "app.activities.pipeline.research_company_step",
        "RESEARCH_COMPANY",
    ],
)
def test_unknown_activities_and_import_paths_are_rejected(activity):
    with pytest.raises(DefinitionValidationError) as exc_info:
        resolve_definition(definition(("step", activity)))
    assert issue_codes(exc_info.value) == ["unknown_activity"]
    assert "Allowed:" in exc_info.value.issues[0].message


def test_duplicate_step_ids_are_rejected():
    with pytest.raises(DefinitionValidationError) as exc_info:
        resolve_definition(
            definition(("same", "research_company"), ("same", "analyze_research"))
        )
    assert issue_codes(exc_info.value) == ["duplicate_step_id"]


@pytest.mark.parametrize(
    "steps",
    [
        (("r", "research_company"), ("g", "generate_report")),  # skips analysis
        (("a", "analyze_research"), ("r", "research_company")),  # wrong order
        (("r", "research_company"), ("r2", "research_company")),  # repeated
    ],
)
def test_incompatible_activity_sequences_are_rejected(steps):
    with pytest.raises(DefinitionValidationError) as exc_info:
        resolve_definition(definition(*steps))
    assert issue_codes(exc_info.value) == ["incompatible_steps"]


def test_all_issues_are_reported_together():
    with pytest.raises(DefinitionValidationError) as exc_info:
        resolve_definition(
            definition(
                ("x", "research_company"),
                ("x", "generate_report"),
                ("y", "nope"),
            )
        )
    assert sorted(issue_codes(exc_info.value)) == [
        "duplicate_step_id",
        "incompatible_steps",
        "unknown_activity",
    ]


@pytest.mark.parametrize(
    "payload",
    [
        {"steps": []},
        {
            "steps": [
                {"id": f"s{i}", "activity": "research_company"}
                for i in range(MAX_WORKFLOW_STEPS + 1)
            ]
        },
        {"steps": [{"id": "Bad Id", "activity": "research_company"}]},
        {"steps": [{"id": "s", "activity": "research_company", "code": "import os"}]},
        {"steps": [{"id": "s"}]},
        {"steps": "research_company"},
    ],
    ids=[
        "empty",
        "too-long",
        "bad-id",
        "extra-field",
        "missing-activity",
        "not-a-list",
    ],
)
def test_malformed_definitions_fail_schema_validation(payload):
    with pytest.raises(ValidationError):
        WorkflowDefinition.model_validate(payload)


def test_registry_is_read_only():
    with pytest.raises(TypeError):
        ACTIVITY_REGISTRY["evil"] = ACTIVITY_REGISTRY["research_company"]  # type: ignore[index]


def test_initial_input_is_validated_and_normalised():
    first = ACTIVITY_REGISTRY["research_company"]
    assert validate_initial_input(first, {"company_name": "  Acme Corp "}) == {
        "company_name": "Acme Corp"
    }


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"company_name": ""},
        {"company_name": "x" * 201},
        {"company_name": "A", "extra": 1},
        {"company_name": 42},
        ["Acme"],
    ],
    ids=["missing", "empty", "too-long", "extra-field", "wrong-type", "not-object"],
)
def test_incompatible_initial_inputs_are_rejected(payload):
    with pytest.raises(InputValidationError):
        validate_initial_input(ACTIVITY_REGISTRY["research_company"], payload)
