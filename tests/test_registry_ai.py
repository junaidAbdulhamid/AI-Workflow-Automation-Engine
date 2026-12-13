"""Unit tests: versioned activity registry, mapped definitions, snapshots and
execution-input validation for Module 1.3 (no I/O)."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import pytest
from temporalio import activity

from app.integrations import errors as ie
from app.integrations.settings import get_ai_settings
from app.registry import definitions as defs
from app.registry.activities import (
    ACTIVITY_REGISTRY,
    ACTIVITY_VERSIONS,
    get_activity,
    runtime_config_problems,
    worker_activities,
)
from app.registry.definitions import (
    SNAPSHOT_VERSION,
    DefinitionValidationError,
    InputValidationError,
    WorkflowDefinition,
    build_snapshot,
    resolve_definition,
    validate_execution_input,
)
from app.registry.policies import MAX_ATTEMPTS, MAX_START_TO_CLOSE
from app.workflows.dynamic_types import DefinitionSnapshot

from .conftest import RESEARCH_PIPELINE

EXAMPLE = json.loads(
    (
        Path(__file__).parent.parent / "examples" / "ai_research_workflow.json"
    ).read_text()
)


def example_definition() -> WorkflowDefinition:
    return WorkflowDefinition.model_validate(EXAMPLE["definition"])


def codes(definition: dict) -> list[tuple[str, str]]:
    with pytest.raises(DefinitionValidationError) as exc_info:
        resolve_definition(WorkflowDefinition.model_validate(definition))
    return [(i.loc, i.code) for i in exc_info.value.issues]


# ------------------------------------------------------------------ registry


def test_every_registered_activity_is_a_worker_activity_with_its_type_name():
    names = {
        activity._Definition.must_from_callable(f).name for f in worker_activities()
    }
    types = [a.activity_type for a in ACTIVITY_VERSIONS.values()]
    assert len(types) == len(set(types))  # no two entries share a type name
    assert names == set(types)


def test_registry_metadata_is_complete_and_bounded():
    for (name, version), act in ACTIVITY_VERSIONS.items():
        assert act.name == name and act.version == version
        # Bounds are owned by app/registry/policies.py since Module 2.1.
        assert 1 <= act.retry_max_attempts <= MAX_ATTEMPTS, name
        assert act.start_to_close <= MAX_START_TO_CLOSE, name
        # Provider-backed reads keep the tight 1.3 bounds, except the
        # resumable batch whose retries continue from checkpoints.
        if (
            act.role == "step"
            and act.category in ("llm", "rag", "tool", "agent")
            and act.name != "llm.summarize_batch"
        ):
            assert act.retry_max_attempts <= 3, name
            assert act.start_to_close.total_seconds() <= 180, name
        if act.category != "simulated":
            # 1.3 activities freeze their own non-retryable error list.
            assert act.non_retryable_errors is not None, name
            assert "InvalidStepInput" in act.non_retryable_errors
            assert "PayloadTooLargeError" in act.non_retryable_errors
        if act.side_effects == "read_external":
            assert act.permissions, f"{name} reaches the network without a permission"


@pytest.mark.parametrize(
    "name, error",
    [
        ("llm.summarize", ie.LLM_AUTH_ERROR),
        ("llm.generate_report", ie.LLM_QUOTA_EXCEEDED),
        ("rag.query", ie.RAG_AUTH_ERROR),
        ("tools.web_search", ie.SEARCH_AUTH_ERROR),
        ("agent.research", ie.AGENT_LIMIT_EXCEEDED),
        ("agent.research", ie.INTEGRATION_CONFIG_ERROR),
    ],
)
def test_auth_config_and_limit_errors_are_non_retryable(name, error):
    assert error in ACTIVITY_REGISTRY[name].non_retryable_errors


@pytest.mark.parametrize(
    "error",
    [ie.LLM_RATE_LIMITED, ie.LLM_TIMEOUT, ie.LLM_UNAVAILABLE, ie.RAG_UNAVAILABLE],
)
def test_transient_errors_stay_retryable(error):
    for act in ACTIVITY_VERSIONS.values():
        assert error not in (act.non_retryable_errors or ())


def test_version_lookup():
    assert get_activity("llm.summarize").activity_type == "llm.summarize.v1"
    assert get_activity("llm.summarize", 1) is get_activity("llm.summarize")
    assert get_activity("llm.summarize", 2) is None
    assert get_activity("research_company").activity_type == "dynamic.research_company"


def test_default_runtime_config_is_consistent():
    assert runtime_config_problems() == []


@pytest.mark.parametrize(
    "env, value, fragment",
    [
        ("LLM_TIMEOUT_SECONDS", "58", "LLM_TIMEOUT_SECONDS=58"),
        ("AGENT_TIMEOUT_SECONDS", "176", "AGENT_TIMEOUT_SECONDS=176"),
        ("LLM_PROVIDER", "openai", "requires OPENAI_API_KEY"),
        ("SEARCH_PROVIDER", "tavily", "requires TAVILY_API_KEY"),
    ],
)
def test_runtime_config_problems_are_reported(monkeypatch, env, value, fragment):
    monkeypatch.setenv(env, value)
    get_ai_settings.cache_clear()
    assert any(fragment in p for p in runtime_config_problems())


@pytest.mark.parametrize(
    "url, token, ok",
    [
        ("http://localhost:8000", "t", True),
        ("http://127.0.0.1:8000", "t", True),
        ("https://rag.internal.example", "t", True),
        ("http://rag.internal.example", "t", False),  # token in clear text
        ("http://rag.internal.example", "", True),  # no token to leak
        ("ftp://rag", "", False),
        ("https://user:pw@rag.example", "", False),
    ],
)
def test_rag_url_rules(monkeypatch, url, token, ok):
    monkeypatch.setenv("RAG_PROVIDER", "http")
    monkeypatch.setenv("RAG_SERVICE_URL", url)
    monkeypatch.setenv("RAG_SERVICE_TOKEN", token)
    get_ai_settings.cache_clear()
    assert (runtime_config_problems() == []) is ok


# ------------------------------------------------------- mapped definitions


def test_example_research_workflow_is_valid_and_snapshots_policies():
    snapshot = build_snapshot(
        workflow_id="wf", name="ai", version=1, definition=example_definition()
    )
    assert snapshot.snapshot_version == SNAPSHOT_VERSION
    assert set(snapshot.inputs) == {"company", "questions", "internal_question"}
    by_id = {s.id: s for s in snapshot.steps}
    assert [s.activity_type for s in snapshot.steps] == [
        "agent.research.v1",
        "rag.query.v1",
        "llm.generate_report.v1",
        "report.validate.v1",
    ]
    report = by_id["report"]
    assert report.category == "llm"
    assert report.input_mapping["findings"] == "$steps.research.findings"
    assert ie.LLM_AUTH_ERROR in report.non_retryable_error_types
    assert by_id["research"].retry_max_attempts == 2
    # The snapshot round-trips through its stored (JSONB) form unchanged.
    assert (
        DefinitionSnapshot.from_dict(
            json.loads(json.dumps(dataclasses.asdict(snapshot)))
        )
        == snapshot
    )


def test_snapshot_does_not_alias_the_definition():
    definition = example_definition()
    snapshot = build_snapshot(
        workflow_id="wf", name="ai", version=1, definition=definition
    )
    definition.steps[0].input["topic"] = "$input.other"
    assert snapshot.steps[0].input_mapping["topic"] == "$input.company"


def test_legacy_definition_snapshot_keeps_module_12_behaviour():
    snapshot = build_snapshot(
        workflow_id="wf",
        name="p",
        version=1,
        definition=WorkflowDefinition.model_validate(RESEARCH_PIPELINE),
    )
    for step in snapshot.steps:
        assert step.input_mapping is None
        assert step.non_retryable_error_types is None  # 1.2 constant applies
        assert step.retry_backoff_coefficient == 2.0
        assert step.activity_version == 1


def test_legacy_definitions_serialise_exactly_as_posted():
    definition = WorkflowDefinition.model_validate(RESEARCH_PIPELINE)
    assert definition.model_dump(mode="json") == RESEARCH_PIPELINE
    example = example_definition()
    assert WorkflowDefinition.model_validate(example.model_dump(mode="json")) == example


def test_mapping_can_mix_with_legacy_chaining():
    # Unmapped steps chain as in 1.2; a mapped step can reach back further.
    assert (
        len(
            resolve_definition(
                WorkflowDefinition.model_validate(
                    {
                        "steps": [
                            {"id": "research", "activity": "research_company"},
                            {"id": "analyze", "activity": "analyze_research"},
                            {
                                "id": "summary",
                                "activity": "llm.summarize",
                                "input": {
                                    "text": "$steps.research.industry",
                                    "max_words": 50,
                                },
                            },
                        ]
                    }
                )
            )
        )
        == 3
    )


def test_legacy_first_step_exposes_its_input_schema_as_dollar_input():
    resolve_definition(
        WorkflowDefinition.model_validate(
            {
                "steps": [
                    {"id": "research", "activity": "research_company"},
                    {
                        "id": "summary",
                        "activity": "llm.summarize",
                        "input": {"text": "$input.company_name"},
                    },
                ]
            }
        )
    )


def test_duplicate_step_ids_with_mappings():
    steps = [
        {"id": "a", "activity": "rag.query", "input": {"question": "q"}},
        {"id": "a", "activity": "rag.query", "input": {"question": "$steps.a.answer"}},
    ]
    assert ("steps[1].id", "duplicate_step_id") in codes({"steps": steps})


@pytest.mark.parametrize(
    "steps, expected",
    [
        (  # forward reference
            [
                {
                    "id": "a",
                    "activity": "rag.query",
                    "input": {"question": "$steps.b.answer"},
                },
                {"id": "b", "activity": "rag.query", "input": {"question": "q"}},
            ],
            ("steps[0].input.question", "reference_not_executed"),
        ),
        (  # self reference
            [
                {
                    "id": "a",
                    "activity": "rag.query",
                    "input": {"question": "$steps.a.answer"},
                }
            ],
            ("steps[0].input.question", "reference_not_executed"),
        ),
        (  # unknown step
            [
                {
                    "id": "a",
                    "activity": "rag.query",
                    "input": {"question": "$steps.zzz.answer"},
                }
            ],
            ("steps[0].input.question", "unknown_step"),
        ),
        (  # incompatible type
            [
                {"id": "a", "activity": "rag.query", "input": {"question": "q"}},
                {
                    "id": "b",
                    "activity": "rag.query",
                    "input": {"question": "$steps.a.citations"},
                },
            ],
            ("steps[1].input.question", "incompatible_type"),
        ),
        (  # missing required input field
            [{"id": "a", "activity": "llm.classify", "input": {"text": "t"}}],
            ("steps[0].input.labels", "missing_input_field"),
        ),
        (  # $input without declared inputs when step 1 is mapped
            [{"id": "a", "activity": "rag.query", "input": {"question": "$input.q"}}],
            ("steps[0].input.question", "undeclared_inputs"),
        ),
        (  # unknown version
            [
                {
                    "id": "a",
                    "activity": "rag.query",
                    "version": 9,
                    "input": {"question": "q"},
                }
            ],
            ("steps[0].version", "unknown_activity_version"),
        ),
        (  # unmapped step after an incompatible one
            [
                {"id": "a", "activity": "rag.query", "input": {"question": "q"}},
                {"id": "b", "activity": "llm.generate_report"},
            ],
            ("steps[1].activity", "incompatible_steps"),
        ),
    ],
    ids=[
        "forward-ref",
        "self-ref",
        "unknown-step",
        "incompatible-type",
        "missing-field",
        "undeclared-inputs",
        "unknown-version",
        "unmapped-chain",
    ],
)
def test_invalid_mapped_definitions(steps, expected):
    assert expected in codes({"steps": steps})


def test_declared_inputs_require_a_mapped_first_step():
    assert ("steps[0].input", "first_step_input_required") in codes(
        {
            "inputs": {"company": {"type": "string"}},
            "steps": [{"id": "r", "activity": "research_company"}],
        }
    )


def test_optional_declared_input_cannot_feed_required_field():
    assert ("steps[0].input.question", "incompatible_type") in codes(
        {
            "inputs": {"q": {"type": "string", "required": False}},
            "steps": [
                {"id": "a", "activity": "rag.query", "input": {"question": "$input.q"}}
            ],
        }
    )


def test_activities_with_external_side_effects_are_refused(monkeypatch):
    real = get_activity("rag.query")
    writer = dataclasses.replace(real, name="crm.update", side_effects="write_external")
    monkeypatch.setattr(
        defs,
        "get_activity",
        lambda name, version=None: (
            writer if name == "crm.update" else get_activity(name, version)
        ),
    )
    assert ("steps[0].activity", "side_effects_disabled") in codes(
        {
            "steps": [
                {"id": "a", "activity": "crm.update", "input": {"question": "q"}}
            ],
        }
    )


@pytest.mark.parametrize(
    "definition",
    [
        {"inputs": {}, "steps": [{"id": "a", "activity": "rag.query"}]},
        {
            "inputs": {"bad name": {"type": "string"}},
            "steps": [{"id": "a", "activity": "rag.query"}],
        },
        {
            "inputs": {"n": {"type": "integer", "max_length": 3}},
            "steps": [{"id": "a", "activity": "rag.query"}],
        },
        {
            "inputs": {"n": {"type": "python"}},
            "steps": [{"id": "a", "activity": "rag.query"}],
        },
        {"steps": [{"id": "a", "activity": "rag.query", "version": 0}]},
        {
            "steps": [
                {
                    "id": "a",
                    "activity": "rag.query",
                    "input": {"question": "x" * 20_000},
                }
            ]
        },
        {
            "steps": [
                {
                    "id": "a",
                    "activity": "rag.query",
                    "input": {f"f{i}": 1 for i in range(31)},
                }
            ]
        },
    ],
    ids=[
        "empty-inputs",
        "bad-input-name",
        "max-length-on-int",
        "unknown-type",
        "version-0",
        "mapping-too-large",
        "too-many-fields",
    ],
)
def test_malformed_ai_definitions_fail_schema_validation(definition):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        WorkflowDefinition.model_validate(definition)


# ------------------------------------------------------- execution input


def first_of(definition: WorkflowDefinition):
    return resolve_definition(definition)[0]


def test_declared_inputs_are_validated_and_normalised():
    definition = example_definition()
    normalised = validate_execution_input(
        definition,
        first_of(definition),
        {**EXAMPLE["example_input"], "company": " Acme "},
    )
    assert normalised["company"] == "Acme"


@pytest.mark.parametrize(
    "payload",
    [
        {"questions": [], "internal_question": "q"},  # missing company
        {"company": "A", "questions": [], "internal_question": "q", "extra": 1},
        {"company": "A\x00", "questions": [], "internal_question": "q"},
        {"company": "x" * 201, "questions": [], "internal_question": "q"},
        {"company": "A", "questions": "not-a-list", "internal_question": "q"},
        {"company": "A", "questions": ["q"] * 21, "internal_question": "q"},
    ],
    ids=["missing", "extra", "control-char", "too-long", "wrong-type", "too-many"],
)
def test_invalid_declared_inputs_are_rejected(payload):
    definition = example_definition()
    with pytest.raises(InputValidationError):
        validate_execution_input(definition, first_of(definition), payload)


def test_oversized_execution_input_is_rejected():
    definition = WorkflowDefinition.model_validate(RESEARCH_PIPELINE)
    with pytest.raises(InputValidationError) as exc_info:
        validate_execution_input(
            definition, first_of(definition), {"company_name": "x" * 70_000}
        )
    assert "too large" in exc_info.value.message


def test_workflow_without_inputs_takes_an_empty_object():
    definition = WorkflowDefinition.model_validate(
        {"steps": [{"id": "a", "activity": "rag.query", "input": {"question": "q"}}]}
    )
    assert validate_execution_input(definition, first_of(definition), {}) == {}
    with pytest.raises(InputValidationError):
        validate_execution_input(definition, first_of(definition), {"question": "q"})
