"""Module 2.1 unit tests (no I/O): retry/timeout policies, error
classification, retry-amplification guards, compensation definitions and
snapshot compatibility."""

from __future__ import annotations

import base64
import builtins
import dataclasses
import json
from datetime import timedelta
from pathlib import Path

import httpx
import pytest
from sqlalchemy.exc import OperationalError
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    RetryState,
    TimeoutError,
    TimeoutType,
)

from app.activities.common import raise_for_unexpected
from app.integrations import errors as ie
from app.integrations.rag import _parse_response
from app.integrations.settings import get_ai_settings
from app.registry import errors as catalog
from app.registry.activities import (
    _ACTIVITIES,
    ACTIVITY_REGISTRY,
    ACTIVITY_VERSIONS,
    get_activity,
    registry_problems,
    runtime_config_problems,
    side_effects_allowed,
)
from app.registry.definitions import (
    SNAPSHOT_VERSION,
    DefinitionValidationError,
    WorkflowDefinition,
    build_snapshot,
)
from app.registry.policies import (
    RETRY_STANDARD,
    TIMEOUT_SIM_STEP,
    RetryPolicySpec,
    TimeoutPolicySpec,
    policy_problems,
)
from app.workflows import dynamic_workflow as dw
from app.workflows.dynamic_types import (
    CANCEL_WAIT,
    DefinitionSnapshot,
    StepSnapshot,
)

FIXTURES = Path(__file__).parent / "fixtures"
BuiltinTimeoutError = builtins.TimeoutError  # shadowed by Temporal's below


# ------------------------------------------------------------- policies


def test_registry_is_valid():
    assert registry_problems(_ACTIVITIES) == []
    assert runtime_config_problems() == []


def test_every_activity_has_versioned_bounded_policies():
    for act in ACTIVITY_VERSIONS.values():
        assert "@v" in act.retry.policy_id and "@v" in act.timeouts.policy_id
        assert 1 <= act.retry_max_attempts <= 6, act.name  # never unlimited
        assert act.schedule_to_close is not None, act.name  # total budget
        assert act.schedule_to_close >= act.start_to_close
        if act.heartbeat is not None:
            assert act.heartbeat < act.start_to_close


def test_v1_policies_reproduce_module_13_values():
    """Policy objects replaced flat fields without changing any value."""
    research = ACTIVITY_REGISTRY["research_company"]
    assert (research.start_to_close, research.heartbeat) == (
        timedelta(seconds=30),
        timedelta(seconds=5),
    )
    assert (research.retry_max_attempts, research.retry_initial_interval) == (
        3,
        timedelta(seconds=1),
    )
    agent = ACTIVITY_REGISTRY["agent.research"]
    assert (agent.retry_max_attempts, agent.start_to_close) == (
        2,
        timedelta(seconds=180),
    )
    assert ACTIVITY_REGISTRY["llm.summarize"].retry_maximum_interval == timedelta(
        seconds=30
    )


@pytest.mark.parametrize(
    "retry, timeouts, fragment",
    [
        (dataclasses.replace(RETRY_STANDARD, maximum_attempts=0), None, "1-6"),
        (dataclasses.replace(RETRY_STANDARD, maximum_attempts=50), None, "1-6"),
        (
            dataclasses.replace(
                RETRY_STANDARD, maximum_interval=timedelta(seconds=0.5)
            ),
            None,
            ">= initial_interval",
        ),
        (dataclasses.replace(RETRY_STANDARD, backoff_coefficient=0.5), None, ">= 1"),
        (
            None,
            dataclasses.replace(TIMEOUT_SIM_STEP, heartbeat=timedelta(seconds=15)),
            "heartbeat",
        ),
        (
            None,
            dataclasses.replace(
                TIMEOUT_SIM_STEP, schedule_to_close=timedelta(seconds=5)
            ),
            "schedule_to_close must be >= start_to_close",
        ),
        (
            None,
            dataclasses.replace(
                TIMEOUT_SIM_STEP, schedule_to_close=timedelta(seconds=15)
            ),
            "no room for a single retry",
        ),
        (
            None,
            dataclasses.replace(TIMEOUT_SIM_STEP, schedule_to_start=timedelta(0)),
            "schedule_to_start",
        ),
    ],
)
def test_policy_invariants_are_enforced(retry, timeouts, fragment):
    problems = policy_problems(retry or RETRY_STANDARD, timeouts or TIMEOUT_SIM_STEP)
    assert any(fragment in p for p in problems), problems


def test_worst_case_backoff_is_bounded_by_maximum_interval():
    spec = RetryPolicySpec("x", 1, timedelta(seconds=1), timedelta(seconds=3), 5)
    # 1 + 2 + 3 + 3 (capped)
    assert spec.worst_case_backoff() == timedelta(seconds=9)


def test_invalid_registry_entries_are_reported():
    real = ACTIVITY_REGISTRY["records.save_report"]
    bad = (
        dataclasses.replace(real, non_retryable_errors=(ie.LLM_RATE_LIMITED,)),
        dataclasses.replace(real, name="x", compensations=(("nope", 1),)),
        dataclasses.replace(real, name="y", idempotency="none"),
        dataclasses.replace(
            real,
            name="z",
            timeouts=TimeoutPolicySpec("t", 1, timedelta(seconds=5), None, None),
            retry=dataclasses.replace(RETRY_STANDARD, maximum_attempts=0),
        ),
    )
    problems = " | ".join(registry_problems(bad))
    assert "retryable LLMRateLimited frozen as non-retryable" in problems
    assert "compensation ('nope', 1) is not registered" in problems
    assert "writes need ledger or provider-key idempotency" in problems
    assert "maximum_attempts" in problems


# -------------------------------------------------------- classification


def test_every_frozen_error_is_catalogued_and_non_retryable():
    for act in ACTIVITY_VERSIONS.values():
        for error_type in act.non_retryable_errors or ():
            spec = catalog.ERROR_CATALOG[error_type]
            assert spec.retryable is False, (act.name, error_type)


@pytest.mark.parametrize("category", ["transient", "timeout", "rate_limited"])
def test_transient_classes_are_never_frozen(category):
    transient = set(catalog.of_category(category, among=catalog.ERROR_CATALOG))
    assert transient
    for act in ACTIVITY_VERSIONS.values():
        assert not transient & set(act.non_retryable_errors or ()), act.name


@pytest.mark.parametrize(
    "rate_limited, quota",
    [
        (ie.LLM_RATE_LIMITED, ie.LLM_QUOTA_EXCEEDED),
        (ie.RAG_RATE_LIMITED, ie.RAG_QUOTA_EXCEEDED),
        (ie.SEARCH_RATE_LIMITED, ie.SEARCH_QUOTA_EXCEEDED),
        (ie.NOTIFY_RATE_LIMITED, ie.NOTIFY_QUOTA_EXCEEDED),
    ],
)
def test_rate_limits_and_exhausted_quotas_are_distinct(rate_limited, quota):
    assert catalog.ERROR_CATALOG[rate_limited] == catalog.ErrorSpec(
        "rate_limited", True
    )
    assert catalog.ERROR_CATALOG[quota] == catalog.ErrorSpec("quota_exhausted", False)


@pytest.mark.parametrize(
    "error, category",
    [
        (ie.LLM_AUTH_ERROR, "auth"),
        (ie.UNSUPPORTED_OPERATION, "unsupported"),
        (ie.LLM_REQUEST_ERROR, "invalid_input"),
        ("InvalidStepInput", "invalid_input"),
        (ie.TRANSIENT_SERVICE_ERROR, "transient"),
        (ie.OPERATION_OUTCOME_UNKNOWN, "ambiguous"),
    ],
)
def test_error_categories(error, category):
    assert catalog.ERROR_CATALOG[error].category == category


def test_non_retryable_helper_refuses_retryable_and_unknown_types():
    with pytest.raises(ValueError, match="retryable"):
        catalog.non_retryable(ie.LLM_TIMEOUT)
    with pytest.raises(ValueError, match="catalog"):
        catalog.non_retryable("MadeUpError")


@pytest.mark.parametrize(
    "status, error_type, retryable",
    [
        (402, ie.RAG_QUOTA_EXCEEDED, False),  # billing quota
        (429, ie.RAG_RATE_LIMITED, True),  # temporary throttling
        (503, ie.RAG_UNAVAILABLE, True),
        (401, ie.RAG_AUTH_ERROR, False),
        (422, ie.RAG_REQUEST_ERROR, False),
    ],
)
def test_rag_http_status_classification(status, error_type, retryable):
    with pytest.raises(ie.IntegrationError) as exc_info:
        _parse_response("q", httpx.Response(status, json={}))
    assert (exc_info.value.error_type, exc_info.value.retryable) == (
        error_type,
        retryable,
    )


@pytest.mark.parametrize(
    "exc",
    [
        ConnectionResetError("reset"),
        BuiltinTimeoutError("slow"),
        OperationalError("SELECT 1", {}, Exception("server closed the connection")),
    ],
)
def test_network_and_database_hiccups_become_transient(exc):
    with pytest.raises(ApplicationError) as exc_info:
        raise_for_unexpected(exc, "op")
    assert exc_info.value.type == ie.TRANSIENT_SERVICE_ERROR
    assert not exc_info.value.non_retryable


def test_unknown_exceptions_pass_through_unchanged():
    err = ValueError("bug")
    with pytest.raises(ValueError):
        raise_for_unexpected(err, "op")


# ----------------------------------------------------- amplification


def test_langgraph_nodes_have_no_retry_policy():
    """Temporal is the only retry layer: no node-level LangGraph retries."""
    from app.agents.research_agent import AgentLimits, ResearchAgent
    from app.integrations.llm import MockLLMProvider
    from app.tools.registry import ToolDeps, ToolExecutor

    agent = ResearchAgent(
        MockLLMProvider(),
        ToolExecutor(
            ToolDeps(search_max_results=3),
            allowed=frozenset({"company_lookup"}),
            max_calls=3,
        ),
        AgentLimits(),
    )
    graph = agent._graph
    assert not graph.retry_policy
    assert all(spec.retry_policy is None for spec in graph.builder.nodes.values())


def test_http_clients_do_not_retry():
    from app.integrations.llm import OpenAIProvider
    from app.integrations.settings import AISettings

    client = OpenAIProvider(
        AISettings(openai_api_key="sk-test", _env_file=None)
    )._client()
    assert client.max_retries == 0


def test_notify_timeout_must_fit_inside_the_activity_timeout(monkeypatch):
    monkeypatch.setenv("NOTIFY_TIMEOUT_SECONDS", "26")  # notify stc 30s - 5s
    get_ai_settings.cache_clear()
    problems = runtime_config_problems()
    assert any("NOTIFY_TIMEOUT_SECONDS=26" in p for p in problems), problems


def test_agent_timeout_must_leave_room_for_an_llm_call(monkeypatch):
    monkeypatch.setenv("AGENT_TIMEOUT_SECONDS", "40")
    get_ai_settings.cache_clear()
    assert any(
        "LLM_TIMEOUT_SECONDS must be < AGENT_TIMEOUT_SECONDS" in p
        for p in runtime_config_problems()
    )


# -------------------------------------------------- definitions & saga

SAGA_DEFINITION = {
    "inputs": {
        "text": {"type": "string", "max_length": 5000},
        "title": {"type": "string", "max_length": 200},
        "recipient": {"type": "string", "max_length": 254},
    },
    "steps": [
        {
            "id": "summary",
            "activity": "llm.summarize",
            "input": {"text": "$input.text", "max_words": 30},
        },
        {
            "id": "save",
            "activity": "records.save_report",
            "input": {"title": "$input.title", "body": "$steps.summary.summary"},
            "compensation": {"activity": "records.delete_report"},
        },
        {
            "id": "notify",
            "activity": "notify.send_email",
            "input": {
                "to": "$input.recipient",
                "subject": "$input.title",
                "body": "$steps.summary.summary",
            },
            "compensation": {"activity": "notify.send_correction", "version": 1},
        },
    ],
}


def codes(definition: dict) -> list[tuple[str, str]]:
    with pytest.raises(DefinitionValidationError) as exc_info:
        build_snapshot(
            workflow_id="wf",
            name="n",
            version=1,
            definition=WorkflowDefinition.model_validate(definition),
        )
    return [(i.loc, i.code) for i in exc_info.value.issues]


def saga_snapshot() -> DefinitionSnapshot:
    return build_snapshot(
        workflow_id="wf",
        name="saga",
        version=1,
        definition=WorkflowDefinition.model_validate(SAGA_DEFINITION),
    )


def test_saga_definition_snapshots_policies_and_compensations():
    snapshot = saga_snapshot()
    assert snapshot.snapshot_version == SNAPSHOT_VERSION == 3
    summary, save, notify = snapshot.steps
    assert summary.compensation is None
    assert summary.retry_policy_id == "provider@v1"
    assert summary.timeout_policy_id == "llm@v1"
    assert summary.schedule_to_close_seconds == 240
    assert summary.cancellation == CANCEL_WAIT  # it heartbeats
    # No heartbeat, but in a Saga every step is awaited to its final outcome
    # on cancellation, so compensations never overlap a running step.
    assert save.cancellation == CANCEL_WAIT
    assert save.side_effects == "write_internal"
    assert save.compensation.activity_type == "records.delete_report.v1"
    assert save.compensation.retry_policy_id == "compensation@v1"
    assert save.compensation.retry_max_attempts == 6
    assert notify.schedule_to_start_seconds == 120
    assert notify.compensation.activity == "notify.send_correction"
    assert "InvalidStepInput" in notify.no_effect_error_types
    # Round-trips through its JSONB form, nested compensation included.
    stored = json.loads(json.dumps(dataclasses.asdict(snapshot)))
    assert DefinitionSnapshot.from_dict(stored) == snapshot


def test_definition_serialises_compensation_and_omits_it_when_unset():
    parsed = WorkflowDefinition.model_validate(SAGA_DEFINITION)
    dumped = parsed.model_dump(mode="json")
    assert dumped["steps"][0] == SAGA_DEFINITION["steps"][0]  # no new keys
    assert dumped["steps"][1]["compensation"] == {"activity": "records.delete_report"}


def test_compensation_must_be_registered_for_the_activity():
    definition = json.loads(json.dumps(SAGA_DEFINITION))
    definition["steps"][1]["compensation"] = {"activity": "notify.send_correction"}
    assert ("steps[1].compensation.activity", "compensation_not_registered") in codes(
        definition
    )


def test_unknown_compensation_is_rejected():
    definition = json.loads(json.dumps(SAGA_DEFINITION))
    definition["steps"][1]["compensation"] = {"activity": "os.system"}
    assert ("steps[1].compensation.activity", "unknown_compensation") in codes(
        definition
    )


def test_compensation_activities_cannot_be_steps():
    assert ("steps[0].activity", "compensation_only_activity") in codes(
        {"steps": [{"id": "a", "activity": "records.delete_report", "input": {}}]}
    )


def test_steps_without_a_registered_compensation_cannot_declare_one():
    definition = {
        "steps": [
            {
                "id": "a",
                "activity": "research_company",
                "compensation": {"activity": "records.delete_report"},
            }
        ]
    }
    assert ("steps[0].compensation.activity", "compensation_not_registered") in codes(
        definition
    )


def test_mock_only_idempotent_external_writes_are_allowed():
    notify = get_activity("notify.send_email")
    assert notify.side_effects == "write_external"
    assert side_effects_allowed(notify)
    # Without the provider key or with a real provider: still refused.
    assert not side_effects_allowed(dataclasses.replace(notify, mock_only=False))
    assert not side_effects_allowed(dataclasses.replace(notify, idempotency="ledger"))


# ------------------------------------------------- workflow-side helpers


def _activity_error(cause: BaseException) -> ActivityError:
    err = ActivityError(
        "activity failed",
        scheduled_event_id=1,
        started_event_id=2,
        identity="w",
        activity_type="t",
        activity_id="a",
        retry_state=RetryState.NON_RETRYABLE_FAILURE,
    )
    err.__cause__ = cause
    return err


def _step(**overrides) -> StepSnapshot:
    return dataclasses.replace(saga_snapshot().steps[1], **overrides)


@pytest.mark.parametrize(
    "cause, no_effect",
    [
        (ApplicationError("bad", type="InvalidStepInput"), True),
        (ApplicationError("dup", type=ie.IDEMPOTENCY_CONFLICT), True),
        (ApplicationError("boom", type=ie.TRANSIENT_SERVICE_ERROR), False),
        (ApplicationError("?", type=ie.OPERATION_OUTCOME_UNKNOWN), False),
        (
            TimeoutError(
                "queued", type=TimeoutType.SCHEDULE_TO_START, last_heartbeat_details=[]
            ),
            True,
        ),
        (
            TimeoutError(
                "slow", type=TimeoutType.START_TO_CLOSE, last_heartbeat_details=[]
            ),
            False,
        ),
    ],
)
def test_failures_that_prove_no_effect(cause, no_effect):
    assert dw._had_no_effect(_activity_error(cause), _step()) is no_effect


def test_schedule_to_close_timeout_wrapping_last_error_is_ambiguous():
    timeout = TimeoutError(
        "budget", type=TimeoutType.SCHEDULE_TO_CLOSE, last_heartbeat_details=[]
    )
    timeout.__cause__ = ApplicationError("x", type="InvalidStepInput")
    err = _activity_error(timeout)
    assert dw._had_no_effect(err, _step()) is False
    assert dw._error_type(err) == "Timeout.SCHEDULE_TO_CLOSE"


def _recorded_snapshot(fixture: str) -> dict:
    events = json.loads((FIXTURES / fixture).read_text())["events"]
    payload = events[0]["workflowExecutionStartedEventAttributes"]["input"]
    return json.loads(base64.b64decode(payload["payloads"][0]["data"]))["definition"]


@pytest.mark.parametrize(
    "fixture",
    ["dynamic_workflow_v1_history.json", "dynamic_workflow_v13_ai_history.json"],
)
def test_pre_21_snapshots_produce_unchanged_activity_options(fixture):
    snapshot = DefinitionSnapshot.from_dict(_recorded_snapshot(fixture))
    for step in snapshot.steps:
        assert step.compensation is None and step.schedule_to_close_seconds is None
        options = dw._activity_options(step)
        assert set(options) == {
            "start_to_close_timeout",
            "heartbeat_timeout",
            "retry_policy",
        }


def test_validation_failure_details_survive_serialisation():
    """Regression: a validator's ValueError in ``ctx`` made the failure
    unserialisable, so Temporal replaced the non-retryable InvalidStepInput
    with a generic, *retryable* error. Details must be plain JSON."""
    from temporalio.testing import ActivityEnvironment

    from app.activities.common import parse_step_input
    from app.activities.saga_schemas import SendEmailInput

    def parse() -> None:
        parse_step_input(
            SendEmailInput, {"to": "nope", "subject": "s", "body": "b\x00"}
        )

    with pytest.raises(ApplicationError) as exc_info:
        ActivityEnvironment().run(parse)
    assert exc_info.value.type == "InvalidStepInput"
    assert exc_info.value.non_retryable
    json.dumps(exc_info.value.details)  # raises if anything is not JSON
