"""DynamicWorkflow with AI activities on a real Temporal dev server.

Providers are the deterministic mocks (see conftest), so these runs are free,
offline and reproducible. Failures are injected by replacing one activity
type with a stub that raises the error a real integration would raise.
"""

from __future__ import annotations

import dataclasses
import json
import uuid
from pathlib import Path

import pytest
from temporalio import activity
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from app.integrations import errors as ie
from app.registry.activities import worker_activities
from app.registry.definitions import (
    WorkflowDefinition,
    build_snapshot,
    resolve_definition,
    validate_execution_input,
)
from app.workflows.dynamic_types import (
    STEP_FAILED_ERROR,
    DefinitionSnapshot,
    DynamicWorkflowInput,
    DynamicWorkflowResult,
)
from app.workflows.dynamic_workflow import DynamicWorkflow
from app.workflows.mapping import INPUT_MAPPING_ERROR

EXAMPLE = json.loads(
    (
        Path(__file__).parent.parent / "examples" / "ai_research_workflow.json"
    ).read_text()
)


def example_snapshot(**step_overrides) -> tuple[DefinitionSnapshot, dict]:
    definition = WorkflowDefinition.model_validate(EXAMPLE["definition"])
    snapshot = build_snapshot(
        workflow_id="wf", name="ai", version=1, definition=definition
    )
    snapshot.steps = [dataclasses.replace(s, **step_overrides) for s in snapshot.steps]
    first = resolve_definition(definition)[0]
    return snapshot, validate_execution_input(
        definition, first, EXAMPLE["example_input"]
    )


def without(*function_names: str) -> list:
    return [a for a in worker_activities() if a.__name__ not in function_names]


async def run(env: WorkflowEnvironment, snapshot, payload, activities=None):
    task_queue = f"ai-{uuid.uuid4()}"
    workflow_id = f"ai-{uuid.uuid4()}"
    async with Worker(
        env.client,
        task_queue=task_queue,
        workflows=[DynamicWorkflow],
        activities=activities or worker_activities(),
    ):
        result = await env.client.execute_workflow(
            DynamicWorkflow.run,
            DynamicWorkflowInput(
                execution_id="exec", definition=snapshot, input=payload
            ),
            id=workflow_id,
            task_queue=task_queue,
            result_type=DynamicWorkflowResult,
        )
    return result, workflow_id


FAST_RETRY = {
    "retry_initial_interval_seconds": 0.05,
    "retry_maximum_interval_seconds": 0.1,
}


async def test_example_research_workflow_completes(local_env):
    snapshot, payload = example_snapshot()
    result, workflow_id = await run(local_env, snapshot, payload)

    steps = {s.step_id: s.output for s in result.steps}
    assert list(steps) == ["research", "knowledge", "report", "validate"]
    research, knowledge, report, verdict = steps.values()

    assert research["topic"] == "Acme Corp" and research["sufficient"]
    assert knowledge["citations"][0]["filename"] == "operations_handbook.pdf"
    # Mapping carried earlier outputs into the report step.
    cited = {c["id"] for c in report["citations"]}
    assert cited & {s["id"] for s in research["sources"]}
    assert "K1" in cited  # RAG provenance survived into the report
    k1 = next(c for c in report["citations"] if c["id"] == "K1")
    assert (k1["filename"], k1["page_number"], k1["chunk_id"]) == (
        "operations_handbook.pdf",
        4,
        11,
    )
    assert verdict["valid"] is True, verdict["issues"]
    assert result.output == verdict

    # History holds step payloads, never credentials or settings.
    history = await local_env.client.get_workflow_handle(workflow_id).fetch_history()
    raw = history.to_json()
    for forbidden in (
        "OPENAI_API_KEY",
        "TAVILY_API_KEY",
        "RAG_SERVICE_TOKEN",
        "Bearer",
        "sk-",
    ):
        assert forbidden not in raw

    replay = await Replayer(workflows=[DynamicWorkflow]).replay_workflow(
        history, raise_on_replay_failure=False
    )
    assert replay.replay_failure is None


async def test_runtime_mapping_failure_is_non_retryable_and_names_the_step(local_env):
    snapshot, payload = example_snapshot()
    # Bypass static validation, as a hand-crafted CLI start could.
    snapshot.steps[1].input_mapping = {"question": "$steps.research.not_a_field"}
    with pytest.raises(WorkflowFailureError) as exc_info:
        await run(local_env, snapshot, payload)

    cause = exc_info.value.cause
    assert isinstance(cause, ApplicationError)
    assert cause.type == INPUT_MAPPING_ERROR and cause.non_retryable
    assert "knowledge" in cause.message and "not_a_field" in cause.message
    details = cause.details[0]
    assert details["failed_step"] == "knowledge"
    assert [s["step_id"] for s in details["completed_steps"]] == ["research"]


@pytest.mark.parametrize(
    "error_type, expected_attempts",
    [
        (ie.LLM_AUTH_ERROR, 1),  # frozen non-retryable list stops retries
        (ie.LLM_QUOTA_EXCEEDED, 1),
        (ie.LLM_RATE_LIMITED, 3),  # transient: bounded retries
        (ie.LLM_UNAVAILABLE, 3),
    ],
)
async def test_llm_failures_follow_the_snapshot_retry_policy(
    local_env, error_type, expected_attempts
):
    attempts: list[int] = []

    # Raised *without* non_retryable=True: only the snapshot's frozen
    # non_retryable_error_types decide whether Temporal retries.
    @activity.defn(name="llm.generate_report.v1")
    async def failing_report(payload: dict) -> dict:
        attempts.append(activity.info().attempt)
        raise ApplicationError("provider said no", type=error_type)

    snapshot, payload = example_snapshot(**FAST_RETRY)
    with pytest.raises(WorkflowFailureError) as exc_info:
        await run(
            local_env,
            snapshot,
            payload,
            [*without("generate_report_activity"), failing_report],
        )

    assert attempts == list(range(1, expected_attempts + 1))
    cause = exc_info.value.cause
    assert cause.type == STEP_FAILED_ERROR
    assert cause.details[0]["failed_step"] == "report"
    assert [s["step_id"] for s in cause.details[0]["completed_steps"]] == [
        "research",
        "knowledge",
    ]


async def test_rag_service_outage_fails_after_bounded_retries(local_env):
    attempts: list[int] = []

    @activity.defn(name="rag.query.v1")
    async def rag_down(payload: dict) -> dict:
        attempts.append(activity.info().attempt)
        raise ApplicationError("RAG service error (HTTP 503)", type=ie.RAG_UNAVAILABLE)

    snapshot, payload = example_snapshot(**FAST_RETRY)
    with pytest.raises(WorkflowFailureError) as exc_info:
        await run(
            local_env, snapshot, payload, [*without("rag_query_activity"), rag_down]
        )
    assert attempts == [1, 2, 3]
    assert "HTTP 503" in exc_info.value.cause.message


async def test_transient_failure_recovers_on_retry(local_env):
    attempts: list[int] = []
    from app.activities.retrieval import rag_query_activity as real

    @activity.defn(name="rag.query.v1")
    async def flaky_rag(payload: dict) -> dict:
        attempts.append(activity.info().attempt)
        if activity.info().attempt == 1:
            raise ApplicationError("timed out", type=ie.RAG_TIMEOUT)
        return await real(payload)

    snapshot, payload = example_snapshot(**FAST_RETRY)
    result, _ = await run(
        local_env, snapshot, payload, [*without("rag_query_activity"), flaky_rag]
    )
    assert attempts == [1, 2]
    assert result.output["valid"] is True


async def test_mixed_legacy_and_mapped_workflow(local_env):
    definition = WorkflowDefinition.model_validate(
        {
            "steps": [
                {"id": "research", "activity": "research_company"},
                {"id": "analyze", "activity": "analyze_research"},
                {
                    "id": "summary",
                    "activity": "llm.summarize",
                    "input": {
                        "text": "$steps.analyze.profile.key_facts.0",
                        "focus": "$input.company_name",
                        "max_words": 30,
                    },
                },
            ]
        }
    )
    snapshot = build_snapshot(
        workflow_id="wf", name="mixed", version=1, definition=definition
    )
    result, _ = await run(local_env, snapshot, {"company_name": "Acme Corp"})
    assert result.steps[1].output["profile"] == result.steps[0].output
    assert result.output["summary"].startswith("Leading supplier")
