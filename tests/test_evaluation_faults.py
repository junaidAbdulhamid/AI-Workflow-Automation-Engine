"""Faults only exist in this test module. Temporal drives their retries."""

import socket

import pytest
from temporalio import activity

from app.activities import persistence
from app.db.session import create_engine
from app.integrations import errors, factory
from app.integrations.llm import MockLLMProvider
from app.workflows.dynamic_types import DynamicWorkflowResult
from app.workflows.dynamic_workflow import _error_type
from tests.test_failure_recovery_workflow import (
    SINGLE_SUMMARY,
    run,
    snapshot_of,
)


@pytest.mark.parametrize(
    "fault",
    [
        "rate_limit",
        "timeout",
        "invalid_credentials",
        "invalid_agent_output",
        "database_offline",
    ],
)
async def test_injected_failure(fault, local_env, monkeypatch):
    attempts = []
    if fault == "database_offline":
        # Hold a bound, non-listening port. This fails a real connection without
        # disrupting PostgreSQL for other tests or the developer.
        with socket.socket() as endpoint:
            endpoint.bind(("127.0.0.1", 0))
            port = endpoint.getsockname()[1]
            engine = create_engine(
                f"postgresql+asyncpg://local:local@127.0.0.1:{port}/local"
            )
            persistence.configure(engine)
            definition = {
                "steps": [
                    {
                        "id": "save",
                        "activity": "records.save_report",
                        "input": {"title": "Fault test", "body": "Synthetic"},
                    }
                ]
            }
            try:
                result, handle = await run(
                    local_env, snapshot_of(definition, retry_max_attempts=2), {}
                )
            finally:
                persistence.configure(None)
                await engine.dispose()
        assert _error_type(result) == errors.TRANSIENT_SERVICE_ERROR
        history = await handle.fetch_history()
        assert any(
            e.activity_task_started_event_attributes.attempt == 2
            for e in history.events
        )
        return

    transient = {
        "rate_limit": errors.LLM_RATE_LIMITED,
        "timeout": errors.LLM_TIMEOUT,
    }
    task = "agent.plan" if fault == "invalid_agent_output" else "summarize"

    def provider():
        attempt = activity.info().attempt
        attempts.append(attempt)
        if fault == "invalid_agent_output":
            return MockLLMProvider(overrides={task: lambda _: {"queries": 42}})
        if fault == "invalid_credentials" or attempt == 1:
            error = transient.get(fault, errors.LLM_AUTH_ERROR)
            return MockLLMProvider(
                failures={
                    task: errors.IntegrationError(
                        error, "Test-only fault", retryable=fault in transient
                    )
                }
            )
        return MockLLMProvider()

    monkeypatch.setattr(factory, "build_llm_provider", provider)
    definition = (
        SINGLE_SUMMARY
        if task == "summarize"
        else {
            "steps": [
                {
                    "id": "research",
                    "activity": "agent.research",
                    "input": {"topic": "Acme", "use_web": False, "use_rag": False},
                }
            ],
        }
    )
    result, _ = await run(local_env, snapshot_of(definition, retry_max_attempts=2), {})
    if fault in transient:
        assert isinstance(result, DynamicWorkflowResult)
        assert attempts == [1, 2]
    else:
        expected_type = (
            errors.LLM_AUTH_ERROR
            if fault == "invalid_credentials"
            else errors.LLM_OUTPUT_INVALID
        )
        assert _error_type(result) == expected_type
        assert attempts == ([1] if fault == "invalid_credentials" else [1, 2])


async def test_cancellation_during_parallel_attempts(local_env, activity_db):
    import asyncio
    import uuid

    from temporalio.client import WorkflowFailureError
    from temporalio.worker import Worker

    from app.db.models import SavedReport
    from app.temporal.worker import WORKFLOWS
    from app.workflows.graph_types import GraphWorkflowInput
    from app.workflows.graph_workflow import GraphWorkflow
    from tests.test_failure_recovery_workflow import count, replacing
    from tests.test_graph_workflow import (
        Probe,
        apply_fast,
        graph,
        save,
        search,
        search_stub,
    )

    probe = Probe()
    snapshot = graph(
        [
            save("save_a"),
            search("east", depends_on=["save_a"]),
            search("west", depends_on=["save_a"]),
            search("merge", depends_on=["east", "west"]),
        ],
        max_concurrency=2,
    )
    apply_fast(snapshot, heartbeat_seconds=1)
    identity = str(uuid.uuid4())
    async with Worker(
        local_env.client,
        task_queue=identity,
        workflows=WORKFLOWS,
        activities=replacing(search_stub(probe, {"east": 30, "west": 30})),
    ):
        handle = await local_env.client.start_workflow(
            GraphWorkflow.run,
            GraphWorkflowInput(identity, snapshot, {}),
            id=identity,
            task_queue=identity,
        )
        async with asyncio.timeout(8):
            while not all(("start", node) in probe.events for node in ("east", "west")):
                await asyncio.sleep(0.05)
        await handle.cancel()
        with pytest.raises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), 15)
        state = await handle.query(GraphWorkflow.graph)
    assert all(("cancelled", node) in probe.events for node in ("east", "west"))
    assert ("start", "merge") not in probe.events
    assert state["compensation"]["status"] == "COMPENSATED"
    assert await count(activity_db, SavedReport) == 0
