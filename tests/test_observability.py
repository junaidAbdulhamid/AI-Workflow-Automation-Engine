"""Telemetry safety, history reduction, and bounded benchmark smoke tests."""

import json
import logging
import uuid

import pytest
from temporalio.client import Client
from temporalio.worker import Replayer

from app.observability.history import inspect_history, union_seconds
from app.observability.runtime import JsonFormatter, correlation
from benchmarks.temporal_throughput import benchmark, percentiles
from evaluation.scoring import compare, semantic_score


def test_json_log_uses_metadata_without_freeform_payload():
    secret = "private-document-fixture"
    mark = correlation.set({"temporal_run_id": "run", "activity_attempt": 2})
    try:
        record = logging.LogRecord(
            "workflow.test", logging.ERROR, __file__, 1, secret, (), None
        )
        output = JsonFormatter().format(record)
    finally:
        correlation.reset(mark)
    assert secret not in output
    assert json.loads(output)["activity_attempt"] == 2


def test_history_union_and_percentiles():
    assert union_seconds([(1, 2), (1.5, 3), (4, 5)]) == 3
    assert percentiles([1, 5, 9]) == {"p50": 5, "p95": 9, "p99": 9}
    assert percentiles([])["p95"] is None
    assert inspect_history([], set())["activities"] == []


def test_semantic_comparison_distinguishes_small_samples_and_safety_failures():
    assert (
        semantic_score(
            {"summary": "Acme", "findings": ["fact [a]"], "sources": [{"id": "b"}]},
            {"required_terms": ["Acme"], "check_citations": True},
        )
        == 0.5
    )

    def report(score, passed=True):
        return {
            "version": "example",
            "dataset_sha256": "same",
            "cases": [
                {"id": f"case-{i}", "task_success": passed, "semantic_score": score}
                for i in range(12)
            ],
        }

    assert compare(report(1), report(1), max_drop=0.05, min_pairs=12)["passed"]
    assert (
        compare(report(0.5), report(1), max_drop=0.05, min_pairs=12)["semantic_verdict"]
        == "regression"
    )
    assert (
        compare(report(1), report(1), max_drop=0.05, min_pairs=15)["semantic_verdict"]
        == "insufficient_pairs"
    )
    assert not compare(report(1, False), report(1), max_drop=0.05, min_pairs=12)[
        "passed"
    ]


async def test_temporal_throughput_smoke(local_env):
    result = await benchmark(
        local_env.client, runs=6, concurrency=3, slots=2, delay_ms=5
    )
    assert result["completed"] == 6
    assert result["provider_calls"] == 0
    assert result["error_rate"] == 0
    assert 1 <= result["peak_active_activities"] <= 2
    assert result["latency_ms"]["workflow"]["p99"] >= 0


async def test_temporal_trace_propagates_and_replay_does_not_export(local_env):
    pytest.importorskip("opentelemetry.sdk")
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )
    from temporalio.contrib.opentelemetry import TracingInterceptor

    from app.models import ResearchInput
    from app.observability.privacy import PayloadFreeExporter
    from app.temporal.worker import build_worker
    from app.workflows.research_workflow import ResearchWorkflow

    sink = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(PayloadFreeExporter(sink)))
    tracer = provider.get_tracer("test")
    interceptor = TracingInterceptor(tracer)
    client = await Client.connect(
        local_env.client.service_client.config.target_host,
        namespace=local_env.client.namespace,
        interceptors=[interceptor],
    )
    queue = f"telemetry-{uuid.uuid4()}"
    async with build_worker(client, queue):
        with tracer.start_as_current_span("evaluation.test") as root:
            root.set_attribute("private.prompt", "sensitive-fixture")
            handle = await client.start_workflow(
                ResearchWorkflow.run,
                ResearchInput(company_name="Acme Corp"),
                id=queue,
                task_queue=queue,
            )
            await handle.result()
    spans = sink.get_finished_spans()
    assert any("RunActivity" in span.name for span in spans)
    assert {span.context.trace_id for span in spans} == {
        root.get_span_context().trace_id
    }
    assert all(
        "private.prompt" not in span.attributes and not span.events for span in spans
    )
    history = await handle.fetch_history()
    before = len(spans)
    await Replayer(
        workflows=[ResearchWorkflow], interceptors=[interceptor]
    ).replay_workflow(history)
    assert len(sink.get_finished_spans()) == before


async def test_closed_run_observer_deduplicates_history(
    local_env, db, monkeypatch, tmp_path
):
    import asyncio
    import sqlite3

    from app.db.session import create_session_factory
    from scripts import observe_closed_workflows as observer

    baseline = await benchmark(
        local_env.client, runs=1, concurrency=1, slots=1, delay_ms=1
    )
    assert baseline["completed"] == 1
    seen = []
    monkeypatch.setattr(observer, "publish_run", lambda **record: seen.append(record))
    connection = sqlite3.connect(tmp_path / "observer.sqlite")
    connection.execute(
        "CREATE TABLE observed (run_id TEXT PRIMARY KEY, closed_at REAL NOT NULL)"
    )
    try:
        async with asyncio.timeout(15):
            while (
                await observer.collect(
                    local_env.client, create_session_factory(db), connection, 60
                )
                == 0
            ):
                await asyncio.sleep(0.2)
        before = len(seen)
        await observer.collect(
            local_env.client, create_session_factory(db), connection, 60
        )
        assert before >= 1
        assert len(seen) == before
        assert any(entry["history"]["activities"] for entry in seen)
    finally:
        connection.close()


async def test_attempt_metrics_are_bounded(local_env, monkeypatch):
    pytest.importorskip("opentelemetry.sdk")
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    from app.models import ResearchInput
    from app.observability import runtime
    from app.temporal.worker import build_worker
    from app.workflows.research_workflow import ResearchWorkflow

    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    meter = provider.get_meter("test")
    instruments = {}

    def instrument(kind, name, unit):
        if name not in instruments:
            instruments[name] = getattr(meter, f"create_{kind}")(name, unit=unit)
        return instruments[name]

    monkeypatch.setattr(runtime, "instrument", instrument)
    monkeypatch.setenv("WORKFLOW_TELEMETRY", "true")
    queue = f"private-queue-{uuid.uuid4()}"
    async with build_worker(local_env.client, queue):
        handle = await local_env.client.start_workflow(
            ResearchWorkflow.run,
            ResearchInput(company_name="Acme Corp"),
            id=queue,
            task_queue=queue,
        )
        await handle.result()
    data = reader.get_metrics_data()
    metrics = {
        item.name: item
        for resource in data.resource_metrics
        for scope in resource.scope_metrics
        for item in scope.metrics
    }
    points = metrics["engine_activity_attempts"].data.data_points
    assert sum(point.value for point in points) == 2
    assert all(set(point.attributes) == {"activity", "outcome"} for point in points)
    assert "engine_activity_queue_latency" in metrics
    provider.shutdown()
