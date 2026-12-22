"""Configure OpenTelemetry once per instrumented process."""

from __future__ import annotations

import json
import logging
import os
from contextlib import contextmanager
from contextvars import ContextVar
from functools import lru_cache, wraps
from time import perf_counter
from typing import Any

correlation: ContextVar[dict[str, Any] | None] = ContextVar(
    "trace_execution", default=None
)


def enabled() -> bool:
    return os.getenv("WORKFLOW_TELEMETRY", "").lower() == "true"


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        from opentelemetry import trace

        span = trace.get_current_span().get_span_context()
        data = {
            "timestamp": self.formatTime(record),
            "level": record.levelname,
            "logger": record.name,
            "event": getattr(record, "telemetry_event", record.funcName),
            **(correlation.get() or {}),
        }
        integrity = getattr(record, "integrity", {})
        for key in (
            "execution_id",
            "plan_id",
            "configuration_version",
            "agent_id",
            "generation",
            "input_fingerprint",
            "output_hash",
            "decision",
            "reason",
        ):
            if key in integrity:
                data[key] = integrity[key]
        if span.is_valid:
            data.update(
                trace_id=f"{span.trace_id:032x}", span_id=f"{span.span_id:016x}"
            )
        # Free-form messages and stack traces may contain payloads or credentials.
        return json.dumps(data, default=str)


@lru_cache(maxsize=1)
def configure():
    from opentelemetry import metrics, propagate, trace
    from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import (
        OTLPMetricExporter,
    )
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.trace.propagation.tracecontext import (
        TraceContextTextMapPropagator,
    )

    from app.observability.privacy import PayloadFreeExporter

    propagate.set_global_textmap(TraceContextTextMapPropagator())
    resource = Resource.create(
        {"service.name": os.getenv("OTEL_SERVICE_NAME", "workflow-engine")}
    )
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(
        BatchSpanProcessor(PayloadFreeExporter(OTLPSpanExporter()))
    )
    trace.set_tracer_provider(provider)
    meter_provider = MeterProvider(
        resource=resource,
        metric_readers=[PeriodicExportingMetricReader(OTLPMetricExporter())],
    )
    metrics.set_meter_provider(meter_provider)
    formatter = JsonFormatter()
    for logger in (
        logging.getLogger(),
        logging.getLogger("uvicorn.access"),
        logging.getLogger("uvicorn.error"),
    ):
        for handler in logger.handlers:
            handler.setFormatter(formatter)
    return provider, meter_provider


@lru_cache(maxsize=128)
def instrument(kind: str, name: str, unit: str):
    from opentelemetry import metrics

    meter = metrics.get_meter("workflow-engine")
    return getattr(meter, f"create_{kind}")(name, unit=unit)


def count(name: str, labels: dict | None = None, value: int = 1) -> None:
    if enabled():
        instrument("counter", name, "1").add(value, labels)


def observe(name: str, seconds: float, labels: dict | None = None) -> None:
    if enabled():
        instrument("histogram", name, "s").record(max(0, seconds), labels)


def occupancy(delta: int, labels: dict) -> None:
    if enabled():
        instrument("up_down_counter", "engine_worker_active_activities", "1").add(
            delta, labels
        )


@contextmanager
def span(name: str, attributes: dict | None = None):
    if not enabled():
        yield None
        return
    from opentelemetry import trace
    from opentelemetry.trace import Status, StatusCode

    tracer = trace.get_tracer("workflow-engine")
    with tracer.start_as_current_span(
        name,
        attributes=attributes,
        record_exception=False,
        set_status_on_exception=False,
    ) as current:
        try:
            yield current
        except BaseException as err:
            current.set_status(Status(StatusCode.ERROR))
            current.set_attribute("error.type", type(err).__name__)
            raise


def measured(name: str):
    """Instrument only predefined operation names, without args or results."""

    def decorate(operation):
        @wraps(operation)
        async def call(*args, **kwargs):
            if not enabled():
                return await operation(*args, **kwargs)
            start = perf_counter()
            outcome = "ok"
            try:
                with span(name):
                    return await operation(*args, **kwargs)
            except BaseException:
                outcome = "error"
                raise
            finally:
                labels = {"operation": name, "outcome": outcome}
                count("engine_operation_calls", labels)
                observe("engine_operation_duration", perf_counter() - start, labels)

        return call

    return decorate
