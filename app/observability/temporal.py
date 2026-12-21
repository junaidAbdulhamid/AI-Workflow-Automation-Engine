"""Temporal OTel context propagation and activity-attempt instrumentation."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from functools import lru_cache
from time import perf_counter

from temporalio import activity
from temporalio.exceptions import ApplicationError
from temporalio.worker import (
    ActivityInboundInterceptor,
    ExecuteActivityInput,
    Interceptor,
)

from app.observability.runtime import (
    configure,
    correlation,
    count,
    enabled,
    observe,
    occupancy,
    span,
)
from app.workflows.control_types import BUDGET_EXHAUSTED, EXECUTION_WORKFLOW_PREFIX

logger = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def temporal_options() -> dict:
    if not enabled():
        return {}
    import os

    from temporalio.contrib.opentelemetry import TracingInterceptor
    from temporalio.runtime import OpenTelemetryConfig, Runtime, TelemetryConfig

    provider, _ = configure()
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")
    return {
        "interceptors": [TracingInterceptor(provider.get_tracer("temporal"))],
        "runtime": Runtime(
            telemetry=TelemetryConfig(
                metrics=OpenTelemetryConfig(url=endpoint, durations_as_seconds=True),
                global_tags={
                    "engine_service": os.getenv("OTEL_SERVICE_NAME", "workflow-engine")
                },
            )
        ),
    }


class AttemptInterceptor(Interceptor):
    def intercept_activity(
        self, next: ActivityInboundInterceptor
    ) -> ActivityInboundInterceptor:
        return AttemptInbound(next)


class AttemptInbound(ActivityInboundInterceptor):
    async def execute_activity(self, input: ExecuteActivityInput):
        info = activity.info()
        workflow_id = info.workflow_id or ""
        attributes = {
            "workflow_execution_id": workflow_id.split("/")[0].removeprefix(
                EXECUTION_WORKFLOW_PREFIX
            ),
            "temporal_workflow_id": workflow_id,
            "temporal_run_id": info.workflow_run_id or "",
            "activity_id": info.activity_id,
            "activity_attempt": info.attempt,
        }
        token = correlation.set(attributes)
        # Registered activity names are fixed. Never use workflow IDs or user queues as labels.
        labels = {"activity": info.activity_type}
        start = perf_counter()
        outcome = "ok"
        occupancy(1, labels)
        if info.attempt > 1:
            count("engine_activity_retries", labels)
        observe(
            "engine_activity_queue_latency",
            (datetime.now(UTC) - info.current_attempt_scheduled_time).total_seconds(),
            labels,
        )
        try:
            with span("engine.activity.attempt", attributes):
                try:
                    result = await super().execute_activity(input)
                    if info.attempt > 1:
                        count("engine_activity_recovered", labels)
                    return result
                except asyncio.CancelledError:
                    outcome = "cancelled"
                    raise
                except ApplicationError as err:
                    outcome = "failed"
                    if err.type == BUDGET_EXHAUSTED:
                        count("engine_budget_violations", {"boundary": "activity"})
                    raise
                except BaseException:
                    outcome = "failed"
                    raise
                finally:
                    count("engine_activity_attempts", {**labels, "outcome": outcome})
                    observe(
                        "engine_activity_attempt_duration",
                        perf_counter() - start,
                        labels,
                    )
                    logger.info(
                        "Activity attempt ended",
                        extra={"telemetry_event": f"activity_{outcome}"},
                    )
        finally:
            occupancy(-1, labels)
            correlation.reset(token)


def worker_interceptors():
    return [AttemptInterceptor()] if enabled() else []
