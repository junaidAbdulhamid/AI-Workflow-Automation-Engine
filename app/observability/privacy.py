"""Drop payload-bearing attributes and error text before OTLP export."""

from collections.abc import Sequence

from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export import SpanExporter
from opentelemetry.trace import Status

SAFE_ATTRIBUTES = frozenset(
    {
        "execution_id",
        "plan_id",
        "configuration_version",
        "agent_id",
        "generation",
        "input_fingerprint",
        "output_hash",
        "decision",
        "reason",
        "workflow_execution_id",
        "temporal_workflow_id",
        "temporal_run_id",
        "activity_id",
        "activity_attempt",
        "http.route",
        "http.request.method",
        "http.response.status_code",
        "db.system.name",
        "db.failed",
        "error.type",
        "temporalWorkflowID",
        "temporalRunID",
        "temporalActivityID",
        "temporalActivityType",
        "temporalWorkflowType",
        "temporalActivityAttempt",
    }
)


class PayloadFreeExporter(SpanExporter):
    def __init__(self, downstream: SpanExporter):
        self._downstream = downstream

    def export(self, spans: Sequence[ReadableSpan]):
        # SDK exception events include exception messages and stack traces.
        # Preserve the trace graph and status code while dropping those events.
        return self._downstream.export(
            [
                ReadableSpan(
                    span.name,
                    context=span.context,
                    parent=span.parent,
                    resource=span.resource,
                    attributes={
                        key: value
                        for key, value in (span.attributes or {}).items()
                        if key in SAFE_ATTRIBUTES
                    },
                    kind=span.kind,
                    status=Status(span.status.status_code),
                    start_time=span.start_time,
                    end_time=span.end_time,
                    instrumentation_scope=span.instrumentation_scope,
                )
                for span in spans
            ]
        )

    def shutdown(self):
        self._downstream.shutdown()

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return self._downstream.force_flush(timeout_millis)
