"""Observations derived from terminal Temporal history without decoding payloads."""

from datetime import UTC, datetime

from app.observability.runtime import count, observe

TERMINAL_ACTIVITY_FIELDS = {
    "activity_task_completed_event_attributes": "completed",
    "activity_task_failed_event_attributes": "failed",
    "activity_task_timed_out_event_attributes": "timed_out",
    "activity_task_canceled_event_attributes": "cancelled",
}


def union_seconds(intervals: list[tuple[float, float]]) -> float:
    total = 0.0
    end = float("-inf")
    for left, right in sorted(intervals):
        total += max(0.0, right - max(left, end))
        end = max(end, right)
    return total


def inspect_history(events, activities: set[str]) -> dict:
    rows: dict[int, dict] = {}
    intervals = []
    budget_violation = False
    for event in events:
        kind = event.WhichOneof("attributes")
        timestamp = event.event_time.ToDatetime(tzinfo=UTC).timestamp()
        if kind == "workflow_execution_failed_event_attributes":
            failure = event.workflow_execution_failed_event_attributes.failure
            while (
                failure.HasField("cause")
                and failure.application_failure_info.type != "ExecutionBudgetExceeded"
            ):
                failure = failure.cause
            budget_violation = (
                failure.application_failure_info.type == "ExecutionBudgetExceeded"
            )
        elif kind == "activity_task_scheduled_event_attributes":
            item = event.activity_task_scheduled_event_attributes
            rows[event.event_id] = {
                "activity": item.activity_type.name
                if item.activity_type.name in activities
                else "other"
            }
        elif kind == "activity_task_started_event_attributes":
            item = event.activity_task_started_event_attributes
            if row := rows.get(item.scheduled_event_id):
                row.update(start=timestamp, attempt=item.attempt)
        elif kind in TERMINAL_ACTIVITY_FIELDS:
            item = getattr(event, kind)
            if row := rows.get(item.scheduled_event_id):
                row["outcome"] = TERMINAL_ACTIVITY_FIELDS[kind]
                if "start" in row and row["activity"] != "control.project_approval.v1":
                    intervals.append((row["start"], timestamp))
    return {
        "activities": [row for row in rows.values() if "outcome" in row],
        "recorded_processing_seconds": union_seconds(intervals),
        "budget_violation": budget_violation,
    }


def publish_run(
    *,
    workflow_type: str,
    outcome: str,
    elapsed: float,
    history: dict,
    approvals: list[tuple[str, datetime, datetime | None]],
    active_ms: int | None,
) -> None:
    labels = {"workflow_type": workflow_type, "outcome": outcome}
    count("engine_workflow_outcomes", labels)
    if history.get("budget_violation"):
        count("engine_budget_violations", {"boundary": "workflow_outcome"})
    observe("engine_workflow_duration", elapsed, labels)
    observe(
        "engine_workflow_history_processing",
        history["recorded_processing_seconds"],
        labels,
    )
    if active_ms is not None:
        observe("engine_budget_active_elapsed", active_ms / 1000, labels)
    for item in history["activities"]:
        count(
            "engine_logical_activity_outcomes",
            {"activity": item["activity"], "outcome": item["outcome"]},
        )
    for status, opened, resolved in approvals:
        if resolved is not None:
            bounded = (
                status
                if status in ("approved", "rejected", "expired", "cancelled")
                else "other"
            )
            observe(
                "engine_approval_wait",
                (resolved - opened).total_seconds(),
                {"outcome": bounded},
            )
