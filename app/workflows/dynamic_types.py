"""Data contract between the API (which builds it) and DynamicWorkflow.

The definition snapshot is fully resolved before the workflow starts: Temporal
activity type names, timeouts and retry settings are frozen into it. The
workflow therefore never consults the registry, so registry changes cannot
alter an in-flight or replaying execution.

Plain dataclasses only: this module is imported by workflow code.

Compatibility: fields added after Module 1.2 all have defaults, and their
defaults reproduce the earlier behaviour exactly (no mapping -> previous
output is the next input; no frozen error list -> the 1.2 constant; no
schedule-to-close / schedule-to-start / cancellation setting -> the SDK
defaults; no compensation -> no Saga; no task queue -> the workflow's own
queue). Snapshots stored by 1.2 and 1.3
therefore load unchanged and replay to the same commands.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

MAX_WORKFLOW_STEPS = 10

# Error types the workflow reports when it fails.
STEP_FAILED_ERROR = "StepFailedError"
INVALID_DEFINITION_ERROR = "InvalidDefinitionError"

# Compensation outcomes (Module 2.1), reported in the failure details.
COMPENSATED = "COMPENSATED"  # every registered compensation succeeded
PARTIALLY_COMPENSATED = "PARTIALLY_COMPENSATED"  # some succeeded, some failed
COMPENSATION_FAILED = "COMPENSATION_FAILED"  # all attempted compensations failed
NOTHING_TO_COMPENSATE = "NOTHING_TO_COMPENSATE"  # no compensable step had run
# Per-step compensation status.
STEP_COMPENSATED = "COMPENSATED"
STEP_COMPENSATION_FAILED = "FAILED"

# Cancellation modes frozen per step.
CANCEL_WAIT = "wait"  # wait until the activity acknowledges (it heartbeats)

# Activity errors that a retry cannot fix.
NON_RETRYABLE_ACTIVITY_ERRORS = (
    "InvalidStepInput",
    "InvalidCompanyError",
    "InvalidConfigError",
)


@dataclass
class CompensationSnapshot:
    """A registered compensating activity, fully resolved (Module 2.1)."""

    activity: str
    activity_version: int
    activity_type: str
    start_to_close_seconds: float
    retry_initial_interval_seconds: float
    retry_maximum_interval_seconds: float
    retry_max_attempts: int
    retry_backoff_coefficient: float = 2.0
    heartbeat_seconds: float | None = None
    schedule_to_close_seconds: float | None = None
    non_retryable_error_types: list[str] | None = None
    retry_policy_id: str | None = None
    timeout_policy_id: str | None = None
    # ---- Module 2.2: frozen worker pool queue (None = the workflow's queue)
    task_queue: str | None = None


@dataclass
class StepSnapshot:
    id: str
    activity: str  # allowlisted registry name, e.g. "research_company"
    activity_type: str  # Temporal activity type, e.g. "dynamic.research_company"
    start_to_close_seconds: float
    heartbeat_seconds: float | None
    retry_initial_interval_seconds: float
    retry_maximum_interval_seconds: float
    retry_max_attempts: int
    # ---- Module 1.3 additions (defaults == Module 1.2 behaviour) ----
    activity_version: int = 1
    category: str = "simulated"
    # Field -> reference/literal; None means "previous step's output".
    input_mapping: dict[str, Any] | None = None
    # Error types the retry policy must never retry; None -> legacy constant.
    non_retryable_error_types: list[str] | None = None
    retry_backoff_coefficient: float = 2.0
    # ---- Module 2.1 additions (defaults == Module 1.3 behaviour) ----
    schedule_to_close_seconds: float | None = None
    schedule_to_start_seconds: float | None = None
    cancellation: str | None = None  # CANCEL_WAIT or None (SDK default)
    retry_policy_id: str | None = None  # e.g. "provider@v1", for audit
    timeout_policy_id: str | None = None
    side_effects: str | None = None
    # Failure types proving the step had no effect (no compensation needed).
    no_effect_error_types: list[str] | None = None
    compensation: CompensationSnapshot | None = None
    # ---- Module 2.2 addition (default == Module 2.1 behaviour) ----
    # Task queue of the worker pool that runs this activity, frozen from the
    # validated routing configuration. None: the workflow's own task queue.
    task_queue: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> StepSnapshot:
        values = dict(data)
        compensation = values.pop("compensation", None)
        return cls(
            **values,
            compensation=(
                CompensationSnapshot(**compensation)
                if compensation is not None
                else None
            ),
        )


@dataclass
class DefinitionSnapshot:
    workflow_id: str
    workflow_name: str
    workflow_version: int
    steps: list[StepSnapshot] = field(default_factory=list)
    # Declared execution inputs (Module 1.3), recorded for audit.
    inputs: dict[str, Any] | None = None
    snapshot_version: int = 1

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DefinitionSnapshot:
        return cls(
            workflow_id=data["workflow_id"],
            workflow_name=data["workflow_name"],
            workflow_version=data["workflow_version"],
            steps=[StepSnapshot.from_dict(step) for step in data["steps"]],
            inputs=data.get("inputs"),
            snapshot_version=data.get("snapshot_version", 1),
        )


@dataclass
class DynamicWorkflowInput:
    execution_id: str
    definition: DefinitionSnapshot
    input: dict[str, Any]
    budget_id: str | None = None
    lifetime_seconds: float | None = None
    execution_control: bool = False
    capture_lineage: bool = False


@dataclass
class StepResult:
    step_id: str
    activity: str
    output: dict[str, Any]


@dataclass
class DynamicWorkflowResult:
    execution_id: str
    steps: list[StepResult]
    output: dict[str, Any]
