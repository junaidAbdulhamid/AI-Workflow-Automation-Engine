"""Data contract between the API (which builds it) and DynamicWorkflow.

The definition snapshot is fully resolved before the workflow starts: Temporal
activity type names, timeouts and retry settings are frozen into it. The
workflow therefore never consults the registry, so registry changes cannot
alter an in-flight or replaying execution.

Plain dataclasses only: this module is imported by workflow code.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

MAX_WORKFLOW_STEPS = 10

# Error types the workflow reports when it fails.
STEP_FAILED_ERROR = "StepFailedError"
INVALID_DEFINITION_ERROR = "InvalidDefinitionError"

# Activity errors that a retry cannot fix.
NON_RETRYABLE_ACTIVITY_ERRORS = (
    "InvalidStepInput",
    "InvalidCompanyError",
    "InvalidConfigError",
)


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


@dataclass
class DefinitionSnapshot:
    workflow_id: str
    workflow_name: str
    workflow_version: int
    steps: list[StepSnapshot] = field(default_factory=list)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DefinitionSnapshot:
        return cls(
            workflow_id=data["workflow_id"],
            workflow_name=data["workflow_name"],
            workflow_version=data["workflow_version"],
            steps=[StepSnapshot(**step) for step in data["steps"]],
        )


@dataclass
class DynamicWorkflowInput:
    execution_id: str
    definition: DefinitionSnapshot
    input: dict[str, Any]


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
