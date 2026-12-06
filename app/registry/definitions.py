"""Workflow definition schema, validation and snapshot resolution.

Everything that can be checked before execution is checked here: shape and
length (Pydantic), unknown activities, duplicate step IDs, step-to-step schema
compatibility, and the initial input against the first step's input schema.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from app.registry.activities import ACTIVITY_REGISTRY, RegisteredActivity
from app.workflows.dynamic_types import (
    MAX_WORKFLOW_STEPS,
    DefinitionSnapshot,
    StepSnapshot,
)

STEP_ID_PATTERN = r"^[a-z][a-z0-9_-]{0,62}$"


class StepDefinition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(
        pattern=STEP_ID_PATTERN,
        description="Unique step ID: lowercase letter, then [a-z0-9_-], max 63.",
    )
    activity: str = Field(
        min_length=1, max_length=100, description="Allowlisted activity name."
    )


class WorkflowDefinition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    steps: list[StepDefinition] = Field(
        min_length=1, max_length=MAX_WORKFLOW_STEPS
    )


@dataclass(frozen=True)
class DefinitionIssue:
    loc: str
    code: str
    message: str


class DefinitionValidationError(Exception):
    def __init__(self, issues: list[DefinitionIssue]):
        super().__init__("; ".join(i.message for i in issues))
        self.issues = issues


class InputValidationError(Exception):
    def __init__(self, errors: list[dict[str, Any]]):
        super().__init__(f"{len(errors)} input validation error(s)")
        self.errors = errors


def resolve_definition(definition: WorkflowDefinition) -> list[RegisteredActivity]:
    """Validate a definition against the registry; return each step's activity."""
    issues: list[DefinitionIssue] = []
    seen_ids: set[str] = set()
    resolved: list[RegisteredActivity | None] = []

    for i, step in enumerate(definition.steps):
        if step.id in seen_ids:
            issues.append(
                DefinitionIssue(
                    f"steps[{i}].id",
                    "duplicate_step_id",
                    f"Duplicate step id {step.id!r}",
                )
            )
        seen_ids.add(step.id)

        registered = ACTIVITY_REGISTRY.get(step.activity)
        if registered is None:
            issues.append(
                DefinitionIssue(
                    f"steps[{i}].activity",
                    "unknown_activity",
                    f"Unknown activity {step.activity!r}. "
                    f"Allowed: {', '.join(sorted(ACTIVITY_REGISTRY))}",
                )
            )
        resolved.append(registered)

    for i in range(1, len(resolved)):
        prev, current = resolved[i - 1], resolved[i]
        if prev is None or current is None:
            continue  # already reported as unknown
        if current.input_model is not prev.output_model:
            issues.append(
                DefinitionIssue(
                    f"steps[{i}].activity",
                    "incompatible_steps",
                    f"Activity {current.name!r} expects "
                    f"{current.input_model.__name__}, but step "
                    f"{definition.steps[i - 1].id!r} ({prev.name}) outputs "
                    f"{prev.output_model.__name__}",
                )
            )

    if issues:
        raise DefinitionValidationError(issues)
    return [r for r in resolved if r is not None]


def build_snapshot(
    *, workflow_id: str, name: str, version: int, definition: WorkflowDefinition
) -> DefinitionSnapshot:
    """Resolve a definition into the immutable snapshot an execution runs."""
    activities = resolve_definition(definition)
    return DefinitionSnapshot(
        workflow_id=workflow_id,
        workflow_name=name,
        workflow_version=version,
        steps=[
            StepSnapshot(
                id=step.id,
                activity=act.name,
                activity_type=act.activity_type,
                start_to_close_seconds=act.start_to_close.total_seconds(),
                heartbeat_seconds=(
                    act.heartbeat.total_seconds() if act.heartbeat else None
                ),
                retry_initial_interval_seconds=(
                    act.retry_initial_interval.total_seconds()
                ),
                retry_maximum_interval_seconds=(
                    act.retry_maximum_interval.total_seconds()
                ),
                retry_max_attempts=act.retry_max_attempts,
            )
            for step, act in zip(definition.steps, activities, strict=True)
        ],
    )


def validate_initial_input(
    first: RegisteredActivity, payload: Any
) -> dict[str, Any]:
    """Validate the execution input against the first step; return it normalised."""
    try:
        model = first.input_model.model_validate(payload)
    except ValidationError as err:
        raise InputValidationError(
            err.errors(include_url=False, include_input=False)
        ) from None
    return model.model_dump(mode="json")
