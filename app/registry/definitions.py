"""Workflow definition schema, validation and snapshot resolution.

Everything that can be checked before execution is checked here:

- shape and length (Pydantic), step ID syntax and uniqueness
- unknown activities and unknown activity versions
- activities whose side effects are disabled (``write_external`` without a
  provider idempotency key and a mock-only provider)
- compensations (Module 2.1): the named compensation must be registered for
  that activity, and compensation-only activities cannot be normal steps
- step-to-step schema compatibility for unmapped (Module 1.2 style) steps
- input mappings (``$input.x`` / ``$steps.<id>.y``): syntax, unknown or
  not-yet-executed steps, unknown fields, type compatibility, missing
  required fields (see app/registry/mapping_check.py)
- the execution input against the declared ``inputs`` (or, for Module 1.2
  definitions, against the first step's input schema)

Versions: a step may pin ``version``; an unpinned step resolves to the
latest registered version when the execution snapshot is built. Either way
the snapshot freezes the versioned Temporal activity type, so an execution
that has started is never affected by a later registry change. Since Module
2.1 it also freezes the retry/timeout policy IDs and values,
schedule-to-close/start timeouts, the cancellation mode and the resolved
compensation of each step.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    ValidationError,
    create_model,
    field_validator,
    model_serializer,
    model_validator,
)

from app.registry.activities import (
    ACTIVITY_REGISTRY,
    ACTIVITY_VERSIONS,
    RegisteredActivity,
    get_activity,
    side_effects_allowed,
)
from app.registry.mapping_check import Shape, check_mapping
from app.registry.routing import TaskRoutes
from app.tools.registry import no_control_chars
from app.workflows.dynamic_types import (
    CANCEL_WAIT,
    MAX_WORKFLOW_STEPS,
    CompensationSnapshot,
    DefinitionSnapshot,
    StepSnapshot,
)

STEP_ID_PATTERN = r"^[a-z][a-z0-9_-]{0,62}$"
INPUT_NAME_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]{0,63}$"

# 1 = Module 1.2 (no mapping/versions), 2 = Module 1.3,
# 3 = Module 2.1 (policy IDs, schedule timeouts, cancellation, compensation)
SNAPSHOT_VERSION = 3

MAX_DECLARED_INPUTS = 20
MAX_MAPPING_FIELDS = 30
# A mapping is configuration (references and small literals), not data.
MAX_MAPPING_BYTES = 16 * 1024
# The execution input is stored in PostgreSQL and in Temporal history.
MAX_EXECUTION_INPUT_BYTES = 64 * 1024
MAX_INPUT_STRING_CHARS = 20_000
MAX_INPUT_LIST_ITEMS = 20

InputType = Literal["string", "integer", "number", "boolean", "string_list"]


def _json_size(value: Any) -> int:
    return len(json.dumps(value, separators=(",", ":"), default=str).encode())


class InputFieldSpec(BaseModel):
    """One declared execution input (a small, fixed type vocabulary)."""

    model_config = ConfigDict(extra="forbid")

    type: InputType
    required: bool = True
    description: str | None = Field(default=None, max_length=300)
    max_length: int | None = Field(
        default=None,
        ge=1,
        le=MAX_INPUT_STRING_CHARS,
        description="Max characters (string) or per item (string_list).",
    )

    @model_validator(mode="after")
    def _max_length_only_for_text(self) -> InputFieldSpec:
        if self.max_length is not None and self.type not in ("string", "string_list"):
            raise ValueError("max_length applies only to string and string_list")
        return self

    @model_serializer(mode="wrap")
    def _omit_unset_optionals(self, handler: SerializerFunctionWrapHandler) -> Any:
        data = handler(self)
        for key in ("description", "max_length"):
            if data.get(key) is None:
                data.pop(key, None)
        return data


class CompensationRef(BaseModel):
    """The registered compensating activity to run if the workflow fails."""

    model_config = ConfigDict(extra="forbid")

    activity: str = Field(min_length=1, max_length=100)
    version: int | None = Field(default=None, ge=1, le=1000)

    @model_serializer(mode="wrap")
    def _omit_unset_optionals(self, handler: SerializerFunctionWrapHandler) -> Any:
        data = handler(self)
        if data.get("version") is None:
            data.pop("version", None)
        return data


class StepDefinition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(
        pattern=STEP_ID_PATTERN,
        description="Unique step ID: lowercase letter, then [a-z0-9_-], max 63.",
    )
    activity: str = Field(
        min_length=1, max_length=100, description="Allowlisted activity name."
    )
    version: int | None = Field(
        default=None,
        ge=1,
        le=1000,
        description="Pin an activity version; omitted = latest registered.",
    )
    input: dict[str, Any] | None = Field(
        default=None,
        description=(
            "Input mapping: activity input field -> reference ('$input.x', "
            "'$steps.<id>.y') or JSON literal ('$$' escapes a leading '$'). "
            "Omitted = the previous step's output (Module 1.2 chaining)."
        ),
    )
    compensation: CompensationRef | None = Field(
        default=None,
        description=(
            "Compensating activity to run (in reverse step order) if a later "
            "step fails or the workflow is cancelled. Must be registered as a "
            "compensation of this step's activity."
        ),
    )

    @field_validator("input")
    @classmethod
    def _bounded_mapping(cls, value: dict[str, Any] | None) -> dict[str, Any] | None:
        if value is None:
            return None
        if len(value) > MAX_MAPPING_FIELDS:
            raise ValueError(f"at most {MAX_MAPPING_FIELDS} mapped fields")
        if _json_size(value) > MAX_MAPPING_BYTES:
            raise ValueError(
                f"mapping is larger than {MAX_MAPPING_BYTES} bytes; pass large "
                "data as execution input or by reference"
            )
        return value

    @model_serializer(mode="wrap")
    def _omit_unset_optionals(self, handler: SerializerFunctionWrapHandler) -> Any:
        # Module 1.2 definitions serialise exactly as they were posted.
        data = handler(self)
        for key in ("version", "input", "compensation"):
            if data.get(key) is None:
                data.pop(key, None)
        return data


class WorkflowDefinition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    inputs: dict[str, InputFieldSpec] | None = Field(
        default=None,
        description="Declared execution inputs, referenced as '$input.<name>'.",
    )
    steps: list[StepDefinition] = Field(min_length=1, max_length=MAX_WORKFLOW_STEPS)

    @field_validator("inputs")
    @classmethod
    def _input_names(
        cls, value: dict[str, InputFieldSpec] | None
    ) -> dict[str, InputFieldSpec] | None:
        if value is None:
            return None
        if not 1 <= len(value) <= MAX_DECLARED_INPUTS:
            raise ValueError(f"declare 1-{MAX_DECLARED_INPUTS} inputs (or omit)")
        bad = [k for k in value if not re.match(INPUT_NAME_PATTERN, k)]
        if bad:
            raise ValueError(f"invalid input name(s): {', '.join(sorted(bad))}")
        return value

    @model_serializer(mode="wrap")
    def _omit_unset_optionals(self, handler: SerializerFunctionWrapHandler) -> Any:
        data = handler(self)
        if data.get("inputs") is None:
            data.pop("inputs", None)
        return data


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
    def __init__(self, errors: Sequence[Mapping[str, Any]], message: str | None = None):
        super().__init__(message or f"{len(errors)} input validation error(s)")
        self.errors = errors
        self.message = message


# ------------------------------------------------------------ declared inputs

_Text = Annotated[str, AfterValidator(no_control_chars)]


def _annotation(spec: InputFieldSpec) -> Any:
    limit = spec.max_length or MAX_INPUT_STRING_CHARS
    if spec.type == "string":
        return Annotated[_Text, Field(min_length=1, max_length=limit)]
    if spec.type == "string_list":
        item = Annotated[_Text, Field(min_length=1, max_length=limit)]
        return Annotated[list[item], Field(max_length=MAX_INPUT_LIST_ITEMS)]  # type: ignore[valid-type]
    if spec.type == "integer":
        return int
    if spec.type == "number":
        return float
    return bool


class _NoInput(BaseModel):
    """Execution input of a workflow that declares none and maps step 1."""

    model_config = ConfigDict(extra="forbid")


NoInput = _NoInput


def declared_input_model(inputs: dict[str, InputFieldSpec]) -> type[BaseModel]:
    """A strict Pydantic model for the declared inputs (no code generation)."""
    fields: dict[str, Any] = {}
    for name, spec in inputs.items():
        annotation = _annotation(spec)
        if spec.required:
            fields[name] = (annotation, ...)
        else:
            fields[name] = (annotation | None, None)
    return create_model(  # type: ignore[call-overload,no-any-return]
        "WorkflowInputs",
        __config__=ConfigDict(extra="forbid", str_strip_whitespace=True, strict=False),
        **fields,
    )


def execution_input_model(
    definition: WorkflowDefinition, first: RegisteredActivity
) -> type[BaseModel]:
    """The schema the execution input is validated against.

    - declared ``inputs``             -> a model built from them
    - first step unmapped (1.2 style) -> the first activity's input model
    - first step mapped, no inputs    -> an empty object
    """
    if definition.inputs is not None:
        return declared_input_model(definition.inputs)
    if definition.steps[0].input is None:
        return first.input_model
    return _NoInput


# ----------------------------------------------------------------- validation


def _lookup(step: StepDefinition) -> RegisteredActivity | None:
    return get_activity(step.activity, step.version)


def resolve_compensation(
    step: StepDefinition, forward: RegisteredActivity
) -> RegisteredActivity | None:
    """The compensation a step names, if it is registered for ``forward``."""
    if step.compensation is None:
        return None
    ref = step.compensation
    comp = get_activity(ref.activity, ref.version)
    if comp is None or comp.role != "compensation":
        return None
    if (comp.name, comp.version) not in forward.compensations:
        return None
    return comp


def _compensation_issues(
    i: int, step: StepDefinition, forward: RegisteredActivity
) -> list[DefinitionIssue]:
    assert step.compensation is not None
    ref = step.compensation
    loc = f"steps[{i}].compensation"
    allowed = ", ".join(f"{n} v{v}" for n, v in forward.compensations) or "none"
    if get_activity(ref.activity, ref.version) is None:
        return [
            DefinitionIssue(
                f"{loc}.activity",
                "unknown_compensation",
                f"Unknown compensation {ref.activity!r}"
                + (f" v{ref.version}" if ref.version else "")
                + f". Registered for {forward.name!r}: {allowed}",
            )
        ]
    if resolve_compensation(step, forward) is None:
        return [
            DefinitionIssue(
                f"{loc}.activity",
                "compensation_not_registered",
                f"{ref.activity!r} is not a registered compensation of "
                f"{forward.name!r}. Registered: {allowed}",
            )
        ]
    return []


def _compensation_snapshot(comp: RegisteredActivity) -> CompensationSnapshot:
    return CompensationSnapshot(
        activity=comp.name,
        activity_version=comp.version,
        activity_type=comp.activity_type,
        start_to_close_seconds=comp.start_to_close.total_seconds(),
        retry_initial_interval_seconds=comp.retry_initial_interval.total_seconds(),
        retry_maximum_interval_seconds=comp.retry_maximum_interval.total_seconds(),
        retry_max_attempts=comp.retry_max_attempts,
        retry_backoff_coefficient=comp.retry_backoff_coefficient,
        heartbeat_seconds=comp.heartbeat.total_seconds() if comp.heartbeat else None,
        schedule_to_close_seconds=(
            comp.schedule_to_close.total_seconds() if comp.schedule_to_close else None
        ),
        non_retryable_error_types=list(comp.non_retryable_errors or []),
        retry_policy_id=comp.retry.policy_id,
        timeout_policy_id=comp.timeouts.policy_id,
    )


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

        registered = _lookup(step)
        if registered is None:
            if step.activity in ACTIVITY_REGISTRY:
                versions = sorted(
                    v for (n, v) in ACTIVITY_VERSIONS if n == step.activity
                )
                issues.append(
                    DefinitionIssue(
                        f"steps[{i}].version",
                        "unknown_activity_version",
                        f"Activity {step.activity!r} has no version {step.version}. "
                        f"Available: {', '.join(map(str, versions))}",
                    )
                )
            else:
                issues.append(
                    DefinitionIssue(
                        f"steps[{i}].activity",
                        "unknown_activity",
                        f"Unknown activity {step.activity!r}. "
                        f"Allowed: {', '.join(sorted(ACTIVITY_REGISTRY))}",
                    )
                )
        elif not side_effects_allowed(registered):
            issues.append(
                DefinitionIssue(
                    f"steps[{i}].activity",
                    "side_effects_disabled",
                    f"Activity {step.activity!r} has external side effects, which "
                    "are disabled until idempotency and authorization exist",
                )
            )
        elif registered.role == "compensation":
            issues.append(
                DefinitionIssue(
                    f"steps[{i}].activity",
                    "compensation_only_activity",
                    f"Activity {step.activity!r} is a compensation; attach it to a "
                    "step with 'compensation' instead of running it as a step",
                )
            )
        if registered is not None and step.compensation is not None:
            issues.extend(_compensation_issues(i, step, registered))
        resolved.append(registered)

    first = resolved[0]
    if definition.inputs is not None and definition.steps[0].input is None:
        issues.append(
            DefinitionIssue(
                "steps[0].input",
                "first_step_input_required",
                "When 'inputs' are declared, the first step must map them with "
                '\'input\' (e.g. {"company_name": "$input.company"})',
            )
        )
        input_shape: Shape | None = None
    elif definition.inputs is not None:
        input_shape = Shape("object", model=declared_input_model(definition.inputs))
    elif definition.steps[0].input is None and first is not None:
        input_shape = Shape("object", model=first.input_model)
    else:
        input_shape = None  # $input references are reported as undeclared

    all_ids = [s.id for s in definition.steps]
    for i, (step, current) in enumerate(zip(definition.steps, resolved, strict=True)):
        if current is None:
            continue  # already reported
        if step.input is None:
            if i == 0:
                continue  # receives the execution input (validated at start)
            prev = resolved[i - 1]
            if prev is not None and current.input_model is not prev.output_model:
                issues.append(
                    DefinitionIssue(
                        f"steps[{i}].activity",
                        "incompatible_steps",
                        f"Activity {current.name!r} expects "
                        f"{current.input_model.__name__}, but step "
                        f"{definition.steps[i - 1].id!r} ({prev.name}) outputs "
                        f"{prev.output_model.__name__}. Map its input explicitly "
                        "with 'input' to combine earlier outputs.",
                    )
                )
            continue

        prior_outputs = {
            s.id: a.output_model
            for s, a in zip(definition.steps[:i], resolved[:i], strict=True)
            if a is not None
        }
        for problem in check_mapping(
            step.input,
            target_model=current.input_model,
            input_shape=input_shape,
            prior_outputs=prior_outputs,
            later_steps=set(all_ids[i:]),
        ):
            loc = f"steps[{i}].input" + (f".{problem.field}" if problem.field else "")
            issues.append(DefinitionIssue(loc, problem.code, problem.message))

    if issues:
        raise DefinitionValidationError(issues)
    return [r for r in resolved if r is not None]


def step_snapshot(
    *,
    step_id: str,
    act: RegisteredActivity,
    input_mapping: dict[str, Any] | None,
    compensation: RegisteredActivity | None,
    saga: bool,
    routes: TaskRoutes | None = None,
) -> StepSnapshot:
    """Freeze one activity invocation (shared by steps and graph nodes)."""
    comp_snapshot = (
        _compensation_snapshot(compensation) if compensation is not None else None
    )
    if comp_snapshot is not None and routes is not None and routes.split:
        comp_snapshot.task_queue = routes.queue_for(compensation.pool)  # type: ignore[union-attr]
    return StepSnapshot(
        id=step_id,
        activity=act.name,
        activity_type=act.activity_type,
        start_to_close_seconds=act.start_to_close.total_seconds(),
        heartbeat_seconds=(act.heartbeat.total_seconds() if act.heartbeat else None),
        retry_initial_interval_seconds=(act.retry_initial_interval.total_seconds()),
        retry_maximum_interval_seconds=(act.retry_maximum_interval.total_seconds()),
        retry_max_attempts=act.retry_max_attempts,
        activity_version=act.version,
        category=act.category,
        # Deep copy via JSON: the snapshot must not alias the request.
        input_mapping=(
            json.loads(json.dumps(input_mapping)) if input_mapping is not None else None
        ),
        non_retryable_error_types=(
            list(act.non_retryable_errors)
            if act.non_retryable_errors is not None
            else None
        ),
        retry_backoff_coefficient=act.retry_backoff_coefficient,
        schedule_to_close_seconds=(
            act.schedule_to_close.total_seconds() if act.schedule_to_close else None
        ),
        schedule_to_start_seconds=(
            act.schedule_to_start.total_seconds() if act.schedule_to_start else None
        ),
        # Wait for the activity's final outcome on cancellation when
        # it can learn of it (heartbeats), and for every step of a
        # Saga: compensations must not run while a forward step is
        # still in flight (a correction could precede the email).
        cancellation=CANCEL_WAIT if (act.heartbeat or saga) else None,
        retry_policy_id=act.retry.policy_id,
        timeout_policy_id=act.timeouts.policy_id,
        side_effects=act.side_effects,
        no_effect_error_types=list(act.no_effect_errors),
        compensation=comp_snapshot,
        # Module 2.2: frozen only when worker pools use separate queues, so
        # default deployments produce exactly the Module 2.1 snapshot.
        task_queue=(
            routes.queue_for(act.pool) if routes is not None and routes.split else None
        ),
    )


def build_snapshot(
    *,
    workflow_id: str,
    name: str,
    version: int,
    definition: WorkflowDefinition,
    routes: TaskRoutes | None = None,
) -> DefinitionSnapshot:
    """Resolve a definition into the immutable snapshot an execution runs."""
    activities = resolve_definition(definition)
    saga = any(step.compensation is not None for step in definition.steps)
    return DefinitionSnapshot(
        workflow_id=workflow_id,
        workflow_name=name,
        workflow_version=version,
        steps=[
            step_snapshot(
                step_id=step.id,
                act=act,
                input_mapping=step.input,
                compensation=resolve_compensation(step, act),
                saga=saga,
                routes=routes,
            )
            for step, act in zip(definition.steps, activities, strict=True)
        ],
        inputs=(
            {k: v.model_dump(mode="json") for k, v in definition.inputs.items()}
            if definition.inputs is not None
            else None
        ),
        snapshot_version=SNAPSHOT_VERSION,
    )


def _validate(model: type[BaseModel], payload: Any) -> dict[str, Any]:
    size = _json_size(payload)
    if size > MAX_EXECUTION_INPUT_BYTES:
        raise InputValidationError(
            [
                {
                    "type": "payload_too_large",
                    "loc": [],
                    "msg": f"Input is {size} bytes; the limit is "
                    f"{MAX_EXECUTION_INPUT_BYTES}. Store large artifacts "
                    "externally and pass a reference.",
                }
            ],
            message="Execution input is too large",
        )
    try:
        validated = model.model_validate(payload)
    except ValidationError as err:
        raise InputValidationError(
            err.errors(include_url=False, include_input=False)
        ) from None
    return validated.model_dump(mode="json")


def validate_payload(model: type[BaseModel], payload: Any) -> dict[str, Any]:
    """Validate an execution input against ``model`` (size-bounded)."""
    return _validate(model, payload)


def validate_initial_input(first: RegisteredActivity, payload: Any) -> dict[str, Any]:
    """Validate the execution input against the first step; return it normalised."""
    return _validate(first.input_model, payload)


def validate_execution_input(
    definition: WorkflowDefinition, first: RegisteredActivity, payload: Any
) -> dict[str, Any]:
    """Validate the execution input; return it normalised."""
    return _validate(execution_input_model(definition, first), payload)


def describe_input_schema(
    definition: WorkflowDefinition, first: RegisteredActivity
) -> str:
    model = execution_input_model(definition, first)
    if definition.inputs is not None:
        return "the workflow's declared inputs"
    if model is _NoInput:
        return "an empty object (this workflow declares no inputs)"
    return f"the first step's schema ({model.__name__})"
