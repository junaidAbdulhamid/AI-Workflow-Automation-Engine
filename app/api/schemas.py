"""Request and response models for the HTTP API."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.registry.graph import AnyDefinition

WORKFLOW_NAME_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9 ._-]{0,99}$"


class CanvasPosition(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    x: float = Field(ge=-100000, le=100000)
    y: float = Field(ge=-100000, le=100000)


class CanvasEdgeLayout(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: str = Field(max_length=63)
    target: str = Field(max_length=63)
    condition: dict[str, Any] | None = None


class CanvasLayout(BaseModel):
    model_config = ConfigDict(extra="forbid")

    positions: dict[str, CanvasPosition] = Field(default_factory=dict, max_length=75)
    conditions: dict[str, dict[str, Any]] = Field(default_factory=dict, max_length=25)
    edges: list[CanvasEdgeLayout] | None = Field(default=None, max_length=300)
    node_guards: dict[str, dict[str, Any] | None] = Field(
        default_factory=dict, max_length=50
    )


class WorkflowCreate(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "example": {
                "name": "company-research",
                "definition": {
                    "steps": [
                        {"id": "research", "activity": "research_company"},
                        {"id": "analyze", "activity": "analyze_research"},
                        {"id": "report", "activity": "generate_report"},
                    ]
                },
            }
        },
    )

    name: str = Field(pattern=WORKFLOW_NAME_PATTERN)
    definition: AnyDefinition = Field(
        description="A step list ('steps') or, since Module 2.2, a graph ('nodes')."
    )
    layout: CanvasLayout | None = None
    shared: bool = Field(
        default=False,
        description="Let other owners reference this version as a child workflow.",
    )


class WorkflowValidate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(
        default="(unsaved)",
        pattern=WORKFLOW_NAME_PATTERN,
        description="The name it would be saved under (used for recursion checks).",
    )
    definition: AnyDefinition


class ValidationResultOut(BaseModel):
    valid: bool
    kind: str
    plan: dict[str, Any] | None = None


class WorkflowOut(BaseModel):
    parent_version_id: uuid.UUID | None = None
    id: uuid.UUID
    name: str
    version: int
    definition: AnyDefinition
    created_at: datetime
    updated_at: datetime
    # ---- Module 2.2 (additive) ----
    layout: CanvasLayout | None = None
    owner: str = "local"
    shared: bool = False


class WorkflowList(BaseModel):
    items: list[WorkflowOut]
    total: int
    limit: int
    offset: int


class ExecutionBudgetIn(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    llm_tokens: int | None = Field(default=None, ge=0, le=10**12)
    estimated_cost_micros: int | None = Field(default=None, ge=0, le=10**12)
    tool_calls: int | None = Field(default=None, ge=0, le=10**9)
    agent_iterations: int | None = Field(default=None, ge=0, le=10**9)
    active_seconds: int | None = Field(default=None, ge=1, le=86400 * 30)
    lifetime_seconds: int | None = Field(default=None, ge=1, le=86400 * 30)


class ExecuteRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={"example": {"input": {"company_name": "Acme Corp"}}},
    )

    input: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "Execution input; validated against the definition's declared "
            "'inputs', or the first step's schema if it declares none."
        ),
    )

    budget: ExecutionBudgetIn | None = None


class ExecutionLinks(BaseModel):
    self: str
    result: str
    temporal_ui: str


class ExecutionOut(BaseModel):
    execution_id: uuid.UUID
    workflow_id: uuid.UUID
    workflow_name: str
    workflow_version: int
    status: str = Field(
        description="Temporal status (RUNNING, COMPLETED, FAILED, ...) or "
        "PENDING_START / START_FAILED / NOT_FOUND / UNKNOWN."
    )
    temporal_workflow_id: str
    temporal_run_id: str | None
    input: dict[str, Any]
    definition_snapshot: dict[str, Any]
    start_error: str | None
    created_at: datetime
    updated_at: datetime
    temporal_started_at: datetime | None
    temporal_closed_at: datetime | None
    links: ExecutionLinks
    # ---- Module 2.2 (additive) ----
    kind: str = Field(default="steps", description="'steps' or 'graph'.")


class ExecutionList(BaseModel):
    items: list[ExecutionOut]
    total: int
    limit: int
    offset: int


class StepResultOut(BaseModel):
    step_id: str
    activity: str
    output: dict[str, Any]


class ExecutionResultData(BaseModel):
    steps: list[StepResultOut]
    output: dict[str, Any]
    # ---- Module 2.2 (graph executions only) ----
    nodes: list[dict[str, Any]] | None = None


class ExecutionErrorOut(BaseModel):
    type: str
    message: str | None
    details: Any = None


class ExecutionNodesOut(BaseModel):
    execution_id: uuid.UUID
    status: str
    source: str = Field(
        description="Where the states come from: 'query' (running), 'result', "
        "'failure', or 'unavailable' (no worker to answer the query)."
    )
    nodes: list[dict[str, Any]] | None
    dependencies: dict[str, list[str]]
    compensation: dict[str, Any] | None = None


class ActivityOut(BaseModel):
    name: str
    version: int
    latest: bool
    activity_type: str
    category: str
    description: str
    permissions: list[str]
    side_effects: str
    start_to_close_seconds: float
    heartbeat_seconds: float | None
    retry: dict[str, Any]
    input_schema: dict[str, Any]
    output_schema: dict[str, Any]
    # ---- Module 2.1 (additive) ----
    timeouts: dict[str, Any] | None = None
    role: str = "step"
    compensations: list[dict[str, Any]] = []
    idempotency: str | None = None
    mock_only: bool = False
    # ---- Module 2.2 (additive) ----
    pool: str = "data"


class ActivityList(BaseModel):
    items: list[ActivityOut]


class ExecutionResultOut(BaseModel):
    execution_id: uuid.UUID
    status: str
    finished: bool
    result: ExecutionResultData | None = None
    error: ExecutionErrorOut | None = None
