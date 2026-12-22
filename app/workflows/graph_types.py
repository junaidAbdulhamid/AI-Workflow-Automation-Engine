"""Data contract between the API and GraphWorkflow (Module 2.2).

A graph snapshot is fully resolved before the workflow starts: node order,
dependencies, join policies, conditions, activity options (timeouts,
retries, compensation, task queue) and the immutable definitions of child
workflows are all frozen here. GraphWorkflow never reads the registry, the
database or any configuration, so replay always sees the same graph.

Plain dataclasses only: this module is imported by workflow code.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from app.workflows.dynamic_types import StepSnapshot

GRAPH_SNAPSHOT_VERSION = 4
CONTROL_SNAPSHOT_VERSION = 5
SNAPSHOT_KIND_GRAPH = "graph"

MAX_GRAPH_NODES = 50
MAX_DEPENDENCIES = 20
MAX_CONCURRENCY = 10
DEFAULT_CONCURRENCY = 4
MAX_NESTING_DEPTH = 3  # parent -> child -> grandchild

# Node kinds.
NODE_ACTIVITY = "activity"
NODE_CHILD = "child"
NODE_APPROVAL = "human_approval"

# Join policies: when a node with several dependencies may run.
JOIN_ALL = "all"  # every dependency completed; skipped if any was skipped
JOIN_ANY = "any"  # all dependencies settled and at least one completed

# Failure policies for the whole graph.
FAIL_FAST = "fail_fast"  # first failure cancels running nodes, skips the rest
FINISH_INDEPENDENT = "finish_independent"  # unaffected branches still finish

# Parent-close policies allowed for child workflows (abandon is not offered:
# an orphaned child would outlive its parent's compensation).
PARENT_CLOSE_TERMINATE = "terminate"
PARENT_CLOSE_REQUEST_CANCEL = "request_cancel"

# Node states.
PENDING = "PENDING"
READY = "READY"
RUNNING = "RUNNING"
WAITING_APPROVAL = "WAITING_APPROVAL"
COMPLETED = "COMPLETED"
FAILED = "FAILED"
CANCELLED = "CANCELLED"
SKIPPED = "SKIPPED"
TERMINAL_STATES = frozenset({COMPLETED, FAILED, CANCELLED, SKIPPED})

# Why a node was skipped.
SKIP_CONDITION_FALSE = "condition_false"
SKIP_UPSTREAM_SKIPPED = "upstream_skipped"
SKIP_UPSTREAM_FAILED = "upstream_failed"
SKIP_ABORTED = "aborted"  # fail-fast or cancellation stopped the graph

# Error type the workflow fails with.
NODE_FAILED_ERROR = "NodeFailedError"


@dataclass
class ChildSnapshot:
    """An immutable, versioned workflow used as a node."""

    workflow_id: str  # the stored definition's UUID
    workflow_name: str
    workflow_version: int
    kind: str  # "steps" (DynamicWorkflow) or "graph" (GraphWorkflow)
    # The child's own resolved snapshot, as a dict (DefinitionSnapshot or
    # GraphSnapshot). Kept untyped so one field can hold either.
    definition: dict[str, Any]
    parent_close_policy: str = PARENT_CLOSE_TERMINATE
    # Overall bound for the child run (all of its nodes and retries).
    execution_timeout_seconds: float = 1800.0


@dataclass
class NodeSnapshot:
    id: str
    kind: str  # NODE_ACTIVITY or NODE_CHILD
    depends_on: list[str] = field(default_factory=list)
    join: str = JOIN_ALL
    when: dict[str, Any] | None = None
    # Field -> reference / literal / {"$coalesce": [references]}.
    input_mapping: dict[str, Any] = field(default_factory=dict)
    step: StepSnapshot | None = None  # activity nodes
    child: ChildSnapshot | None = None  # child workflow nodes

    approval: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> NodeSnapshot:
        values = dict(data)
        step = values.pop("step", None)
        child = values.pop("child", None)
        return cls(
            **values,
            step=StepSnapshot.from_dict(step) if step is not None else None,
            child=ChildSnapshot(**child) if child is not None else None,
        )


@dataclass
class GraphSnapshot:
    workflow_id: str
    workflow_name: str
    workflow_version: int
    # Topologically sorted (ties broken by definition order).
    nodes: list[NodeSnapshot] = field(default_factory=list)
    inputs: dict[str, Any] | None = None
    max_concurrency: int = DEFAULT_CONCURRENCY
    failure_policy: str = FAIL_FAST
    # Node whose output is the workflow's output (None: every sink node's).
    output_node: str | None = None
    capabilities: list[str] = field(default_factory=list)
    nesting_depth: int = 0  # 0 for a top-level execution
    kind: str = SNAPSHOT_KIND_GRAPH
    snapshot_version: int = GRAPH_SNAPSHOT_VERSION

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> GraphSnapshot:
        values = dict(data)
        nodes = values.pop("nodes")
        return cls(**values, nodes=[NodeSnapshot.from_dict(n) for n in nodes])


@dataclass
class GraphWorkflowInput:
    execution_id: str
    definition: GraphSnapshot
    input: dict[str, Any]
    budget_id: str | None = None
    lifetime_seconds: float | None = None
    owner: str | None = None
    capture_lineage: bool = False


@dataclass
class NodeState:
    """What the API exposes per node (also returned by the ``graph`` query)."""

    node_id: str
    kind: str
    status: str = PENDING
    depends_on: list[str] = field(default_factory=list)
    activity: str | None = None
    task_queue: str | None = None
    # Branching: the condition's outcome (None = node has no condition).
    condition_result: bool | None = None
    skip_reason: str | None = None
    child_workflow_id: str | None = None
    error: dict[str, Any] | None = None
    started_seq: int | None = None  # order of starts (deterministic counter)
    finished_seq: int | None = None  # order of completions
    # Execution generation that produced the node's current output (0 = the
    # original run; a reused output keeps the generation it came from).
    generation: int = 0


@dataclass
class GraphWorkflowResult:
    execution_id: str
    nodes: list[NodeState]
    # Outputs of completed nodes, by node ID.
    outputs: dict[str, dict[str, Any]]
    # The output node's output, or {sink id: output} for every completed sink.
    output: dict[str, Any]
    # Selected-output generation the result is consistent with (0 = original).
    generation: int = 0


def is_graph_snapshot(data: dict[str, Any]) -> bool:
    return data.get("kind") == SNAPSHOT_KIND_GRAPH
