"""Graph (DAG) workflow definitions: schema, validation and compilation.

A graph definition lists ``nodes``. Each node runs one registered activity
or one existing, versioned workflow (a child workflow), and may declare

- ``depends_on``: the nodes that must settle first (explicit edges)
- ``join``: ``all`` (default) or ``any`` (see "Joins" below)
- ``when``: a declarative condition (app/workflows/conditions.py)
- ``input``: an input mapping (``$input.x``, ``$steps.<node>.path``,
  literals, and ``{"$coalesce": [refs]}`` after a branch join)
- ``compensation``: a registered compensating activity (Module 2.1)

Everything that can be checked before execution is checked here, and the
API refuses to submit anything that fails:

- duplicate node IDs, unknown/duplicate/self dependencies
- cycles (Kahn's topological sort; the cycle is named in the error)
- unknown activities or versions, disabled side effects, compensation-only
  activities used as nodes, unregistered compensations
- capabilities: every activity's permissions must be allowed by the server
  policy and, if the definition declares ``capabilities``, declared there.
  A child workflow can never need more than its parent may use.
- input mappings: syntax, unknown fields, type compatibility, missing
  required fields, and *reachability*: a plain reference must name a node
  that is guaranteed to have completed whenever this node runs (a
  dependency, transitively, that cannot have been skipped). References to
  nodes that may have been skipped are only allowed inside ``$coalesce``.
- conditions: grammar, operators, literal types, references to upstream
  nodes only, operator/field type compatibility
- joins: ``any`` needs at least two dependencies
- limits: node count, dependencies per node, concurrency, nesting depth,
  total nodes including children
- child workflows: exist at the pinned version, are owned by the same owner
  or shared, are not recursive (the name appears nowhere up the chain), do
  not exceed the nesting depth, and are themselves valid.

Compilation produces a ``GraphSnapshot`` (app/workflows/graph_types.py) with
the nodes in a deterministic topological order and every child's own
snapshot embedded. The workflow reads nothing else.

Joins and skipping
------------------
- ``all``: the node runs when every dependency completed. If any dependency
  was skipped, the node is skipped too (``upstream_skipped``); this is how
  a branch's whole subtree is skipped.
- ``any``: the node waits until every dependency has settled, then runs if
  at least one completed; it is skipped only if all were skipped. Used to
  merge the branches of a condition.
- With ``fail_fast`` a failure stops the graph. With ``finish_independent``
  the failed node's dependents are skipped (``upstream_failed``) while
  unrelated branches finish; the execution still fails at the end.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from dataclasses import asdict, dataclass, field, replace
from types import MappingProxyType
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    SerializerFunctionWrapHandler,
    Tag,
    TypeAdapter,
    field_validator,
    model_serializer,
    model_validator,
)

from app.registry.activities import (
    ACTIVITY_REGISTRY,
    ACTIVITY_VERSIONS,
    RegisteredActivity,
    all_permissions,
    get_activity,
    side_effects_allowed,
)
from app.registry.definitions import (
    INPUT_NAME_PATTERN,
    MAX_DECLARED_INPUTS,
    MAX_MAPPING_BYTES,
    MAX_MAPPING_FIELDS,
    STEP_ID_PATTERN,
    CompensationRef,
    DefinitionIssue,
    DefinitionValidationError,
    InputFieldSpec,
    NoInput,
    WorkflowDefinition,
    _compensation_issues,
    _json_size,
    build_snapshot,
    declared_input_model,
    execution_input_model,
    resolve_compensation,
    resolve_definition,
    step_snapshot,
)
from app.registry.mapping_check import Shape, check_mapping, reference_shape
from app.registry.routing import TaskRoutes
from app.workflows import conditions
from app.workflows.graph_mapping import COALESCE, coalesce_problem
from app.workflows.graph_types import (
    CONTROL_SNAPSHOT_VERSION,
    DEFAULT_CONCURRENCY,
    GRAPH_SNAPSHOT_VERSION,
    MAX_CONCURRENCY,
    MAX_DEPENDENCIES,
    MAX_GRAPH_NODES,
    MAX_NESTING_DEPTH,
    NODE_ACTIVITY,
    NODE_APPROVAL,
    NODE_CHILD,
    ChildSnapshot,
    GraphSnapshot,
    NodeSnapshot,
)
from app.workflows.mapping import MappingSyntaxError, is_reference, parse_reference

WORKFLOW_NAME_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9 ._-]{0,99}$"
OWNER_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._@-]{0,99}$"
DEFAULT_OWNER = "local"
MAX_TOTAL_NODES = 200  # a graph plus every nested child's nodes/steps
MAX_CAPABILITIES = 20

# A child workflow's output is a free-form object (fields checked at run time
# by whichever activity consumes them).
CHILD_OUTPUT_SHAPE = Shape("map")

KIND_STEPS = "steps"
KIND_GRAPH = "graph"


# --------------------------------------------------------------------- schema


class ChildWorkflowRef(BaseModel):
    """An existing workflow, pinned to one immutable version."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(pattern=WORKFLOW_NAME_PATTERN)
    version: int = Field(
        ge=1, le=100_000, description="Pinned version (versions are immutable)."
    )
    parent_close_policy: Literal["terminate", "request_cancel"] = Field(
        default="terminate",
        description="What happens to the child if the parent closes first.",
    )
    execution_timeout_seconds: float = Field(default=1800, ge=10, le=7200)


class HumanApproval(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reviewers: list[Annotated[str, Field(pattern=OWNER_PATTERN)]] = Field(
        default_factory=list, max_length=20
    )
    deadline_seconds: int = Field(gt=0, le=30 * 86400)
    allow_edit: bool = False
    editable_fields: list[str] | None = Field(
        default=None, max_length=MAX_DECLARED_INPUTS
    )
    on_rejection: Literal["fail", "skip"] = "fail"
    on_expiration: Literal["fail", "skip"] = "fail"
    fields: dict[Annotated[str, Field(pattern=INPUT_NAME_PATTERN)], InputFieldSpec] = (
        Field(min_length=1, max_length=MAX_DECLARED_INPUTS)
    )

    @model_validator(mode="after")
    def _editable_fields(self) -> HumanApproval:
        if self.editable_fields is not None and (
            not self.allow_edit or set(self.editable_fields) - self.fields.keys()
        ):
            raise ValueError(
                "editable_fields must name declared fields and require allow_edit"
            )
        return self


class AgentIntegrity(BaseModel):
    """Explicit, non-secret deployment version identifiers and configuration bindings."""

    model_config = ConfigDict(extra="forbid")
    implementation: str = Field(min_length=1, max_length=128)
    prompt_version: str = Field(min_length=1, max_length=128)
    model_identifier: str = Field(min_length=1, max_length=128)
    inference_settings_version: str = Field(min_length=1, max_length=128)
    output_schema_version: str = Field(min_length=1, max_length=128)
    tools: dict[str, str]
    external_versions: dict[str, str]
    bindings: dict[str, str] = Field(default_factory=dict)


class GraphNode(BaseModel):
    integrity: AgentIntegrity | None = None
    model_config = ConfigDict(extra="forbid")

    id: str = Field(
        pattern=STEP_ID_PATTERN,
        description="Unique node ID: lowercase letter, then [a-z0-9_-], max 63.",
    )
    activity: str | None = Field(default=None, min_length=1, max_length=100)
    version: int | None = Field(default=None, ge=1, le=1000)
    workflow: ChildWorkflowRef | None = Field(
        default=None, description="Run an existing workflow as a child instead."
    )
    human_approval: HumanApproval | None = None
    depends_on: list[str] = Field(default_factory=list, max_length=MAX_DEPENDENCIES)
    join: Literal["all", "any"] = "all"
    when: dict[str, Any] | None = Field(
        default=None, description="Declarative condition; false -> node skipped."
    )
    input: dict[str, Any] = Field(default_factory=dict)
    compensation: CompensationRef | None = None

    @field_validator("input")
    @classmethod
    def _bounded_mapping(cls, value: dict[str, Any]) -> dict[str, Any]:
        if len(value) > MAX_MAPPING_FIELDS:
            raise ValueError(f"at most {MAX_MAPPING_FIELDS} mapped fields")
        if _json_size(value) > MAX_MAPPING_BYTES:
            raise ValueError(f"mapping is larger than {MAX_MAPPING_BYTES} bytes")
        return value

    @field_validator("when")
    @classmethod
    def _bounded_condition(cls, value: dict[str, Any] | None) -> dict[str, Any] | None:
        if value is not None and _json_size(value) > MAX_MAPPING_BYTES:
            raise ValueError(f"condition is larger than {MAX_MAPPING_BYTES} bytes")
        return value

    @model_validator(mode="after")
    def _one_target(self) -> GraphNode:
        if (
            sum(
                target is not None
                for target in (self.activity, self.workflow, self.human_approval)
            )
            != 1
        ):
            raise ValueError(
                "set exactly one of 'activity', 'workflow', or 'human_approval'"
            )
        if self.human_approval is not None and (
            self.version is not None or self.compensation is not None
        ):
            raise ValueError(
                "approval nodes cannot declare activity versions or compensation"
            )
        if self.workflow is not None and self.version is not None:
            raise ValueError("'version' pins an activity; use 'workflow.version'")
        if self.workflow is not None and self.compensation is not None:
            raise ValueError(
                "child workflows cannot declare a compensation; declare "
                "compensations on the child's own steps"
            )
        return self

    @model_serializer(mode="wrap")
    def _omit_defaults(self, handler: SerializerFunctionWrapHandler) -> Any:
        data = handler(self)
        for key in (
            "activity",
            "version",
            "workflow",
            "when",
            "compensation",
            "human_approval",
            "integrity",
        ):
            if data.get(key) is None:
                data.pop(key, None)
        if not data.get("depends_on"):
            data.pop("depends_on", None)
        if data.get("join") == "all":
            data.pop("join", None)
        if not data.get("input"):
            data.pop("input", None)
        return data


class GraphDefinition(BaseModel):
    configuration: dict[str, Any] | None = None
    model_config = ConfigDict(extra="forbid")

    inputs: dict[str, InputFieldSpec] | None = None
    nodes: list[GraphNode] = Field(min_length=1, max_length=MAX_GRAPH_NODES)
    max_concurrency: int = Field(default=DEFAULT_CONCURRENCY, ge=1, le=MAX_CONCURRENCY)
    failure_policy: Literal["fail_fast", "finish_independent"] = "fail_fast"
    output: str | None = Field(
        default=None,
        pattern=STEP_ID_PATTERN,
        description="Node whose output is the workflow output (default: sinks).",
    )
    capabilities: list[str] | None = Field(
        default=None,
        max_length=MAX_CAPABILITIES,
        description="Permissions this workflow may use (e.g. 'llm:invoke').",
    )

    @field_validator("inputs")
    @classmethod
    def _input_names(
        cls, value: dict[str, InputFieldSpec] | None
    ) -> dict[str, InputFieldSpec] | None:
        if value is None:
            return None
        if not 1 <= len(value) <= MAX_DECLARED_INPUTS:
            raise ValueError(f"declare 1-{MAX_DECLARED_INPUTS} inputs (or omit)")
        import re

        bad = [k for k in value if not re.match(INPUT_NAME_PATTERN, k)]
        if bad:
            raise ValueError(f"invalid input name(s): {', '.join(sorted(bad))}")
        return value

    @model_serializer(mode="wrap")
    def _omit_unset(self, handler: SerializerFunctionWrapHandler) -> Any:
        data = handler(self)
        for key in ("inputs", "output", "capabilities", "configuration"):
            if data.get(key) is None:
                data.pop(key, None)
        return data


def _definition_kind(value: Any) -> str:
    if isinstance(value, dict):
        return KIND_GRAPH if "nodes" in value else KIND_STEPS
    return KIND_GRAPH if isinstance(value, GraphDefinition) else KIND_STEPS


# What the API accepts and stores: a step list (Module 1.2-2.1) or a graph.
AnyDefinition = Annotated[
    Annotated[WorkflowDefinition, Tag(KIND_STEPS)]
    | Annotated[GraphDefinition, Tag(KIND_GRAPH)],
    Discriminator(_definition_kind),
]
_ANY_DEFINITION: TypeAdapter[WorkflowDefinition | GraphDefinition] = TypeAdapter(
    AnyDefinition
)


def parse_definition(data: Any) -> WorkflowDefinition | GraphDefinition:
    return _ANY_DEFINITION.validate_python(data)


def definition_kind(definition: WorkflowDefinition | GraphDefinition) -> str:
    return _definition_kind(definition)


# -------------------------------------------------------------------- context


@dataclass(frozen=True)
class StoredWorkflow:
    """A persisted workflow version, as the compiler needs it."""

    id: str
    name: str
    version: int
    owner: str
    shared: bool
    definition: dict[str, Any]


@dataclass(frozen=True)
class CompileContext:
    owner: str = DEFAULT_OWNER
    # Every workflow version this graph (transitively) references.
    children: Mapping[tuple[str, int], StoredWorkflow] = field(
        default_factory=lambda: MappingProxyType({})
    )
    # Server capability policy (None: every registered permission).
    allowed_capabilities: frozenset[str] | None = None
    routes: TaskRoutes | None = None
    chain: tuple[str, ...] = ()  # names of the enclosing workflows
    depth: int = 0


def child_refs(
    definition: WorkflowDefinition | GraphDefinition,
) -> list[tuple[str, int]]:
    """The (name, version) pairs a definition references directly."""
    if not isinstance(definition, GraphDefinition):
        return []
    return [
        (n.workflow.name, n.workflow.version)
        for n in definition.nodes
        if n.workflow is not None
    ]


# ------------------------------------------------------------------ structure


def _cycle(remaining: set[str], deps: dict[str, list[str]]) -> list[str]:
    """One cycle among ``remaining`` (nodes Kahn's algorithm could not order)."""
    start = min(remaining)
    path: list[str] = []
    seen: dict[str, int] = {}
    node = start
    while node not in seen:
        seen[node] = len(path)
        path.append(node)
        node = min(d for d in deps[node] if d in remaining)
    return [*path[seen[node] :], node]


def topological_order(definition: GraphDefinition) -> tuple[list[int], list[str]]:
    """(order of node indexes, cycle) using Kahn's algorithm.

    Ties are broken by definition order, so the order is deterministic and
    a sequential-looking definition keeps its order. ``cycle`` is empty when
    the graph is acyclic. Assumes IDs and dependencies are valid.
    """
    nodes = definition.nodes
    index = {n.id: i for i, n in enumerate(nodes)}
    deps = {n.id: list(dict.fromkeys(n.depends_on)) for n in nodes}
    indegree = {n.id: len(deps[n.id]) for n in nodes}
    dependents: dict[str, list[str]] = {n.id: [] for n in nodes}
    for n in nodes:
        for d in deps[n.id]:
            dependents[d].append(n.id)
    ready = sorted((index[i] for i, k in indegree.items() if k == 0))
    order: list[int] = []
    while ready:
        current = ready.pop(0)
        order.append(current)
        for nxt in dependents[nodes[current].id]:
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                ready.append(index[nxt])
                ready.sort()
    if len(order) == len(nodes):
        return order, []
    remaining = {n.id for n in nodes} - {nodes[i].id for i in order}
    return order, _cycle(remaining, deps)


def _structure_issues(definition: GraphDefinition) -> list[DefinitionIssue]:
    issues: list[DefinitionIssue] = []
    ids = [n.id for n in definition.nodes]
    seen: set[str] = set()
    for i, node_id in enumerate(ids):
        if node_id in seen:
            issues.append(
                DefinitionIssue(
                    f"nodes[{i}].id",
                    "duplicate_node_id",
                    f"Duplicate node id {node_id!r}",
                )
            )
        seen.add(node_id)
    known = set(ids)
    for i, node in enumerate(definition.nodes):
        loc = f"nodes[{i}].depends_on"
        if len(set(node.depends_on)) != len(node.depends_on):
            issues.append(
                DefinitionIssue(loc, "duplicate_dependency", "Dependency listed twice")
            )
        for dep in node.depends_on:
            if dep == node.id:
                issues.append(
                    DefinitionIssue(
                        loc, "self_dependency", f"Node {node.id!r} depends on itself"
                    )
                )
            elif dep not in known:
                issues.append(
                    DefinitionIssue(
                        loc,
                        "missing_dependency",
                        f"Node {node.id!r} depends on unknown node {dep!r}",
                    )
                )
        if node.join == "any" and len(set(node.depends_on)) < 2:
            issues.append(
                DefinitionIssue(
                    f"nodes[{i}].join",
                    "invalid_join",
                    "join 'any' merges branches and needs at least two dependencies",
                )
            )
    if definition.output is not None and definition.output not in known:
        issues.append(
            DefinitionIssue(
                "output",
                "unknown_output_node",
                f"Output node {definition.output!r} does not exist",
            )
        )
    if issues:
        return issues
    _, cycle = topological_order(definition)
    if cycle:
        issues.append(
            DefinitionIssue(
                "nodes",
                "circular_dependency",
                "Circular dependency: " + " -> ".join(cycle),
            )
        )
    return issues


@dataclass
class _Reachability:
    ancestors: dict[str, set[str]]
    maybe_skipped: dict[str, bool]
    guaranteed: dict[str, set[str]]  # completed whenever the node runs


def _reachability(definition: GraphDefinition, order: list[int]) -> _Reachability:
    nodes = definition.nodes
    ancestors: dict[str, set[str]] = {}
    maybe_skipped: dict[str, bool] = {}
    guaranteed: dict[str, set[str]] = {}
    for i in order:
        node = nodes[i]
        deps = node.depends_on
        ancestors[node.id] = set().union(*({d} | ancestors[d] for d in deps))
        skippable = [maybe_skipped[d] for d in deps]
        if node.join == "any":
            via_deps = all(skippable)
        else:
            via_deps = any(skippable)
        approval = node.human_approval
        skippable_approval = approval is not None and (
            approval.on_rejection == "skip" or approval.on_expiration == "skip"
        )
        maybe_skipped[node.id] = (
            node.when is not None or skippable_approval or (bool(deps) and via_deps)
        )
        per_dep = [{d} | guaranteed[d] for d in deps]
        if not per_dep:
            sure: set[str] = set()
        elif node.join == "any":
            sure = set.intersection(*per_dep)
        else:
            sure = set().union(*per_dep)
        # Ancestors that can never be skipped have always completed.
        sure |= {a for a in ancestors[node.id] if not maybe_skipped[a]}
        guaranteed[node.id] = sure
    return _Reachability(ancestors, maybe_skipped, guaranteed)


# ------------------------------------------------------------------- helpers


def _leaves(condition: Any) -> Iterator[dict[str, Any]]:
    if not isinstance(condition, dict):
        return
    for key in ("all", "any"):
        if key in condition and isinstance(condition[key], list):
            for item in condition[key]:
                yield from _leaves(item)
            return
    if "not" in condition:
        yield from _leaves(condition["not"])
    elif "ref" in condition:
        yield condition


_OP_KINDS = {
    "gt": {"integer", "number", "string"},
    "gte": {"integer", "number", "string"},
    "lt": {"integer", "number", "string"},
    "lte": {"integer", "number", "string"},
    "contains": {"string", "list"},
    "empty": {"string", "list", "map", "object"},
    "not_empty": {"string", "list", "map", "object"},
}


def _activity_issues(
    i: int, node: GraphNode
) -> tuple[RegisteredActivity | None, list[DefinitionIssue]]:
    assert node.activity is not None
    loc = f"nodes[{i}]"
    act = get_activity(node.activity, node.version)
    if act is None:
        if node.activity in ACTIVITY_REGISTRY:
            versions = sorted(v for (n, v) in ACTIVITY_VERSIONS if n == node.activity)
            return None, [
                DefinitionIssue(
                    f"{loc}.version",
                    "unknown_activity_version",
                    f"Activity {node.activity!r} has no version {node.version}. "
                    f"Available: {', '.join(map(str, versions))}",
                )
            ]
        return None, [
            DefinitionIssue(
                f"{loc}.activity",
                "unknown_activity",
                f"Unknown activity {node.activity!r}. "
                f"Allowed: {', '.join(sorted(ACTIVITY_REGISTRY))}",
            )
        ]
    issues: list[DefinitionIssue] = []
    if not side_effects_allowed(act):
        issues.append(
            DefinitionIssue(
                f"{loc}.activity",
                "side_effects_disabled",
                f"Activity {node.activity!r} has external side effects, which are "
                "disabled until idempotency and authorization exist",
            )
        )
    elif act.role == "compensation":
        issues.append(
            DefinitionIssue(
                f"{loc}.activity",
                "compensation_only_activity",
                f"Activity {node.activity!r} is a compensation; attach it to a "
                "node with 'compensation' instead of running it as a node",
            )
        )
    if node.compensation is not None:
        for issue in _compensation_issues(i, node, act):  # type: ignore[arg-type]
            issues.append(
                DefinitionIssue(
                    issue.loc.replace("steps[", "nodes[", 1), issue.code, issue.message
                )
            )
    return act, issues


def _count_nodes(snapshot: dict[str, Any]) -> int:
    if "nodes" not in snapshot:
        return len(snapshot.get("steps", []))
    total = 0
    for node in snapshot["nodes"]:
        total += 1
        child = node.get("child")
        if child is not None:
            total += _count_nodes(child["definition"])
    return total


def graph_input_model(definition: GraphDefinition) -> type[BaseModel]:
    """The schema a graph's execution input is validated against."""
    if definition.inputs is not None:
        return declared_input_model(definition.inputs)
    return NoInput


def _steps_capabilities(definition: WorkflowDefinition) -> set[str]:
    return {p for act in resolve_definition(definition) for p in act.permissions}


# ------------------------------------------------------------------ children


@dataclass
class _ResolvedChild:
    snapshot: ChildSnapshot
    input_model: type[BaseModel]
    capabilities: set[str]


def _child_issues(
    i: int,
    node: GraphNode,
    *,
    parent_name: str,
    ctx: CompileContext,
    capability_limit: frozenset[str],
) -> tuple[_ResolvedChild | None, list[DefinitionIssue]]:
    ref = node.workflow
    assert ref is not None
    loc = f"nodes[{i}].workflow"
    label = f"{ref.name!r} v{ref.version}"
    if ref.name == parent_name or ref.name in ctx.chain:
        chain = " -> ".join([*ctx.chain, parent_name, ref.name])
        return None, [
            DefinitionIssue(
                loc,
                "recursive_child_workflow",
                f"Workflow {ref.name!r} would run itself: {chain}",
            )
        ]
    if ctx.depth + 1 > MAX_NESTING_DEPTH:
        return None, [
            DefinitionIssue(
                loc,
                "nesting_too_deep",
                f"Child workflows nest at most {MAX_NESTING_DEPTH} levels deep",
            )
        ]
    stored = ctx.children.get((ref.name, ref.version))
    if stored is None:
        return None, [
            DefinitionIssue(
                loc, "unknown_child_workflow", f"Workflow {label} does not exist"
            )
        ]
    if stored.owner != ctx.owner and not stored.shared:
        return None, [
            DefinitionIssue(
                loc,
                "child_not_accessible",
                f"Workflow {label} belongs to another owner and is not shared",
            )
        ]
    child_ctx = replace(
        ctx, owner=stored.owner, chain=(*ctx.chain, parent_name), depth=ctx.depth + 1
    )
    try:
        definition = parse_definition(stored.definition)
        if isinstance(definition, GraphDefinition):
            graph = compile_graph(
                definition,
                workflow_id=stored.id,
                name=stored.name,
                version=stored.version,
                ctx=child_ctx,
            )
            child_dict = asdict(graph)
            kind = KIND_GRAPH
            capabilities = set(graph.capabilities)
            input_model = graph_input_model(definition)
        else:
            steps = build_snapshot(
                workflow_id=stored.id,
                name=stored.name,
                version=stored.version,
                definition=definition,
                routes=ctx.routes,
            )
            child_dict = asdict(steps)
            kind = KIND_STEPS
            capabilities = _steps_capabilities(definition)
            first = get_activity(
                steps.steps[0].activity, steps.steps[0].activity_version
            )
            assert first is not None
            input_model = execution_input_model(definition, first)
    except DefinitionValidationError as err:
        return None, [
            DefinitionIssue(
                loc,
                "invalid_child_workflow",
                f"Workflow {label} is not valid: "
                + "; ".join(f"{x.loc}: {x.message}" for x in err.issues[:5]),
            )
        ]
    escalation = sorted(capabilities - capability_limit)
    if escalation:
        return None, [
            DefinitionIssue(
                loc,
                "child_capability_escalation",
                f"Workflow {label} needs capabilities this workflow may not use: "
                + ", ".join(escalation),
            )
        ]
    return (
        _ResolvedChild(
            snapshot=ChildSnapshot(
                workflow_id=stored.id,
                workflow_name=stored.name,
                workflow_version=stored.version,
                kind=kind,
                definition=child_dict,
                parent_close_policy=ref.parent_close_policy,
                execution_timeout_seconds=ref.execution_timeout_seconds,
            ),
            input_model=input_model,
            capabilities=capabilities,
        ),
        [],
    )


# ------------------------------------------------------------------- mapping


def _scope_problem(
    text: str,
    *,
    node_id: str,
    known: set[str],
    ancestors: set[str],
    guaranteed: set[str] | None,
) -> tuple[str, str] | None:
    """(code, message) if a reference points outside what the node may read."""
    try:
        ref = parse_reference(text)
    except MappingSyntaxError as err:
        return "invalid_reference", str(err)
    if ref.root != "steps":
        return None
    target = ref.step_id
    if target not in known:
        return "unknown_step", f"{text}: no node {target!r}"
    if target not in ancestors:
        return (
            "reference_not_upstream",
            (
                f"{text}: {target!r} is not upstream of {node_id!r} (add it to "
                "depends_on, directly or transitively)"
            ),
        )
    if guaranteed is not None and target not in guaranteed:
        return (
            "reference_may_be_skipped",
            (
                f"{text}: {target!r} may be skipped when {node_id!r} runs; depend "
                f"on it with join 'all', or use {{'{COALESCE}': [...]}} to fall back"
            ),
        )
    return None


def _mapping_issues(
    i: int,
    node: GraphNode,
    *,
    target_model: type[BaseModel],
    input_shape: Shape | None,
    known: set[str],
    reach: _Reachability,
    output_shapes: dict[str, type[BaseModel] | Shape],
) -> list[DefinitionIssue]:
    loc = f"nodes[{i}].input"
    issues: list[DefinitionIssue] = []
    ancestors = reach.ancestors[node.id]
    guaranteed = reach.guaranteed[node.id]
    prior = {a: output_shapes[a] for a in ancestors if a in output_shapes}
    plain: dict[str, Any] = {}
    alternates: list[tuple[str, str]] = []
    excluded: set[str] = set()

    for name, value in node.input.items():
        if isinstance(value, dict) and COALESCE in value:
            problem = coalesce_problem(value)
            if problem:
                issues.append(
                    DefinitionIssue(f"{loc}.{name}", "invalid_coalesce", problem)
                )
                excluded.add(name)
                continue
            refs = value[COALESCE]
            bad = False
            for text in refs:
                scope = _scope_problem(
                    text,
                    node_id=node.id,
                    known=known,
                    ancestors=ancestors,
                    guaranteed=None,
                )
                if scope:
                    issues.append(DefinitionIssue(f"{loc}.{name}", *scope))
                    bad = True
            if bad:
                excluded.add(name)
                continue
            plain[name] = refs[0]
            alternates += [(name, r) for r in refs[1:]]
        elif is_reference(value):
            scope = _scope_problem(
                value,
                node_id=node.id,
                known=known,
                ancestors=ancestors,
                guaranteed=guaranteed,
            )
            if scope:
                issues.append(DefinitionIssue(f"{loc}.{name}", *scope))
                excluded.add(name)
                continue
            plain[name] = value
        else:
            plain[name] = value

    def run(mapping: dict[str, Any], only: str | None = None) -> None:
        for problem in check_mapping(
            mapping,
            target_model=target_model,
            input_shape=input_shape,
            prior_outputs=prior,
            later_steps=set(),
        ):
            if problem.code == "missing_input_field" and (
                only is not None or problem.field in excluded
            ):
                continue
            if only is not None and problem.field != only:
                continue
            where = f"{loc}.{problem.field}" if problem.field else loc
            issues.append(DefinitionIssue(where, problem.code, problem.message))

    run(plain)
    for name, text in alternates:
        run({name: text}, only=name)
    return issues


def _condition_issues(
    i: int,
    node: GraphNode,
    *,
    input_shape: Shape | None,
    known: set[str],
    reach: _Reachability,
    output_shapes: dict[str, type[BaseModel] | Shape],
) -> list[DefinitionIssue]:
    assert node.when is not None
    loc = f"nodes[{i}].when"
    issues = [
        DefinitionIssue(
            loc + p.path.removeprefix("when"), "invalid_condition", p.message
        )
        for p in conditions.check_condition(node.when)
    ]
    if issues:
        return issues
    ancestors = reach.ancestors[node.id]
    prior = {a: output_shapes[a] for a in ancestors if a in output_shapes}
    for leaf in _leaves(node.when):
        text = leaf["ref"]
        # Conditions may read any upstream node: a skipped one has no value,
        # which the condition evaluates deterministically (see conditions.py).
        scope = _scope_problem(
            text, node_id=node.id, known=known, ancestors=ancestors, guaranteed=None
        )
        if scope:
            issues.append(DefinitionIssue(loc, *scope))
            continue
        shape, problem = reference_shape(
            parse_reference(text), input_shape=input_shape, prior_outputs=prior
        )
        if problem:
            issues.append(DefinitionIssue(loc, "invalid_condition_reference", problem))
            continue
        assert shape is not None
        kinds = _OP_KINDS.get(leaf["op"])
        if kinds is not None and shape.kind != "any" and shape.kind not in kinds:
            issues.append(
                DefinitionIssue(
                    loc,
                    "condition_type_mismatch",
                    f"'{leaf['op']}' cannot apply to {text} ({shape.describe()})",
                )
            )
    return issues


# ------------------------------------------------------------------- compile


def compile_graph(
    definition: GraphDefinition,
    *,
    workflow_id: str,
    name: str,
    version: int,
    ctx: CompileContext | None = None,
) -> GraphSnapshot:
    """Validate a graph completely and freeze it. Raises DefinitionValidationError."""
    ctx = ctx or CompileContext()
    from app.services.recovery import lookup

    resolved = []
    for node in definition.nodes:
        mapping = dict(node.input)
        if node.integrity:
            for input_field, path in node.integrity.bindings.items():
                try:
                    value = lookup(definition.configuration or {}, path)
                except (KeyError, ValueError, IndexError, TypeError):
                    raise DefinitionValidationError(
                        [
                            DefinitionIssue(
                                node.id, "invalid_binding", "Unknown configuration path"
                            )
                        ]
                    ) from None
                if input_field in mapping or (
                    isinstance(value, dict) and COALESCE in value
                ):
                    raise DefinitionValidationError(
                        [
                            DefinitionIssue(
                                node.id,
                                "invalid_binding",
                                "Ambiguous configuration binding",
                            )
                        ]
                    )
                mapping[input_field] = (
                    "$" + value
                    if isinstance(value, str) and value.startswith("$")
                    else value
                )
        resolved.append(node.model_copy(update={"input": mapping}))
    definition = definition.model_copy(update={"nodes": resolved})
    issues = _structure_issues(definition)
    known = {n.id for n in definition.nodes}

    registered = all_permissions()
    allowed = (
        ctx.allowed_capabilities if ctx.allowed_capabilities is not None else registered
    )
    declared = (
        frozenset(definition.capabilities)
        if definition.capabilities is not None
        else None
    )
    if declared is not None:
        for cap in sorted(declared):
            if cap not in registered:
                issues.append(
                    DefinitionIssue(
                        "capabilities",
                        "unknown_capability",
                        f"Unknown capability {cap!r}. Known: {', '.join(sorted(registered))}",
                    )
                )
            elif cap not in allowed:
                issues.append(
                    DefinitionIssue(
                        "capabilities",
                        "capability_not_allowed",
                        f"Capability {cap!r} is not allowed by the server policy",
                    )
                )
    limit = (declared if declared is not None else allowed) & allowed

    activities: dict[str, RegisteredActivity] = {}
    children: dict[str, _ResolvedChild] = {}
    effective: set[str] = set()
    for i, node in enumerate(definition.nodes):
        if node.activity is not None:
            act, found = _activity_issues(i, node)
            issues += found
            if act is None:
                continue
            activities[node.id] = act
            for cap in sorted(act.permissions):
                if cap not in allowed:
                    issues.append(
                        DefinitionIssue(
                            f"nodes[{i}].activity",
                            "capability_not_allowed",
                            f"{act.name!r} needs {cap!r}, which the server policy "
                            "does not allow",
                        )
                    )
                elif declared is not None and cap not in declared:
                    issues.append(
                        DefinitionIssue(
                            f"nodes[{i}].activity",
                            "capability_not_declared",
                            f"{act.name!r} needs {cap!r}; add it to 'capabilities'",
                        )
                    )
            effective |= act.permissions
        elif node.workflow is not None:
            child, found = _child_issues(
                i, node, parent_name=name, ctx=ctx, capability_limit=limit
            )
            issues += found
            if child is not None:
                children[node.id] = child
                effective |= child.capabilities

    structural = any(
        i.code
        in (
            "duplicate_node_id",
            "missing_dependency",
            "self_dependency",
            "duplicate_dependency",
            "circular_dependency",
        )
        for i in issues
    )
    if structural:
        raise DefinitionValidationError(issues)

    order, _ = topological_order(definition)
    reach = _reachability(definition, order)
    input_shape = (
        Shape("object", model=declared_input_model(definition.inputs))
        if definition.inputs is not None
        else None
    )
    approval_models = {
        n.id: declared_input_model(n.human_approval.fields)
        for n in definition.nodes
        if n.human_approval is not None
    }
    output_shapes: dict[str, type[BaseModel] | Shape] = {
        **approval_models,
        **{k: a.output_model for k, a in activities.items()},
        **{k: CHILD_OUTPUT_SHAPE for k in children},
    }
    for i, node in enumerate(definition.nodes):
        target: type[BaseModel] | None = None
        if node.id in activities:
            target = activities[node.id].input_model
        elif node.id in children:
            target = children[node.id].input_model
        elif node.id in approval_models:
            target = approval_models[node.id]
        if target is not None:
            issues += _mapping_issues(
                i,
                node,
                target_model=target,
                input_shape=input_shape,
                known=known,
                reach=reach,
                output_shapes=output_shapes,
            )
        if node.when is not None:
            issues += _condition_issues(
                i,
                node,
                input_shape=input_shape,
                known=known,
                reach=reach,
                output_shapes=output_shapes,
            )
    if issues:
        raise DefinitionValidationError(issues)

    saga = any(n.compensation is not None for n in definition.nodes)
    nodes: list[NodeSnapshot] = []
    for i in order:
        node = definition.nodes[i]
        mapping = json.loads(json.dumps(node.input))
        snapshot = NodeSnapshot(
            id=node.id,
            kind=(
                NODE_APPROVAL
                if node.human_approval is not None
                else NODE_ACTIVITY
                if node.activity is not None
                else NODE_CHILD
            ),
            depends_on=list(node.depends_on),
            join=node.join,
            when=json.loads(json.dumps(node.when)) if node.when is not None else None,
            input_mapping=mapping,
        )
        if node.id in activities:
            act = activities[node.id]
            snapshot.step = step_snapshot(
                step_id=node.id,
                act=act,
                input_mapping=mapping,
                compensation=resolve_compensation(node, act),  # type: ignore[arg-type]
                saga=saga,
                routes=ctx.routes,
            )
        elif node.human_approval is not None:
            snapshot.approval = node.human_approval.model_dump(mode="json")
        else:
            snapshot.child = children[node.id].snapshot
        nodes.append(snapshot)

    graph = GraphSnapshot(
        workflow_id=workflow_id,
        workflow_name=name,
        workflow_version=version,
        nodes=nodes,
        inputs=(
            {k: v.model_dump(mode="json") for k, v in definition.inputs.items()}
            if definition.inputs is not None
            else None
        ),
        max_concurrency=definition.max_concurrency,
        failure_policy=definition.failure_policy,
        output_node=definition.output,
        capabilities=sorted(declared if declared is not None else effective),
        nesting_depth=ctx.depth,
        snapshot_version=(
            CONTROL_SNAPSHOT_VERSION
            if any(
                n.approval is not None
                or (
                    n.child is not None
                    and n.child.definition.get("snapshot_version")
                    == CONTROL_SNAPSHOT_VERSION
                )
                for n in nodes
            )
            else GRAPH_SNAPSHOT_VERSION
        ),
    )
    total = _count_nodes(asdict(graph))
    if total > MAX_TOTAL_NODES:
        raise DefinitionValidationError(
            [
                DefinitionIssue(
                    "nodes",
                    "too_many_nodes_total",
                    f"{total} nodes including child workflows; the limit is "
                    f"{MAX_TOTAL_NODES}",
                )
            ]
        )
    return graph


def describe_plan(snapshot: GraphSnapshot) -> dict[str, Any]:
    """Topological levels (what could run together) for the validate endpoint."""
    level: dict[str, int] = {}
    for node in snapshot.nodes:
        level[node.id] = 1 + max((level[d] for d in node.depends_on), default=-1)
    levels: list[list[str]] = []
    for node in snapshot.nodes:
        while len(levels) <= level[node.id]:
            levels.append([])
        levels[level[node.id]].append(node.id)
    return {
        "order": [n.id for n in snapshot.nodes],
        "levels": levels,
        "max_concurrency": snapshot.max_concurrency,
        "failure_policy": snapshot.failure_policy,
        "capabilities": snapshot.capabilities,
        "total_nodes": _count_nodes(asdict(snapshot)),
    }
