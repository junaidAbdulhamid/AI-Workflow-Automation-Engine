"""Declarative branch conditions (pure: imported by workflow code).

A condition is JSON data, never code. The grammar is closed:

    condition := {"all": [condition, ...]}            every one is true
               | {"any": [condition, ...]}            at least one is true
               | {"not": condition}
               | {"ref": "<reference>", "op": "<op>"[, "value": <literal>]}

``ref`` uses the input-mapping reference syntax (``$input.x`` or
``$steps.<node id>.<path>``, see app/workflows/mapping.py). Operators:

    eq, ne                  equality with a JSON literal
    gt, gte, lt, lte        numbers with numbers, strings with strings
    in, not_in              membership in a literal list
    contains                substring (string) or element (list)
    exists                  the referenced value is present (and not null)
    empty, not_empty        length of a string/list/object is (not) zero

Evaluation is total and deterministic: a reference that cannot be resolved
(the node was skipped, a field is missing, an index is out of range) has no
value. Every comparison with no value is false, ``exists`` is false and
``empty`` is false. Type mismatches (``gt`` between a string and a number,
``contains`` on a number) are false as well. There is no ``eval``, no
templates, no user-supplied code and no I/O: the result depends only on the
recorded outputs of completed nodes, so a replay selects the same branch.

Booleans are not numbers here: ``true`` never equals ``1`` and ordering
operators reject booleans.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from app.workflows.mapping import (
    MappingResolutionError,
    MappingSyntaxError,
    Reference,
    parse_reference,
    resolve_reference,
)

MAX_CONDITION_DEPTH = 5
MAX_CONDITION_LEAVES = 20
MAX_LITERAL_LIST = 50

COMPARE_OPS = frozenset({"eq", "ne", "gt", "gte", "lt", "lte"})
MEMBER_OPS = frozenset({"in", "not_in"})
UNARY_OPS = frozenset({"exists", "empty", "not_empty"})
OPERATORS = COMPARE_OPS | MEMBER_OPS | UNARY_OPS | {"contains"}
ORDERING_OPS = frozenset({"gt", "gte", "lt", "lte"})


class ConditionError(ValueError):
    """The condition does not follow the grammar (reported at validation)."""


@dataclass(frozen=True)
class ConditionIssue:
    path: str
    message: str


_MISSING = object()


def _is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _scalar(value: Any) -> bool:
    return value is None or isinstance(value, str | bool) or _is_number(value)


def references(condition: Any) -> list[Reference]:
    """Every reference in a (structurally valid) condition, in order."""
    found: list[Reference] = []

    def walk(node: Any) -> None:
        if not isinstance(node, dict):
            return
        if "all" in node or "any" in node:
            children = node["all"] if "all" in node else node["any"]
            for child in children if isinstance(children, list) else []:
                walk(child)
        elif "not" in node:
            walk(node["not"])
        elif "ref" in node:
            try:
                found.append(parse_reference(node["ref"]))
            except MappingSyntaxError:
                pass

    walk(condition)
    return found


def check_condition(condition: Any) -> list[ConditionIssue]:
    """Structural validation: grammar, operators, literal types and bounds."""
    issues: list[ConditionIssue] = []
    leaves = 0

    def walk(node: Any, path: str, depth: int) -> None:
        nonlocal leaves
        if depth > MAX_CONDITION_DEPTH:
            issues.append(
                ConditionIssue(path, f"nested deeper than {MAX_CONDITION_DEPTH}")
            )
            return
        if not isinstance(node, dict):
            issues.append(ConditionIssue(path, "a condition must be an object"))
            return
        keys = set(node)
        if keys in ({"all"}, {"any"}):
            (key,) = keys
            items = node[key]
            if not isinstance(items, list) or not items:
                issues.append(
                    ConditionIssue(f"{path}.{key}", "must be a non-empty list")
                )
                return
            for i, item in enumerate(items):
                walk(item, f"{path}.{key}[{i}]", depth + 1)
            return
        if keys == {"not"}:
            walk(node["not"], f"{path}.not", depth + 1)
            return
        if "ref" not in keys or "op" not in keys or not keys <= {"ref", "op", "value"}:
            issues.append(
                ConditionIssue(
                    path,
                    "expected {'all': [...]}, {'any': [...]}, {'not': ...} or "
                    "{'ref': ..., 'op': ..., 'value': ...}",
                )
            )
            return
        leaves += 1
        ref, op = node["ref"], node["op"]
        if not isinstance(ref, str):
            issues.append(ConditionIssue(f"{path}.ref", "must be a reference string"))
        else:
            try:
                parse_reference(ref)
            except MappingSyntaxError as err:
                issues.append(ConditionIssue(f"{path}.ref", str(err)))
        if op not in OPERATORS:
            issues.append(
                ConditionIssue(
                    f"{path}.op",
                    f"unknown operator {op!r}; allowed: {', '.join(sorted(OPERATORS))}",
                )
            )
            return
        has_value = "value" in node
        value = node.get("value")
        if op in UNARY_OPS:
            if has_value:
                issues.append(ConditionIssue(path, f"'{op}' takes no 'value'"))
            return
        if not has_value:
            issues.append(ConditionIssue(path, f"'{op}' needs a 'value'"))
            return
        if op in MEMBER_OPS:
            if (
                not isinstance(value, list)
                or not value
                or len(value) > MAX_LITERAL_LIST
                or not all(_scalar(v) for v in value)
            ):
                issues.append(
                    ConditionIssue(
                        f"{path}.value",
                        f"'{op}' needs a list of 1-{MAX_LITERAL_LIST} scalar literals",
                    )
                )
        elif op in ORDERING_OPS:
            if not (_is_number(value) or isinstance(value, str)):
                issues.append(
                    ConditionIssue(
                        f"{path}.value", f"'{op}' compares with a number or a string"
                    )
                )
        elif not _scalar(value):
            issues.append(
                ConditionIssue(f"{path}.value", f"'{op}' needs a scalar literal")
            )

    walk(condition, "when", 1)
    if leaves > MAX_CONDITION_LEAVES:
        issues.append(
            ConditionIssue("when", f"at most {MAX_CONDITION_LEAVES} comparisons")
        )
    return issues


def _equal(left: Any, right: Any) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return isinstance(left, bool) and isinstance(right, bool) and left == right
    if _is_number(left) and _is_number(right):
        return bool(left == right)
    return type(left) is type(right) and left == right


def _compare(op: str, left: Any, right: Any) -> bool:
    if left is _MISSING:
        return False
    if op == "eq":
        return _equal(left, right)
    if op == "ne":
        return not _equal(left, right)
    comparable = (_is_number(left) and _is_number(right)) or (
        isinstance(left, str) and isinstance(right, str)
    )
    if not comparable:
        return False
    if op == "gt":
        return bool(left > right)
    if op == "gte":
        return bool(left >= right)
    if op == "lt":
        return bool(left < right)
    return bool(left <= right)


def _leaf(node: dict[str, Any], lookup) -> bool:
    op = node["op"]
    value = lookup(node["ref"])
    if op == "exists":
        return value is not _MISSING and value is not None
    if op in ("empty", "not_empty"):
        if not isinstance(value, str | list | dict):
            return False
        return (len(value) == 0) == (op == "empty")
    if value is _MISSING:
        return False
    if op in COMPARE_OPS:
        return _compare(op, value, node["value"])
    if op in MEMBER_OPS:
        member = any(_equal(value, candidate) for candidate in node["value"])
        return member if op == "in" else not member
    # contains
    needle = node["value"]
    if isinstance(value, str):
        return isinstance(needle, str) and needle in value
    if isinstance(value, list):
        return any(_equal(item, needle) for item in value)
    return False


def evaluate(
    condition: dict[str, Any],
    *,
    initial: dict[str, Any],
    outputs: dict[str, dict[str, Any]],
) -> bool:
    """Evaluate a validated condition against recorded outputs."""

    def lookup(text: str) -> Any:
        try:
            return resolve_reference(
                parse_reference(text), initial=initial, outputs=outputs
            )
        except (MappingResolutionError, MappingSyntaxError):
            return _MISSING

    def walk(node: dict[str, Any]) -> bool:
        if "all" in node:
            return all(walk(child) for child in node["all"])
        if "any" in node:
            return any(walk(child) for child in node["any"])
        if "not" in node:
            return not walk(node["not"])
        return _leaf(node, lookup)

    return walk(condition)
