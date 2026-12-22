"""Input mapping for graph nodes (pure: imported by workflow code).

Graph nodes use the step mapping syntax (app/workflows/mapping.py) plus one
form for branch joins, where the value may come from whichever branch ran:

    {"$coalesce": ["$steps.rag_answer.answer", "$steps.web_summary.summary"]}

The first reference that resolves is used; references to skipped nodes (no
output) or missing fields are passed over. If none resolves, the mapping
fails. Only references are allowed in the list, never literals or code.
This form exists only in graph definitions, so a step definition that
happened to use the literal object ``{"$coalesce": ...}`` keeps its meaning.
"""

from __future__ import annotations

from typing import Any

from app.workflows.mapping import (
    MappingResolutionError,
    MappingSyntaxError,
    is_reference,
    parse_reference,
    resolve_reference,
    unescape_literal,
)

COALESCE = "$coalesce"
MAX_COALESCE_REFS = 5


def is_coalesce(value: Any) -> bool:
    return isinstance(value, dict) and set(value) == {COALESCE}


def coalesce_problem(value: Any) -> str | None:
    """Why a ``$coalesce`` value is malformed (None if it is well formed)."""
    refs = value.get(COALESCE) if isinstance(value, dict) else None
    if not isinstance(refs, list) or not 2 <= len(refs) <= MAX_COALESCE_REFS:
        return f"'{COALESCE}' needs a list of 2-{MAX_COALESCE_REFS} references"
    for ref in refs:
        if not is_reference(ref):
            return f"'{COALESCE}' accepts only references, got {ref!r}"
        try:
            parse_reference(ref)
        except MappingSyntaxError as err:
            return str(err)
    return None


def _resolve(
    text: str, *, initial: dict[str, Any], outputs: dict[str, dict[str, Any]]
) -> Any:
    try:
        ref = parse_reference(text)
    except MappingSyntaxError as err:
        raise MappingResolutionError(str(err)) from None
    return resolve_reference(ref, initial=initial, outputs=outputs)


def resolve_graph_mapping(
    mapping: dict[str, Any],
    *,
    initial: dict[str, Any],
    outputs: dict[str, dict[str, Any]],
    consumed: set[str] | None = None,
) -> dict[str, Any]:
    """Build a node's input. Raises MappingResolutionError."""
    resolved: dict[str, Any] = {}
    for key in sorted(mapping):  # stable order: identical on every replay
        value = mapping[key]
        if is_coalesce(value):
            for text in value[COALESCE]:
                try:
                    resolved[key] = _resolve(text, initial=initial, outputs=outputs)
                    if consumed is not None and text.startswith("$steps."):
                        consumed.add(text.split(".")[1])
                    break
                except MappingResolutionError:
                    continue
            else:
                raise MappingResolutionError(
                    f"'{key}': none of {value[COALESCE]} has a value (every "
                    "referenced node was skipped or lacks the field)"
                )
        elif is_reference(value):
            resolved[key] = _resolve(value, initial=initial, outputs=outputs)
            if consumed is not None and value.startswith("$steps."):
                consumed.add(value.split(".")[1])
        else:
            resolved[key] = unescape_literal(value)
    return resolved
