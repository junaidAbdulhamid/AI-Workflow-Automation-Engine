"""Deterministic step input mapping (imported by workflow code: pure only).

A step's ``input`` maps each field of its activity's input to either

- a reference string:
    ``$input``                       the whole execution input
    ``$input.<field>[.<seg>...]``    a value inside the execution input
    ``$steps.<step_id>``             a previous step's whole output
    ``$steps.<step_id>.<seg>...``    a value inside a previous step's output
  where each ``<seg>`` is a field name (``[A-Za-z_][A-Za-z0-9_]*``) or a
  list index (``0``-``999``); or
- a JSON literal (string, number, boolean, null, list or object). A literal
  string that must start with ``$`` is written with ``$$`` (``"$$5"`` ->
  ``"$5"``). Strings nested inside literal lists/objects are never parsed.

There is no expression language: references are split on ``.`` and walked
segment by segment. No ``eval``, templates or code execution.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

MAX_REFERENCE_DEPTH = 8

_FIELD = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
_INDEX = re.compile(r"^(0|[1-9][0-9]{0,2})$")
_STEP_ID = re.compile(r"^[a-z][a-z0-9_-]{0,62}$")

INPUT_MAPPING_ERROR = "InputMappingError"


class MappingSyntaxError(ValueError):
    pass


class MappingResolutionError(LookupError):
    pass


Segment = str | int


@dataclass(frozen=True)
class Reference:
    root: str  # "input" or "steps"
    step_id: str | None
    path: tuple[Segment, ...]

    def __str__(self) -> str:
        head = "$input" if self.root == "input" else f"$steps.{self.step_id}"
        return ".".join([head, *(str(p) for p in self.path)])


def is_reference(value: Any) -> bool:
    return (
        isinstance(value, str) and value.startswith("$") and not value.startswith("$$")
    )


def unescape_literal(value: Any) -> Any:
    if isinstance(value, str) and value.startswith("$$"):
        return value[1:]
    return value


def parse_reference(text: str) -> Reference:
    if not is_reference(text):
        raise MappingSyntaxError(f"{text!r} is not a reference (must start with '$')")
    parts = text[1:].split(".")
    if parts[0] == "input":
        root, step_id, rest = "input", None, parts[1:]
    elif parts[0] == "steps":
        if len(parts) < 2 or not _STEP_ID.match(parts[1]):
            raise MappingSyntaxError(
                f"{text!r}: expected '$steps.<step_id>[.<field>...]'"
            )
        root, step_id, rest = "steps", parts[1], parts[2:]
    else:
        raise MappingSyntaxError(
            f"{text!r}: references start with '$input' or '$steps.<step_id>' "
            "(write '$$' for a literal '$')"
        )
    if len(rest) > MAX_REFERENCE_DEPTH:
        raise MappingSyntaxError(
            f"{text!r}: paths are limited to {MAX_REFERENCE_DEPTH} segments"
        )
    path: list[Segment] = []
    for seg in rest:
        if _INDEX.match(seg):
            path.append(int(seg))
        elif _FIELD.match(seg):
            path.append(seg)
        else:
            raise MappingSyntaxError(
                f"{text!r}: invalid path segment {seg!r} (use field names or "
                "list indexes)"
            )
    return Reference(root=root, step_id=step_id, path=tuple(path))


def _walk(value: Any, ref: Reference) -> Any:
    current = value
    for depth, seg in enumerate(ref.path):
        where = ".".join(str(p) for p in ref.path[: depth + 1])
        if isinstance(seg, int):
            if not isinstance(current, list):
                raise MappingResolutionError(f"{ref}: '{where}' is not a list")
            if seg >= len(current):
                raise MappingResolutionError(
                    f"{ref}: index {seg} out of range (length {len(current)})"
                )
            current = current[seg]
        else:
            if not isinstance(current, dict):
                raise MappingResolutionError(f"{ref}: '{where}' is not an object")
            if seg not in current:
                raise MappingResolutionError(f"{ref}: field '{where}' is missing")
            current = current[seg]
    return current


def resolve_reference(
    ref: Reference, *, initial: dict[str, Any], outputs: dict[str, dict[str, Any]]
) -> Any:
    if ref.root == "input":
        return _walk(initial, ref)
    assert ref.step_id is not None
    if ref.step_id not in outputs:
        raise MappingResolutionError(f"{ref}: step {ref.step_id!r} has not run")
    return _walk(outputs[ref.step_id], ref)


def resolve_mapping(
    mapping: dict[str, Any],
    *,
    initial: dict[str, Any],
    outputs: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Build a step's input object. Raises MappingResolutionError."""
    resolved: dict[str, Any] = {}
    for key in sorted(mapping):  # stable order: identical on every replay
        value = mapping[key]
        if is_reference(value):
            try:
                ref = parse_reference(value)
            except MappingSyntaxError as err:
                raise MappingResolutionError(str(err)) from None
            resolved[key] = resolve_reference(ref, initial=initial, outputs=outputs)
        else:
            resolved[key] = unescape_literal(value)
    return resolved
