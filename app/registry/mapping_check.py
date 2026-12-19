"""Static (pre-execution) validation of step input mappings.

Every reference is resolved against *types*, not values: the execution's
declared inputs and each earlier step's registered output model. Checked:

- syntax of each reference (see app/workflows/mapping.py)
- the referenced step exists and runs *before* this step
- each path segment exists in the referenced schema
- the referenced type is compatible with the target input field
- every required input field is mapped and no unknown field is
- literals validate against the target field's type

Types are reduced to coarse JSON shapes; nested models must be the same
model class. Anything that cannot be proven statically (e.g. list index
bounds) is still validated at run time, by the resolver and by the
activity's own input schema.
"""

from __future__ import annotations

import types
import typing
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Annotated, Any, Literal, Union

from pydantic import BaseModel, TypeAdapter, ValidationError

from app.workflows.mapping import (
    MappingSyntaxError,
    Reference,
    is_reference,
    parse_reference,
    unescape_literal,
)

Kind = Literal["string", "integer", "number", "boolean", "object", "map", "list", "any"]


@dataclass(frozen=True)
class Shape:
    kind: Kind
    nullable: bool = False
    model: type[BaseModel] | None = None
    item: Shape | None = None

    def describe(self) -> str:
        if self.kind == "object" and self.model is not None:
            base = self.model.__name__
        elif self.kind == "list" and self.item is not None:
            base = f"list[{self.item.describe()}]"
        else:
            base = self.kind
        return f"{base} | null" if self.nullable else base


ANY = Shape("any")


def shape_of(annotation: Any) -> Shape:
    origin = typing.get_origin(annotation)
    if origin is Annotated:
        return shape_of(typing.get_args(annotation)[0])
    if origin in (Union, types.UnionType):
        args = typing.get_args(annotation)
        non_null = [a for a in args if a is not type(None)]
        nullable = len(non_null) != len(args)
        inner = shape_of(non_null[0]) if len(non_null) == 1 else ANY
        return Shape(inner.kind, nullable or inner.nullable, inner.model, inner.item)
    if origin is Literal:
        values = typing.get_args(annotation)
        return shape_of(type(values[0])) if values else ANY
    if origin in (list, tuple, typing.Sequence):
        args = typing.get_args(annotation)
        return Shape("list", item=shape_of(args[0]) if args else ANY)
    if origin is dict or annotation is dict:
        return Shape("map")
    if isinstance(annotation, type):
        if issubclass(annotation, BaseModel):
            return Shape("object", model=annotation)
        if annotation is bool:
            return Shape("boolean")
        if annotation is int:
            return Shape("integer")
        if annotation is float:
            return Shape("number")
        if annotation is str:
            return Shape("string")
        if annotation is list:
            return Shape("list", item=ANY)
    return ANY


def step_into(shape: Shape, segment: str | int, where: str) -> Shape:
    """Shape of ``value[segment]``; raises ValueError if not selectable."""
    if shape.kind == "any":
        return ANY
    if isinstance(segment, int):
        if shape.kind != "list" or shape.item is None:
            raise ValueError(f"'{where}' is {shape.describe()}, not a list")
        item = shape.item
    elif shape.kind == "object" and shape.model is not None:
        field = shape.model.model_fields.get(segment)
        if field is None:
            known = ", ".join(sorted(shape.model.model_fields))
            raise ValueError(
                f"{shape.model.__name__} has no field '{segment}' (fields: {known})"
            )
        item = shape_of(field.annotation)
    elif shape.kind == "map":
        return ANY
    else:
        raise ValueError(f"'{where}' is {shape.describe()}; cannot select '{segment}'")
    if shape.nullable:
        return Shape(item.kind, True, item.model, item.item)
    return item


def incompatibility(source: Shape, target: Shape) -> str | None:
    """Why ``source`` cannot feed ``target`` (None if it can)."""
    if target.kind == "any" or source.kind == "any":
        return None
    if source.nullable and not target.nullable:
        return f"source may be null but the target ({target.describe()}) is required"
    if source.kind == target.kind:
        if source.kind == "object" and source.model is not target.model:
            return f"{source.describe()} is not {target.describe()}"
        if source.kind == "list" and source.item and target.item:
            inner = incompatibility(source.item, target.item)
            return f"list items: {inner}" if inner else None
        return None
    if source.kind == "integer" and target.kind == "number":
        return None
    if target.kind == "map" and source.kind == "object":
        return None
    return f"{source.describe()} is not compatible with {target.describe()}"


@dataclass(frozen=True)
class MappingIssue:
    field: str | None
    code: str
    message: str


def check_mapping(
    mapping: dict[str, Any],
    *,
    target_model: type[BaseModel],
    input_shape: Shape | None,
    prior_outputs: Mapping[str, type[BaseModel] | Shape],
    later_steps: set[str],
) -> list[MappingIssue]:
    issues: list[MappingIssue] = []
    fields = target_model.model_fields

    for name in sorted(set(mapping) - set(fields)):
        issues.append(
            MappingIssue(
                name,
                "unknown_input_field",
                f"{target_model.__name__} has no field '{name}' "
                f"(fields: {', '.join(sorted(fields))})",
            )
        )
    for name, field in fields.items():
        if field.is_required() and name not in mapping:
            issues.append(
                MappingIssue(
                    name,
                    "missing_input_field",
                    f"Required field '{name}' of {target_model.__name__} is not mapped",
                )
            )

    for name in sorted(set(mapping) & set(fields)):
        value = mapping[name]
        annotation = fields[name].annotation
        if not is_reference(value):
            try:
                TypeAdapter(annotation or Any).validate_python(unescape_literal(value))
            except ValidationError as err:
                issues.append(
                    MappingIssue(
                        name,
                        "invalid_literal",
                        f"Literal for '{name}' is invalid: "
                        f"{err.errors(include_url=False)[0]['msg']}",
                    )
                )
            continue
        try:
            ref = parse_reference(value)
            source = _reference_shape(ref, input_shape, prior_outputs, later_steps)
        except (MappingSyntaxError, _RefError) as err:
            code = err.code if isinstance(err, _RefError) else "invalid_reference"
            issues.append(MappingIssue(name, code, str(err)))
            continue
        reason = incompatibility(source, shape_of(annotation))
        if reason:
            issues.append(
                MappingIssue(
                    name, "incompatible_type", f"'{name}' <- {value}: {reason}"
                )
            )
    return issues


class _RefError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def _reference_shape(
    ref: Reference,
    input_shape: Shape | None,
    prior_outputs: Mapping[str, type[BaseModel] | Shape],
    later_steps: set[str],
) -> Shape:
    if ref.root == "input":
        if input_shape is None:
            raise _RefError(
                "undeclared_inputs",
                f"{ref}: the definition must declare 'inputs' to use $input",
            )
        shape = input_shape
    else:
        assert ref.step_id is not None
        if ref.step_id in later_steps:
            raise _RefError(
                "reference_not_executed",
                f"{ref}: step '{ref.step_id}' has not executed yet at this point "
                "(only earlier steps can be referenced)",
            )
        model = prior_outputs.get(ref.step_id)
        if model is None:
            raise _RefError("unknown_step", f"{ref}: no step '{ref.step_id}'")
        # Module 2.2: a child workflow node's output is a free-form object.
        shape = model if isinstance(model, Shape) else Shape("object", model=model)
    for depth, segment in enumerate(ref.path):
        where = ".".join(str(p) for p in ref.path[:depth]) or str(ref).split(".")[0]
        try:
            shape = step_into(shape, segment, where)
        except ValueError as err:
            raise _RefError("invalid_path", f"{ref}: {err}") from None
    return shape


def reference_shape(
    ref: Reference,
    *,
    input_shape: Shape | None,
    prior_outputs: Mapping[str, type[BaseModel] | Shape],
) -> tuple[Shape | None, str | None]:
    """(shape, None) for a resolvable reference, else (None, problem)."""
    try:
        return _reference_shape(ref, input_shape, prior_outputs, set()), None
    except _RefError as err:
        return None, str(err)
