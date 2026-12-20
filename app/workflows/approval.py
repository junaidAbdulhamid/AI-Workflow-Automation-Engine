"""Replay-safe approval payload validation and decision handling."""

import hashlib
import json
from typing import Any

from temporalio.exceptions import ApplicationError

PROJECT_APPROVAL = "control.project_approval.v1"
APPROVAL_ERROR = "InvalidApproval"


def content_hash(content: Any) -> str:
    data = json.dumps(
        content,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode()
    if len(data) > 64 * 1024:
        raise ValueError("Approval content exceeds 64 KiB")
    return hashlib.sha256(data).hexdigest()


def validate_content(content: dict[str, Any], fields: dict[str, dict]) -> None:
    content_hash(content)
    if content.keys() - fields.keys():
        raise ValueError("Approval content contains undeclared fields")
    for name, spec in fields.items():
        value = content.get(name)
        if value is None and not spec.get("required", True):
            continue
        kind = spec["type"]
        limit = spec.get("max_length") or 20_000
        if kind in ("string", "string_list"):
            items = value if kind == "string_list" else [value]
            valid = (
                isinstance(items, list)
                and len(items) <= 20
                and all(
                    isinstance(item, str)
                    and 0 < len(item) <= limit
                    and all(
                        c in "\n\r\t"
                        or (
                            ord(c) >= 32
                            and ord(c) != 127
                            and not 0xD800 <= ord(c) <= 0xDFFF
                        )
                        for c in item
                    )
                    for item in items
                )
            )
        else:
            valid = (
                type(value)
                in {
                    "integer": (int,),
                    "number": (int, float),
                    "boolean": (bool,),
                }[kind]
            )
        if not valid:
            raise ValueError(f"Invalid approval field: {name}")


def approval_error(message: str, code: str = APPROVAL_ERROR) -> ApplicationError:
    return ApplicationError(message, type=code, non_retryable=True)
