"""Failure classification: every error type an activity can raise.

The catalog is the single place that decides whether an error type is worth
retrying. Registry entries build their frozen ``non_retryable_errors`` lists
from it (``non_retryable(...)``), and tests check that every list agrees with
it.

``retryable=None`` marks a type whose retry decision depends on the
occurrence (e.g. ``LLMOutputInvalid``: a schema mismatch may succeed on a
fresh sample; hitting the token limit will not). It is never frozen as
non-retryable; the activity sets ``non_retryable`` per occurrence.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Literal

from app.activities.common import PAYLOAD_TOO_LARGE_ERROR
from app.activities.pipeline import INVALID_STEP_INPUT_ERROR, SIMULATED_UPSTREAM_ERROR
from app.activities.quality import REPORT_INVALID_ERROR
from app.activities.research import INVALID_COMPANY_ERROR, INVALID_CONFIG_ERROR
from app.integrations import errors as ie

Category = Literal[
    "transient",  # network blip, 5xx, connection reset: retry with backoff
    "timeout",  # the provider or the activity ran out of time: retry
    "rate_limited",  # temporary throttling (429): retry after Retry-After
    "quota_exhausted",  # billing/plan limit: waiting minutes will not help
    "auth",  # invalid or revoked credentials
    "invalid_input",  # the request itself is wrong
    "unsupported",  # not possible in this configuration
    "config",  # operator configuration is wrong
    "limit",  # a safety bound was hit (recursion, tool budget, size)
    "invalid_output",  # the provider answered with something unusable
    "ambiguous",  # may or may not have happened: manual reconciliation
    "conflict",  # duplicate identity with a different request / compensated
]


@dataclass(frozen=True)
class ErrorSpec:
    category: Category
    retryable: bool | None


def _spec(category: Category, retryable: bool | None) -> ErrorSpec:
    return ErrorSpec(category, retryable)


_T = _spec("transient", True)
_TO = _spec("timeout", True)
_RL = _spec("rate_limited", True)
_Q = _spec("quota_exhausted", False)
_A = _spec("auth", False)
_I = _spec("invalid_input", False)
_U = _spec("unsupported", False)
_C = _spec("config", False)
_L = _spec("limit", False)

ERROR_CATALOG: Mapping[str, ErrorSpec] = MappingProxyType(
    {
        # Generic
        ie.TRANSIENT_SERVICE_ERROR: _T,
        ie.UNSUPPORTED_OPERATION: _U,
        ie.INTEGRATION_CONFIG_ERROR: _C,
        ie.OPERATION_OUTCOME_UNKNOWN: _spec("ambiguous", False),
        ie.IDEMPOTENCY_CONFLICT: _spec("conflict", False),
        ie.OPERATION_COMPENSATED: _spec("conflict", False),
        INVALID_STEP_INPUT_ERROR: _I,
        PAYLOAD_TOO_LARGE_ERROR: _L,
        INVALID_COMPANY_ERROR: _I,
        INVALID_CONFIG_ERROR: _C,
        SIMULATED_UPSTREAM_ERROR: _T,
        REPORT_INVALID_ERROR: _spec("invalid_output", False),
        # LLM
        ie.LLM_AUTH_ERROR: _A,
        ie.LLM_QUOTA_EXCEEDED: _Q,
        ie.LLM_RATE_LIMITED: _RL,
        ie.LLM_REQUEST_ERROR: _I,
        ie.LLM_REFUSED: _spec("invalid_output", False),
        ie.LLM_OUTPUT_INVALID: _spec("invalid_output", None),
        ie.LLM_TIMEOUT: _TO,
        ie.LLM_UNAVAILABLE: _T,
        # RAG
        ie.RAG_AUTH_ERROR: _A,
        ie.RAG_QUOTA_EXCEEDED: _Q,
        ie.RAG_REQUEST_ERROR: _I,
        ie.RAG_RATE_LIMITED: _RL,
        ie.RAG_RESPONSE_INVALID: _spec("invalid_output", False),
        ie.RAG_TIMEOUT: _TO,
        ie.RAG_UNAVAILABLE: _T,
        # Search
        ie.SEARCH_AUTH_ERROR: _A,
        ie.SEARCH_QUOTA_EXCEEDED: _Q,
        ie.SEARCH_REQUEST_ERROR: _I,
        ie.SEARCH_RATE_LIMITED: _RL,
        ie.SEARCH_RESPONSE_INVALID: _spec("invalid_output", False),
        ie.SEARCH_TIMEOUT: _TO,
        ie.SEARCH_UNAVAILABLE: _T,
        # Notifications
        ie.NOTIFY_AUTH_ERROR: _A,
        ie.NOTIFY_QUOTA_EXCEEDED: _Q,
        ie.NOTIFY_RATE_LIMITED: _RL,
        ie.NOTIFY_REQUEST_ERROR: _I,
        ie.NOTIFY_TIMEOUT: _TO,
        ie.NOTIFY_UNAVAILABLE: _T,
        # Agent / tools
        ie.AGENT_TIMEOUT: _TO,
        ie.AGENT_LIMIT_EXCEEDED: _L,
        ie.TOOL_NOT_ALLOWED: _U,
        ie.TOOL_BUDGET_EXCEEDED: _L,
        ie.TOOL_INPUT_INVALID: _I,
    }
)

# Errors that prove the activity had no side effect: it failed before doing
# anything (bad input, bad configuration, refused identity). A failed step
# with one of these needs no compensation of its own.
NO_EFFECT_ERRORS: tuple[str, ...] = (
    INVALID_STEP_INPUT_ERROR,
    INVALID_CONFIG_ERROR,
    ie.INTEGRATION_CONFIG_ERROR,
    ie.UNSUPPORTED_OPERATION,
    ie.IDEMPOTENCY_CONFLICT,
    ie.OPERATION_COMPENSATED,
)


def non_retryable(*types: str) -> tuple[str, ...]:
    """Validate ``types`` against the catalog and return them (in order)."""
    for t in types:
        spec = ERROR_CATALOG.get(t)
        if spec is None:
            raise ValueError(f"error type {t!r} is not in the error catalog")
        if spec.retryable is not False:
            raise ValueError(f"error type {t!r} is retryable; cannot freeze it")
    return tuple(dict.fromkeys(types))


def of_category(*categories: Category, among: Iterable[str]) -> tuple[str, ...]:
    return tuple(t for t in among if ERROR_CATALOG[t].category in categories)
