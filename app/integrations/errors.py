"""Provider-neutral error type for external integrations.

Integrations raise ``IntegrationError`` with a stable ``error_type`` and an
explicit retry decision. Messages are written here, never copied from the
upstream response, so API keys, prompts and response bodies cannot leak into
logs or Temporal history. Activities convert it to ``ApplicationError``.
"""

from __future__ import annotations

from typing import Any

# LLM provider
LLM_AUTH_ERROR = "LLMAuthError"
LLM_QUOTA_EXCEEDED = "LLMQuotaExceeded"
LLM_RATE_LIMITED = "LLMRateLimited"
LLM_REQUEST_ERROR = "LLMRequestError"
LLM_REFUSED = "LLMRefused"
LLM_OUTPUT_INVALID = "LLMOutputInvalid"
LLM_TIMEOUT = "LLMTimeout"
LLM_UNAVAILABLE = "LLMUnavailable"

# RAG service
RAG_AUTH_ERROR = "RAGAuthError"
RAG_REQUEST_ERROR = "RAGRequestError"
RAG_RATE_LIMITED = "RAGRateLimited"
RAG_RESPONSE_INVALID = "RAGResponseInvalid"
RAG_TIMEOUT = "RAGTimeout"
RAG_UNAVAILABLE = "RAGUnavailable"

# Web search
SEARCH_AUTH_ERROR = "SearchAuthError"
SEARCH_QUOTA_EXCEEDED = "SearchQuotaExceeded"
SEARCH_REQUEST_ERROR = "SearchRequestError"
SEARCH_RATE_LIMITED = "SearchRateLimited"
SEARCH_RESPONSE_INVALID = "SearchResponseInvalid"
SEARCH_TIMEOUT = "SearchTimeout"
SEARCH_UNAVAILABLE = "SearchUnavailable"

# Agent / tools
AGENT_TIMEOUT = "AgentTimeout"
AGENT_LIMIT_EXCEEDED = "AgentLimitExceeded"
TOOL_NOT_ALLOWED = "ToolNotAllowed"
TOOL_BUDGET_EXCEEDED = "ToolBudgetExceeded"
TOOL_INPUT_INVALID = "ToolInputInvalid"

# RAG service billing quota (HTTP 402): distinct from a temporary 429.
RAG_QUOTA_EXCEEDED = "RAGQuotaExceeded"

# Notification provider (Module 2.1; mock-only, no real e-mail is ever sent)
NOTIFY_AUTH_ERROR = "NotifyAuthError"
NOTIFY_QUOTA_EXCEEDED = "NotifyQuotaExceeded"
NOTIFY_RATE_LIMITED = "NotifyRateLimited"
NOTIFY_REQUEST_ERROR = "NotifyRequestError"
NOTIFY_TIMEOUT = "NotifyTimeout"
NOTIFY_UNAVAILABLE = "NotifyUnavailable"

# Configuration (missing credentials, bad URL): a retry cannot fix these.
INTEGRATION_CONFIG_ERROR = "IntegrationConfigError"

# Generic classes (Module 2.1)
# A network/DB hiccup with no more specific type: retry.
TRANSIENT_SERVICE_ERROR = "TransientServiceError"
# The operation is not supported in this configuration (e.g. a disabled
# provider): a retry cannot fix it.
UNSUPPORTED_OPERATION = "UnsupportedOperation"
# A previous attempt may or may not have performed an external side effect and
# the provider cannot tell us: stop and ask a human (see README, Idempotency).
OPERATION_OUTCOME_UNKNOWN = "OperationOutcomeUnknown"
# The same operation identity was reused with a different request.
IDEMPOTENCY_CONFLICT = "IdempotencyConflict"
# The operation was already compensated (a late retry of the forward step
# must not redo it).
OPERATION_COMPENSATED = "OperationCompensated"

# Longest provider-suggested backoff we honour (Retry-After).
MAX_RETRY_AFTER_SECONDS = 60.0


class IntegrationError(Exception):
    def __init__(
        self,
        error_type: str,
        message: str,
        *,
        retryable: bool,
        retry_after: float | None = None,
        details: dict[str, Any] | None = None,
    ):
        super().__init__(message)
        self.error_type = error_type
        self.message = message
        self.retryable = retryable
        self.retry_after = (
            min(max(retry_after, 0.0), MAX_RETRY_AFTER_SECONDS)
            if retry_after is not None
            else None
        )
        self.details = details or {}

    def __repr__(self) -> str:
        return f"IntegrationError({self.error_type!r}, {self.message!r})"


def parse_retry_after(value: str | None) -> float | None:
    """Seconds from a Retry-After header (delta-seconds form only)."""
    if not value:
        return None
    try:
        seconds = float(value.strip())
    except ValueError:
        return None
    return seconds if seconds >= 0 else None
