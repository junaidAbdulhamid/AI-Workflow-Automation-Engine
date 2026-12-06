"""Service-layer errors. The API maps each to an HTTP status and error code."""

from __future__ import annotations

from typing import Any


class ServiceError(Exception):
    code = "service_error"

    def __init__(self, message: str, details: Any = None):
        super().__init__(message)
        self.message = message
        self.details = details


class NotFoundError(ServiceError):
    code = "not_found"


class DefinitionInvalidError(ServiceError):
    code = "invalid_workflow_definition"


class InputInvalidError(ServiceError):
    code = "invalid_execution_input"


class ConflictError(ServiceError):
    code = "conflict"


class IdempotencyConflictError(ConflictError):
    code = "idempotency_key_reused"


class TemporalUnavailableError(ServiceError):
    """Temporal could not be reached; the outcome of the operation is unknown."""

    code = "temporal_unavailable"


class TemporalStartFailedError(ServiceError):
    """Temporal definitely did not start the execution."""

    code = "temporal_start_failed"
