"""Shared plumbing for registry activities.

- Payload limits: every step input/output is a Temporal payload that is
  stored in event history (and an output is kept in workflow state until the
  run ends). Large artifacts must be stored externally and referenced by ID
  instead (see README, "Payload limits and large artifacts").
- Error conversion: ``IntegrationError`` -> ``ApplicationError`` with an
  explicit ``non_retryable`` flag and a provider-suggested retry delay.
- Keep-alive heartbeats while awaiting a slow call, so a crashed worker is
  detected within the heartbeat timeout instead of the full start-to-close.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import NoReturn, TypeVar

from pydantic import BaseModel, ValidationError
from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.activities.heartbeat import heartbeating
from app.activities.pipeline import INVALID_STEP_INPUT_ERROR
from app.integrations.errors import TRANSIENT_SERVICE_ERROR, IntegrationError

PAYLOAD_TOO_LARGE_ERROR = "PayloadTooLargeError"

# Mapped inputs may combine several earlier outputs, so allow more in.
MAX_STEP_INPUT_BYTES = 128 * 1024
MAX_STEP_OUTPUT_BYTES = 32 * 1024

M = TypeVar("M", bound=BaseModel)


def _size(payload: object) -> int:
    return len(json.dumps(payload, separators=(",", ":"), default=str).encode())


def parse_step_input(model: type[M], payload: object) -> M:
    size = _size(payload)
    if size > MAX_STEP_INPUT_BYTES:
        raise ApplicationError(
            f"Step input is {size} bytes; the limit is {MAX_STEP_INPUT_BYTES}. "
            "Store large artifacts externally and pass a reference.",
            type=PAYLOAD_TOO_LARGE_ERROR,
            non_retryable=True,
        )
    try:
        return model.model_validate(payload)
    except ValidationError as err:
        raise ApplicationError(
            f"Invalid input for {activity.info().activity_type}: "
            f"{err.error_count()} validation error(s)",
            err.errors(include_url=False, include_input=False, include_context=False),
            type=INVALID_STEP_INPUT_ERROR,
            non_retryable=True,
        ) from None


def dump_step_output(output: BaseModel) -> dict:
    data = output.model_dump(mode="json")
    size = _size(data)
    if size > MAX_STEP_OUTPUT_BYTES:
        raise ApplicationError(
            f"Step output is {size} bytes; the limit is {MAX_STEP_OUTPUT_BYTES}. "
            "Store large artifacts externally and return a reference.",
            type=PAYLOAD_TOO_LARGE_ERROR,
            non_retryable=True,
        )
    return data


def raise_application_error(err: IntegrationError) -> NoReturn:
    """Re-raise as a Temporal failure carrying only sanitised fields."""
    raise ApplicationError(
        err.message,
        err.details or None,
        type=err.error_type,
        non_retryable=not err.retryable,
        next_retry_delay=(
            timedelta(seconds=err.retry_after) if err.retry_after else None
        ),
    ) from None


@asynccontextmanager
async def keep_alive(interval_seconds: float = 2.0) -> AsyncIterator[None]:
    """Heartbeat periodically while the body awaits a slow external call.

    Kept for the Module 1.3 activities; see ``app/activities/heartbeat.py``
    for the general utility (progress details, cleanup guarantees).
    """
    async with heartbeating(interval_seconds):
        yield


# Exceptions that mean "the network or database hiccuped": worth a retry.
_TRANSIENT_EXCEPTIONS: tuple[type[BaseException], ...] = (
    TimeoutError,
    ConnectionError,
    OSError,
)


def raise_for_unexpected(err: Exception, operation: str) -> NoReturn:
    """Classify an exception that is not already an ``ApplicationError``.

    Network and database connectivity failures become a retryable
    ``TransientServiceError``; SQLAlchemy reports them as ``OperationalError``
    or ``InterfaceError`` (or a ``DBAPIError`` flagged as a lost connection).
    Anything else is re-raised unchanged: Temporal retries it within the
    activity's bounded policy, which is right for an unknown failure.
    """
    from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError

    transient = isinstance(
        err, (*_TRANSIENT_EXCEPTIONS, OperationalError, InterfaceError)
    )
    if isinstance(err, DBAPIError) and err.connection_invalidated:
        transient = True
    if transient:
        raise ApplicationError(
            f"{operation} failed transiently ({type(err).__name__})",
            type=TRANSIENT_SERVICE_ERROR,
        ) from None
    raise err
