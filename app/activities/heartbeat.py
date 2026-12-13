"""Reusable heartbeat utilities for long-running activities.

Why heartbeat
-------------
- **Crash detection.** If a worker dies, the server notices the missing
  heartbeats after ``heartbeat_timeout`` and schedules a retry, instead of
  waiting for the whole ``start_to_close_timeout``.
- **Cancellation delivery.** The server delivers a cancellation request in the
  response to a heartbeat. An activity that never heartbeats never learns it
  was cancelled (and a timed-out one keeps running: a "zombie").
- **Progress.** The details of the last heartbeat the server *received* are
  handed to the next attempt as ``activity.info().heartbeat_details``.

Rules this module enforces
--------------------------
- Every heartbeat re-sends the latest progress details. A bare
  ``activity.heartbeat()`` replaces the recorded details with nothing, which
  would make a retry start from the beginning.
- The background task is always cancelled and awaited on exit: normal
  completion, an exception, or cancellation of the activity.

What heartbeat details are not
------------------------------
They are a small resume *hint*, recorded at most about once per
``0.8 * heartbeat_timeout`` (the SDK throttles sends), so they can lag behind
the work done. Persist partial results first (``app/activities/batch.py``
writes a checkpoint row), then report the progress that refers to them. They
are not a state store: in particular they do **not** restore LangGraph state.
The research agent's heartbeats only name the current node, for diagnosis.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, TypeVar

from pydantic import BaseModel, ValidationError
from temporalio import activity

logger = logging.getLogger(__name__)

M = TypeVar("M", bound=BaseModel)

DEFAULT_INTERVAL_SECONDS = 2.0
MIN_INTERVAL_SECONDS = 0.1
MAX_INTERVAL_SECONDS = 10.0


def default_interval() -> float:
    """A third of the heartbeat timeout (so two beats can be lost), bounded."""
    timeout = activity.info().heartbeat_timeout
    if not timeout:
        # No heartbeat timeout: beat anyway so cancellation is delivered.
        return DEFAULT_INTERVAL_SECONDS
    return min(
        max(timeout.total_seconds() / 3, MIN_INTERVAL_SECONDS), MAX_INTERVAL_SECONDS
    )


class Heartbeater:
    """Sends heartbeats that always carry the latest progress details."""

    def __init__(self, interval: float, details: tuple[Any, ...] = ()):
        self.interval = interval
        self._details = details
        self.beats = 0

    @property
    def details(self) -> tuple[Any, ...]:
        return self._details

    def beat(self) -> None:
        self.beats += 1
        activity.heartbeat(*self._details)

    def update(self, *details: Any) -> None:
        """Record new progress and send it now.

        Call this only *after* the work it describes is durable (persisted or
        otherwise reproducible), because the next attempt trusts it.
        """
        self._details = details
        self.beat()

    async def run(self) -> None:
        while True:
            self.beat()
            await asyncio.sleep(self.interval)


@asynccontextmanager
async def heartbeating(
    interval: float | None = None, *details: Any
) -> AsyncIterator[Heartbeater]:
    """Heartbeat in the background for the duration of the block.

    The background task is cancelled and awaited when the block exits for any
    reason, including cancellation of the activity itself, so no task outlives
    the attempt.
    """
    heartbeater = Heartbeater(interval or default_interval(), details)
    task = asyncio.create_task(heartbeater.run(), name="activity-heartbeat")
    try:
        yield heartbeater
    finally:
        task.cancel()
        # asyncio.wait never raises the task's CancelledError, but it does
        # propagate a cancellation of *this* task, which must not be lost.
        await asyncio.wait([task])


def recorded_progress(model: type[M]) -> M | None:
    """Progress recorded by the previous attempt's last received heartbeat.

    Returns None on the first attempt, when nothing was recorded, or when the
    details do not match ``model`` (for example after a code change); the
    caller must then start from durable state or from the beginning.
    """
    details = activity.info().heartbeat_details
    if not details:
        return None
    try:
        return model.model_validate(details[0])
    except ValidationError:
        logger.warning(
            "Ignoring heartbeat details that do not match %s", model.__name__
        )
        return None
