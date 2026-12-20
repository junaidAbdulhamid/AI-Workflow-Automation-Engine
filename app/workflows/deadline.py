"""Temporal lifetime timers that leave time for cooperative cleanup."""

import asyncio
from collections.abc import Awaitable
from datetime import timedelta
from typing import TypeVar

from temporalio import workflow
from temporalio.exceptions import ApplicationError

from app.workflows.control_types import BUDGET_EXHAUSTED

T = TypeVar("T")


async def _cancel_and_wait(task: asyncio.Future) -> None:
    task.cancel()
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            # A second cancellation targets this waiting coroutine. Leave the
            # inner workflow task to finish its cooperative cleanup.
            continue
    if not task.cancelled():
        task.result()


async def run_with_lifetime(run: Awaitable[T], lifetime_seconds: float | None) -> T:
    if lifetime_seconds is None:
        return await run
    task = asyncio.ensure_future(run)
    expired = False
    try:
        try:
            await workflow.wait_condition(
                task.done, timeout=timedelta(seconds=lifetime_seconds)
            )
        except TimeoutError:
            expired = True
        if not expired:
            return await task
    except asyncio.CancelledError:
        await _cancel_and_wait(task)
        raise
    await _cancel_and_wait(task)
    raise ApplicationError(
        "Execution lifetime budget exhausted", type=BUDGET_EXHAUSTED, non_retryable=True
    )
