"""Heartbeat utilities in ActivityEnvironment (no server)."""

from __future__ import annotations

import asyncio
import dataclasses
from datetime import timedelta

import pytest
from temporalio.testing import ActivityEnvironment

from app.activities.heartbeat import (
    default_interval,
    heartbeating,
    recorded_progress,
)
from app.activities.saga_schemas import BatchProgress


def heartbeat_tasks() -> list[asyncio.Task]:
    return [
        t
        for t in asyncio.all_tasks()
        if t.get_name() == "activity-heartbeat" and not t.done()
    ]


def env_with(**info) -> tuple[ActivityEnvironment, list]:
    env = ActivityEnvironment()
    env.info = dataclasses.replace(env.info, **info)
    beats: list = []
    env.on_heartbeat = lambda *details: beats.append(details)
    return env, beats


async def test_periodic_heartbeats_resend_the_latest_details():
    env, beats = env_with()

    async def work() -> None:
        async with heartbeating(0.01, {"step": 0}) as hb:
            await asyncio.sleep(0.05)
            hb.update({"step": 1})
            await asyncio.sleep(0.05)

    await env.run(work)
    assert beats[0] == ({"step": 0},)
    after_update = beats[beats.index(({"step": 1},)) :]
    # Every beat after the update carries it: none clears the details.
    assert len(after_update) >= 2
    assert all(b == ({"step": 1},) for b in after_update)


async def test_background_task_is_cleaned_up_on_success_and_error():
    env, _ = env_with()

    async def ok() -> int:
        async with heartbeating(0.01):
            assert len(heartbeat_tasks()) == 1
            await asyncio.sleep(0.02)
        return len(heartbeat_tasks())

    async def boom() -> None:
        async with heartbeating(0.01):
            raise RuntimeError("fail")

    assert await env.run(ok) == 0
    with pytest.raises(RuntimeError):
        await env.run(boom)
    assert heartbeat_tasks() == []


async def test_cancellation_unwinds_and_stops_the_heartbeat_task():
    env, beats = env_with(heartbeat_timeout=timedelta(seconds=1))
    events: list[str] = []

    async def long_running() -> None:
        try:
            async with heartbeating() as hb:
                hb.update({"done": 1})
                events.append("started")
                await asyncio.sleep(60)
        except asyncio.CancelledError:
            events.append("cancelled")
            raise
        finally:
            events.append(f"tasks_left={len(heartbeat_tasks())}")

    task = asyncio.create_task(env.run(long_running))
    while "started" not in events:
        await asyncio.sleep(0.01)
    env.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert events == ["started", "cancelled", "tasks_left=0"]
    assert ({"done": 1},) in beats


def test_default_interval_is_a_third_of_the_heartbeat_timeout():
    env, _ = env_with(heartbeat_timeout=timedelta(seconds=15))
    assert env.run(default_interval) == 5.0
    env, _ = env_with(heartbeat_timeout=timedelta(minutes=5))
    assert env.run(default_interval) == 10.0  # capped
    env, _ = env_with(heartbeat_timeout=None)
    assert env.run(default_interval) == 2.0


@pytest.mark.parametrize(
    "details, expected",
    [
        ([], None),  # first attempt
        ([{"next_index": 2, "total": 5}], BatchProgress(next_index=2, total=5)),
        ([{"next_index": -1, "total": 5}], None),  # malformed: start over
        (["plan"], None),  # some other activity's format
    ],
)
def test_recorded_progress_reads_heartbeat_details(details, expected):
    env, _ = env_with(heartbeat_details=details, attempt=2)
    assert env.run(lambda: recorded_progress(BatchProgress)) == expected
