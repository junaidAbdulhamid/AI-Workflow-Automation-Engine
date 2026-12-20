"""Shared, owner-scoped execution snapshot polling for SSE subscribers."""

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from sqlalchemy.exc import SQLAlchemyError
from temporalio.service import RPCError

from app.services.errors import ServiceError


@dataclass
class SnapshotFeed:
    subscribers: set[asyncio.Queue[str]] = field(default_factory=set)
    latest: str | None = None
    task: asyncio.Task | None = None
    generation: str = field(default_factory=lambda: uuid4().hex)
    sequence: int = 0

    def publish(self, event: str, data: dict) -> None:
        self.sequence += 1
        self.latest = (
            f"id: {self.generation}:{self.sequence}\nevent: {event}\n"
            f"data: {json.dumps(data, separators=(',', ':'))}\n\n"
        )
        for queue in self.subscribers:
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(self.latest)


class SnapshotStreams:
    def __init__(self) -> None:
        self.feeds: dict[tuple[str, str], SnapshotFeed] = {}

    async def subscribe(
        self, key: tuple[str, str], load: Callable[[], Awaitable[dict[str, Any]]]
    ) -> AsyncIterator[str]:
        feed = self.feeds.get(key)
        if feed is None:
            feed = self.feeds[key] = SnapshotFeed()
            feed.task = asyncio.create_task(self._poll(feed, load))
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=1)
        feed.subscribers.add(queue)
        if feed.latest is not None:
            queue.put_nowait(feed.latest)
        try:
            yield "retry: 3000\n\n"
            while True:
                try:
                    yield await asyncio.wait_for(queue.get(), timeout=15)
                except TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            feed.subscribers.discard(queue)
            if not feed.subscribers:
                self.feeds.pop(key, None)
                if feed.task:
                    feed.task.cancel()

    async def _poll(
        self, feed: SnapshotFeed, load: Callable[[], Awaitable[dict[str, Any]]]
    ) -> None:
        previous = None
        while True:
            try:
                snapshot = await load()
            except (ServiceError, SQLAlchemyError, RPCError, OSError, TimeoutError):
                snapshot = {"message": "Execution snapshot temporarily unavailable"}
                event = "unavailable"
            else:
                event = "snapshot"
            if snapshot != previous:
                feed.publish(event, snapshot)
                previous = snapshot
            await asyncio.sleep(3 if event == "snapshot" else 6)
