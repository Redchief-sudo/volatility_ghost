from __future__ import annotations

import asyncio

from core.events import Event


class EventBus:
    """Async bounded queue with explicit backpressure."""

    def __init__(self, maxsize: int = 1_000):
        if maxsize <= 0:
            raise ValueError("maxsize must be positive")
        self._queue: asyncio.Queue[Event] = asyncio.Queue(maxsize=maxsize)

    async def publish(self, event: Event) -> None:
        await self._queue.put(event)

    async def receive(self) -> Event:
        return await self._queue.get()

    def task_done(self) -> None:
        self._queue.task_done()

    @property
    def size(self) -> int:
        return self._queue.qsize()
