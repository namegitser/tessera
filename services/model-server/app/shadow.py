"""Bounded in-process shadow queue (P09 step 14; deep dive §9).

Shadow and paired scoring run AFTER the response is sent, on the same feature vector. The queue is
bounded: when full, work is dropped and counted, so shadow scoring can never pile up and delay
the next real request. "Never adds latency" holds only because of this guard.
"""

import asyncio
from collections.abc import Callable

from prometheus_client import Counter

MAX_QUEUE = 1000
DROPPED = Counter("model_server_shadow_dropped_total", "shadow jobs dropped: queue full")
DONE = Counter("model_server_shadow_done_total", "shadow jobs scored")

_queue: asyncio.Queue[Callable[[], None]] | None = None


def queue() -> asyncio.Queue[Callable[[], None]]:
    global _queue  # one per worker event loop
    if _queue is None:
        _queue = asyncio.Queue(maxsize=MAX_QUEUE)
    return _queue


def submit(job: Callable[[], None]) -> bool:
    try:
        queue().put_nowait(job)
        return True
    except asyncio.QueueFull:
        DROPPED.inc()
        return False


async def worker() -> None:
    """Runs each job in the event loop between requests (one ~1 ms inference at a time)."""
    q = queue()
    while True:
        job = await q.get()
        try:
            job()
            DONE.inc()
        finally:
            q.task_done()
