"""Replay engine.

Holds Feed objects, merges their event streams in timestamp order via
heapq.merge, and broadcasts events to WebSocket subscribers at a
configurable replay speed. Supports pause/resume and restart from a
different start time.

The same engine handles both materialized feeds (whole list in memory)
and streaming feeds (lazy Parquet iteration) — they both expose the
same `iter_events(start_time)` interface.
"""
from __future__ import annotations

import asyncio
import heapq
import logging
from collections import defaultdict
from datetime import datetime
from typing import Optional

from .loader import Feed

log = logging.getLogger(__name__)


class ReplayEngine:
    def __init__(self) -> None:
        self.feeds: dict[str, Feed] = {}

        # Subscribers per topic. Topic "all" is multiplexed across feeds.
        self.subscribers: dict[str, set[asyncio.Queue]] = defaultdict(set)
        self.all_subscribers: set[asyncio.Queue] = set()

        self.speed: float = 60.0
        self.paused: bool = False
        self._resume = asyncio.Event()
        self._resume.set()

        self.current_event_ts: Optional[datetime] = None
        self._task: Optional[asyncio.Task] = None

    # -- feed management ---------------------------------------------------

    def add_feed(self, feed: Feed) -> None:
        self.feeds[feed.name] = feed
        log.info(
            "Loaded feed %r (mode=%s, events=%s)",
            feed.name,
            feed.metadata.get("mode"),
            feed.metadata.get("event_count"),
        )

    def clear_feeds(self) -> None:
        self.feeds.clear()

    # -- subscription ------------------------------------------------------

    def subscribe(self, topic: str) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=2000)
        if topic == "all":
            self.all_subscribers.add(q)
        else:
            self.subscribers[topic].add(q)
        return q

    def unsubscribe(self, topic: str, q: asyncio.Queue) -> None:
        if topic == "all":
            self.all_subscribers.discard(q)
        else:
            self.subscribers[topic].discard(q)

    async def _broadcast(self, event: dict) -> None:
        topic = event["_feed"]
        for q in list(self.subscribers.get(topic, ())):
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                pass
        for q in list(self.all_subscribers):
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                pass

    # -- controls ----------------------------------------------------------

    def set_speed(self, speed: float) -> None:
        if speed <= 0:
            raise ValueError("speed must be positive")
        self.speed = float(speed)
        log.info("Speed set to %sx", self.speed)

    def pause(self) -> None:
        self.paused = True
        self._resume.clear()
        log.info("Paused")

    def resume(self) -> None:
        self.paused = False
        self._resume.set()
        log.info("Resumed")

    def status(self) -> dict:
        return {
            "speed": self.speed,
            "paused": self.paused,
            "current_event_time": (
                self.current_event_ts.isoformat() if self.current_event_ts else None
            ),
            "feeds": [f.metadata for f in self.feeds.values()],
        }

    # -- replay loop -------------------------------------------------------

    async def _interruptible_sleep(self, seconds: float) -> None:
        """Sleep in small chunks so speed changes and pauses take effect promptly."""
        if seconds <= 0:
            return
        chunk = 0.05  # 50ms quanta
        remaining = seconds
        while remaining > 0:
            await self._resume.wait()
            await asyncio.sleep(min(chunk, remaining))
            remaining -= chunk

    async def _run(self, start_time: Optional[datetime]) -> None:
        # Build one iterator per feed. Each yields (ts, event) tuples in
        # timestamp order. heapq.merge lazily produces a globally sorted stream.
        iterators = [f.iter_events(start_time) for f in self.feeds.values()]
        merged = heapq.merge(*iterators, key=lambda x: x[0])

        log.info(
            "Replay starting: %d feeds, start_time=%s, speed=%sx",
            len(iterators),
            start_time.isoformat() if start_time else "earliest",
            self.speed,
        )

        prev_ts: Optional[datetime] = None
        count = 0
        for ts, event in merged:
            if prev_ts is not None:
                delta = (ts - prev_ts).total_seconds()
                sleep_for = delta / max(self.speed, 0.001)
                await self._interruptible_sleep(sleep_for)
            await self._resume.wait()
            self.current_event_ts = ts
            await self._broadcast(event)
            prev_ts = ts
            count += 1

        log.info("Replay finished (%d events)", count)

    def start(self, start_time: Optional[datetime] = None) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
        self._task = asyncio.create_task(self._run(start_time))
