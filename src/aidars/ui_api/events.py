"""Async WebSocket event bus with bounded replay buffer and monotonic sequence IDs."""
from __future__ import annotations

import asyncio
from collections import deque
from datetime import datetime, timezone
from typing import Any, Deque, Dict, List, Literal, Optional, Set
import threading

from pydantic import BaseModel, Field

UIEventType = Literal[
    "node.telemetry",
    "job.queued",
    "job.progress",
    "chunk.rescued",
    "job.completed",
    "job.failed",
    "error.actionable",
    "pairing.updated",
    "transfer.progress",
    "guardrails.updated",
]


class UIEvent(BaseModel):
    """Canonical event envelope pushed over WS /api/v1/ui/events."""

    seq: int
    timestamp: str
    type: UIEventType
    job_id: Optional[str] = None
    payload: Dict[str, Any] = Field(default_factory=dict)


class UIEventSubscription:
    """Async iterator / queue handle for a single WebSocket client."""

    def __init__(self, bus: "UIEventBus", queue: asyncio.Queue[Optional[UIEvent]]) -> None:
        self._bus = bus
        self._queue = queue
        self.closed = False

    async def next_event(self, timeout: Optional[float] = None) -> Optional[UIEvent]:
        if timeout is None:
            return await self._queue.get()
        return await asyncio.wait_for(self._queue.get(), timeout=timeout)

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            self._bus._remove_subscriber(self._queue)


class UIEventBus:
    """In-memory publish/subscribe bus supporting bounded reconnect replay (`last_seq`)."""

    def __init__(self, buffer_size: int = 100, subscriber_queue_size: int = 256) -> None:
        self._buffer: Deque[UIEvent] = deque(maxlen=max(1, int(buffer_size)))
        self._subscriber_queue_size = max(1, int(subscriber_queue_size))
        self._seq: int = 0
        self._lock = threading.Lock()
        self._subscribers: Set[tuple[asyncio.AbstractEventLoop, asyncio.Queue[Optional[UIEvent]]]] = set()

    @property
    def latest_seq(self) -> int:
        with self._lock:
            return self._seq

    @property
    def subscriber_count(self) -> int:
        with self._lock:
            return len(self._subscribers)

    def publish(
        self,
        event_type: UIEventType,
        payload: Optional[Dict[str, Any]] = None,
        *,
        job_id: Optional[str] = None,
    ) -> UIEvent:
        """Record an event with monotonic `seq` and fan out non-blockingly to subscribers."""
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self._lock:
            self._seq += 1
            event = UIEvent(
                seq=self._seq,
                timestamp=ts,
                type=event_type,
                job_id=job_id,
                payload=dict(payload or {}),
            )
            self._buffer.append(event)
            subs = list(self._subscribers)

        for loop, q in subs:
            if loop.is_closed():
                self._remove_subscriber(q)
                continue
            try:
                current_loop = asyncio.get_running_loop()
            except RuntimeError:
                current_loop = None

            if current_loop is loop:
                self._deliver_to_queue(q, event)
            else:
                try:
                    loop.call_soon_threadsafe(self._deliver_to_queue, q, event)
                except RuntimeError:
                    self._remove_subscriber(q)
        return event

    def _deliver_to_queue(self, q: asyncio.Queue[Optional[UIEvent]], event: UIEvent) -> None:
        if q.full():
            # Drop slow/stalled subscriber rather than blocking producers or healthy clients.
            self._remove_subscriber(q)
            try:
                while not q.empty():
                    q.get_nowait()
                q.put_nowait(None)
            except Exception:
                pass
            return
        try:
            q.put_nowait(event)
        except asyncio.QueueFull:
            self._remove_subscriber(q)

    def replay_since(self, last_seq: Optional[int] = None) -> List[UIEvent]:
        """Return buffered events strictly newer than `last_seq`."""
        with self._lock:
            if last_seq is None:
                return []
            return [ev for ev in self._buffer if ev.seq > last_seq]

    def subscribe(self, last_seq: Optional[int] = None) -> tuple[List[UIEvent], UIEventSubscription]:
        """Register an async subscriber and atomically capture missed buffered events."""
        loop = asyncio.get_running_loop()
        q: asyncio.Queue[Optional[UIEvent]] = asyncio.Queue(maxsize=self._subscriber_queue_size)
        with self._lock:
            missed = [ev for ev in self._buffer if last_seq is not None and ev.seq > last_seq]
            self._subscribers.add((loop, q))
        return missed, UIEventSubscription(self, q)

    def _remove_subscriber(self, q: asyncio.Queue[Optional[UIEvent]]) -> None:
        with self._lock:
            self._subscribers = {(lp, sq) for (lp, sq) in self._subscribers if sq is not q}

    def close_all(self) -> None:
        """Notify all active subscribers to shut down cleanly."""
        with self._lock:
            subs = list(self._subscribers)
            self._subscribers.clear()
        for loop, q in subs:
            if loop.is_closed():
                continue
            try:
                current_loop = asyncio.get_running_loop()
            except RuntimeError:
                current_loop = None
            if current_loop is loop:
                try:
                    q.put_nowait(None)
                except asyncio.QueueFull:
                    pass
            else:
                try:
                    loop.call_soon_threadsafe(self._safe_put_none, q)
                except RuntimeError:
                    pass

    @staticmethod
    def _safe_put_none(q: asyncio.Queue[Optional[UIEvent]]) -> None:
        try:
            q.put_nowait(None)
        except asyncio.QueueFull:
            pass
