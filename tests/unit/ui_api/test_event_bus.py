"""Unit tests for UIEventBus monotonic seq replay and non-blocking subscriber management."""
from __future__ import annotations

import asyncio

import pytest

from aidars.ui_api.events import UIEventBus


@pytest.mark.asyncio
async def test_event_bus_fanout_replay_and_slow_subscriber_eviction() -> None:
    bus = UIEventBus(buffer_size=100, subscriber_queue_size=4)

    missed_0, sub1 = bus.subscribe(last_seq=None)
    assert missed_0 == []

    # Publish 120 events; bounded deque retains latest 100
    for idx in range(1, 121):
        ev = bus.publish("job.progress", {"percent": float(idx)}, job_id="job-1")
        assert ev.seq == idx

    assert bus.latest_seq == 120

    # sub1 had queue_size=4 and never consumed, so it must have been evicted gracefully without blocking
    assert bus.subscriber_count == 0
    sub1.close()

    # Connect late subscriber with last_seq=115 -> replays seq 116..120
    missed, sub2 = bus.subscribe(last_seq=115)
    assert [e.seq for e in missed] == [116, 117, 118, 119, 120]

    # Live broadcast delivers seq 121 immediately
    bus.publish("job.completed", {"output_count": 4}, job_id="job-1")
    live_ev = await asyncio.wait_for(sub2.next_event(), timeout=1.0)
    assert live_ev is not None
    assert live_ev.seq == 121
    assert live_ev.type == "job.completed"
    assert live_ev.job_id == "job-1"

    # Reconnect from seq=0 gets last 100 buffered events (22..121)
    oldest_buffered = bus.replay_since(0)
    assert len(oldest_buffered) == 100
    assert oldest_buffered[0].seq == 22
    assert oldest_buffered[-1].seq == 121

    sub2.close()
    assert bus.subscriber_count == 0
