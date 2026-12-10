"""Unit tests for worker safety & resource guardrails and Windows idle detection."""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

from aidars.ui_api.detector import UIConfigStore
from aidars.ui_api.events import UIEventBus
from aidars.ui_api.guardrails import (
    GuardrailsManager,
    WorkerGuardrails,
    get_system_idle_seconds,
    should_accept_work,
)


def test_worker_guardrails_clamps_out_of_bounds_values() -> None:
    low = WorkerGuardrails(
        max_cpu_percent=5,
        max_ram_percent=10,
        idle_threshold_seconds=5,
        pause_when_active=True,
        paused_manually=False,
    )
    assert low.max_cpu_percent == 25
    assert low.max_ram_percent == 25
    assert low.idle_threshold_seconds == 30

    high = WorkerGuardrails(
        max_cpu_percent=200,
        max_ram_percent=99,
        idle_threshold_seconds=99999,
    )
    assert high.max_cpu_percent == 100
    assert high.max_ram_percent == 90
    assert high.idle_threshold_seconds == 3600


def test_should_accept_work_matrix() -> None:
    paused = WorkerGuardrails(paused_manually=True, pause_when_active=False)
    assert should_accept_work(paused, idle_seconds=9999.0) == (False, "paused_manually")

    active_pc = WorkerGuardrails(paused_manually=False, pause_when_active=True, idle_threshold_seconds=120)
    assert should_accept_work(active_pc, idle_seconds=15.0) == (False, "user_active")
    assert should_accept_work(active_pc, idle_seconds=120.0) == (True, "ready")

    always_on = WorkerGuardrails(paused_manually=False, pause_when_active=False)
    assert should_accept_work(always_on, idle_seconds=0.0) == (True, "ready")


@pytest.mark.asyncio
async def test_guardrails_persist_in_ui_config_and_broadcast_event(tmp_path: Path) -> None:
    cfg_path = tmp_path / "ui_config.json"
    store = UIConfigStore(config_path=cfg_path)
    store.set_tool_override("blender", "C:/Blender/blender.exe")

    bus = UIEventBus(buffer_size=16)
    mgr = GuardrailsManager(config_store=store, event_bus=bus)

    # Defaults before saving
    assert mgr.get_guardrails() == WorkerGuardrails()

    updated = mgr.update_guardrails(
        WorkerGuardrails(
            max_cpu_percent=60,
            max_ram_percent=65,
            pause_when_active=True,
            idle_threshold_seconds=180,
            paused_manually=True,
        ),
        idle_seconds=10.0,
    )
    assert updated.worker_accepting_jobs is False
    assert updated.worker_status_reason == "paused_manually"
    assert updated.guardrails.max_cpu_percent == 60

    raw = json.loads(cfg_path.read_text(encoding="utf-8"))
    # Preserves existing tool overrides alongside guardrails
    assert raw["tools"]["blender"] == "C:/Blender/blender.exe"
    assert raw["guardrails"]["max_ram_percent"] == 65
    assert raw["guardrails"]["paused_manually"] is True

    reloaded = GuardrailsManager(config_store=UIConfigStore(config_path=cfg_path)).get_guardrails()
    assert reloaded == updated.guardrails

    missed, sub = bus.subscribe(last_seq=0)
    sub.close()
    assert any(ev.type == "guardrails.updated" for ev in missed)


def test_get_system_idle_seconds_smoke() -> None:
    idle = get_system_idle_seconds()
    assert isinstance(idle, float)
    assert idle >= 0.0
    if sys.platform == "win32":
        # Real Win32 tick delta should be finite and well below 100 days
        assert idle < 8_640_000.0
