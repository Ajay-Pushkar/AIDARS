"""Worker safety & resource guardrails with real OS idle detection."""
from __future__ import annotations

import ctypes
import sys
from typing import Any, Optional, Tuple

from pydantic import BaseModel, Field, field_validator

from aidars.ui_api.detector import UIConfigStore
from aidars.ui_api.events import UIEventBus


def _clamp_int(value: Any, low: int, high: int, default: int) -> int:
    try:
        parsed = int(round(float(value)))
    except (TypeError, ValueError):
        return default
    return max(low, min(high, parsed))


class WorkerGuardrails(BaseModel):
    """Per-worker safety thresholds and activity pause preferences."""

    max_cpu_percent: int = Field(default=75, ge=25, le=100)
    max_ram_percent: int = Field(default=70, ge=25, le=90)
    pause_when_active: bool = Field(default=False)
    idle_threshold_seconds: int = Field(default=120, ge=30, le=3600)
    paused_manually: bool = Field(default=False)

    @field_validator("max_cpu_percent", mode="before")
    @classmethod
    def _clamp_cpu(cls, v: Any) -> int:
        return _clamp_int(v, 25, 100, 75)

    @field_validator("max_ram_percent", mode="before")
    @classmethod
    def _clamp_ram(cls, v: Any) -> int:
        return _clamp_int(v, 25, 90, 70)

    @field_validator("idle_threshold_seconds", mode="before")
    @classmethod
    def _clamp_idle(cls, v: Any) -> int:
        return _clamp_int(v, 30, 3600, 120)


class GuardrailsStateResponse(BaseModel):
    """Canonical payload returned by GET and POST /api/v1/ui/settings/guardrails."""

    guardrails: WorkerGuardrails
    worker_accepting_jobs: bool
    worker_status_reason: str
    idle_seconds: float


class _LASTINPUTINFO(ctypes.Structure):
    _fields_ = [
        ("cbSize", ctypes.c_uint),
        ("dwTime", ctypes.c_uint),
    ]


def get_system_idle_seconds() -> float:
    """Return OS user input idle time in seconds via Win32 GetLastInputInfo + GetTickCount64.

    Returns 0.0 cleanly on non-Windows platforms or headless sessions without user32 access.
    """
    if sys.platform != "win32":
        return 0.0
    try:
        user32 = getattr(ctypes, "windll", None)
        if user32 is None:
            return 0.0
        lii = _LASTINPUTINFO()
        lii.cbSize = ctypes.sizeof(_LASTINPUTINFO)
        if not user32.user32.GetLastInputInfo(ctypes.byref(lii)):
            return 0.0
        user32.kernel32.GetTickCount64.restype = ctypes.c_uint64
        tick64 = int(user32.kernel32.GetTickCount64())
        # GetLastInputInfo dwTime is a 32-bit tick counter; handle 49.7-day wraparound.
        low32 = tick64 & 0xFFFFFFFF
        elapsed_ms = (low32 - int(lii.dwTime)) & 0xFFFFFFFF
        return max(0.0, elapsed_ms / 1000.0)
    except Exception:
        return 0.0


def should_accept_work(
    guardrails: WorkerGuardrails,
    idle_seconds: Optional[float] = None,
) -> Tuple[bool, str]:
    """Determine whether a worker should accept new chunks given current guardrails and OS idle time."""
    if guardrails.paused_manually:
        return (False, "paused_manually")
    if guardrails.pause_when_active:
        resolved_idle = get_system_idle_seconds() if idle_seconds is None else float(idle_seconds)
        if resolved_idle < float(guardrails.idle_threshold_seconds):
            return (False, "user_active")
    return (True, "ready")


class GuardrailsManager:
    """Loads, validates, persists, and broadcasts worker safety guardrails."""

    def __init__(
        self,
        config_store: Optional[UIConfigStore] = None,
        event_bus: Optional[UIEventBus] = None,
    ) -> None:
        self.config_store = config_store or UIConfigStore()
        self.event_bus = event_bus

    def get_guardrails(self) -> WorkerGuardrails:
        stored = self.config_store.get_guardrails()
        return WorkerGuardrails(**stored) if stored else WorkerGuardrails()

    def get_status(self, idle_seconds: Optional[float] = None) -> GuardrailsStateResponse:
        guardrails = self.get_guardrails()
        resolved_idle = get_system_idle_seconds() if idle_seconds is None else float(idle_seconds)
        accepting, reason = should_accept_work(guardrails, idle_seconds=resolved_idle)
        return GuardrailsStateResponse(
            guardrails=guardrails,
            worker_accepting_jobs=accepting,
            worker_status_reason=reason,
            idle_seconds=round(resolved_idle, 2),
        )

    def update_guardrails(
        self,
        guardrails: WorkerGuardrails,
        *,
        idle_seconds: Optional[float] = None,
    ) -> GuardrailsStateResponse:
        validated = WorkerGuardrails(**guardrails.model_dump())
        self.config_store.set_guardrails(validated.model_dump())
        resolved_idle = get_system_idle_seconds() if idle_seconds is None else float(idle_seconds)
        accepting, reason = should_accept_work(validated, idle_seconds=resolved_idle)
        response = GuardrailsStateResponse(
            guardrails=validated,
            worker_accepting_jobs=accepting,
            worker_status_reason=reason,
            idle_seconds=round(resolved_idle, 2),
        )
        if self.event_bus is not None:
            self.event_bus.publish(
                "guardrails.updated",
                payload=response.model_dump(mode="json"),
            )
        return response
