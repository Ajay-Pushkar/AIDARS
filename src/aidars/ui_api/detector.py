"""OS hardware profiling reuse, tool executable discovery, and local UI configuration storage."""
from __future__ import annotations

import glob
import json
import os
import platform
import shutil
import subprocess
from pathlib import Path
from typing import Any, Dict, Literal, Optional, Tuple

from pydantic import BaseModel, Field

from aidars.distributed.resources import WorkerResourceMonitor
from aidars.distributed.runtime import (
    _resolve_blender_executable,
    _resolve_ffmpeg_executable,
)
from aidars.ui_api.errors import invalid_input_file_error

ToolName = Literal["blender", "ffmpeg"]


class DetectedToolInfo(BaseModel):
    """Auto-detected or user-configured external binary status."""

    tool: ToolName
    available: bool
    executable_path: Optional[str] = None
    version: Optional[str] = None
    source: Literal["user_override", "env", "path", "system_scan", "missing"] = "missing"


class HostHardwareSummary(BaseModel):
    """Real OS hardware telemetry for the local desktop host machine."""

    hostname: str
    os_name: str
    os_release: str
    cpu_cores_logical: int
    cpu_cores_physical: int
    cpu_freq_mhz: float
    cpu_utilization_percent: float
    ram_total_bytes: int
    ram_available_bytes: int
    disk_total_bytes: int
    disk_free_bytes: int
    gpu_available: bool
    gpu_device_name: Optional[str] = None
    vram_total_bytes: int = 0
    vram_available_bytes: int = 0


def resolve_ui_config_path() -> Path:
    """Resolve JSON config location, respecting AIDAR_UI_CONFIG_PATH override."""
    override = os.environ.get("AIDAR_UI_CONFIG_PATH", "").strip()
    if override:
        return Path(override)
    if os.name == "nt":
        base = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
        return Path(base) / "AIDAR" / "ui_config.json"
    xdg = os.environ.get("XDG_CONFIG_HOME") or str(Path.home() / ".config")
    return Path(xdg) / "aidar" / "ui_config.json"


class UIConfigStore:
    """Persistent JSON configuration for user-selected tool paths."""

    def __init__(self, config_path: Optional[Path] = None) -> None:
        self._explicit_path = config_path

    @property
    def path(self) -> Path:
        return self._explicit_path if self._explicit_path is not None else resolve_ui_config_path()

    def load(self) -> Dict[str, Any]:
        p = self.path
        if not p.exists():
            return {"tools": {}}
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                return {"tools": {}}
            data.setdefault("tools", {})
            return data
        except Exception:
            return {"tools": {}}

    def save(self, data: Dict[str, Any]) -> Path:
        p = self.path
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")
        os.replace(tmp, p)
        return p

    def get_tool_override(self, tool: str) -> Optional[str]:
        tools = self.load().get("tools") or {}
        val = tools.get(tool)
        return str(val).strip() if isinstance(val, str) and val.strip() else None

    def set_tool_override(self, tool: str, executable_path: str) -> Path:
        data = self.load()
        tools = dict(data.get("tools") or {})
        tools[tool] = executable_path
        data["tools"] = tools
        return self.save(data)

    def get_guardrails(self) -> Dict[str, Any]:
        raw = self.load().get("guardrails")
        return dict(raw) if isinstance(raw, dict) else {}

    def set_guardrails(self, guardrails: Dict[str, Any]) -> Path:
        data = self.load()
        data["guardrails"] = dict(guardrails)
        return self.save(data)

    def get_relay_url(self) -> Optional[str]:
        raw = self.load().get("relay_url")
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
        env_url = os.environ.get("AIDAR_RELAY_URL", "").strip()
        return env_url or None

    def set_relay_url(self, relay_url: Optional[str]) -> Optional[str]:
        cleaned = (relay_url or "").strip()
        if cleaned:
            lower = cleaned.lower()
            if not (
                lower.startswith("ws://")
                or lower.startswith("wss://")
                or lower.startswith("http://")
                or lower.startswith("https://")
            ):
                raise invalid_input_file_error(
                    "Relay URL must start with wss://, ws://, https://, or http://.",
                    field="relay_url",
                )
        data = self.load()
        if cleaned:
            data["relay_url"] = cleaned.rstrip("/")
        else:
            data.pop("relay_url", None)
        self.save(data)
        return data.get("relay_url")


def validate_executable_path(raw_path: str, tool: str = "executable") -> str:
    """Validate that a user-submitted executable path points to an actual runnable file."""
    cleaned = str(raw_path or "").strip()
    if not cleaned:
        raise invalid_input_file_error(f"No path was provided for {tool}.", field="executable_path")

    candidate = Path(cleaned)
    if not candidate.exists():
        raise invalid_input_file_error(
            f"Selected {tool} path does not exist: {cleaned}",
            field="executable_path",
        )
    if not candidate.is_file():
        raise invalid_input_file_error(
            f"Selected {tool} path is not a file: {cleaned}",
            field="executable_path",
        )
    if os.name == "nt":
        if candidate.suffix.lower() not in (".exe", ".bat", ".cmd", ".com"):
            raise invalid_input_file_error(
                f"Selected {tool} file does not appear executable: {cleaned}",
                field="executable_path",
            )
    else:
        if not os.access(candidate, os.X_OK):
            raise invalid_input_file_error(
                f"Selected {tool} file is missing execute permission: {cleaned}",
                field="executable_path",
            )
    return str(candidate.resolve())


def _is_usable_binary(path_str: Optional[str]) -> bool:
    if not path_str:
        return False
    p = Path(path_str)
    if not (p.exists() and p.is_file()):
        return False
    if os.name == "nt":
        return p.suffix.lower() in (".exe", ".bat", ".cmd", ".com")
    return os.access(p, os.X_OK)


class ToolDetector:
    """Auto-detects Blender, FFmpeg, and local host hardware telemetry with version caching."""

    def __init__(self, config_store: Optional[UIConfigStore] = None) -> None:
        self.config_store = config_store or UIConfigStore()
        self._version_cache: Dict[Tuple[str, int], Optional[str]] = {}
        self._hardware_monitor: Optional[WorkerResourceMonitor] = None

    def _get_monitor(self) -> WorkerResourceMonitor:
        if self._hardware_monitor is None:
            self._hardware_monitor = WorkerResourceMonitor(
                worker_id="local-host",
                endpoint_url="http://127.0.0.1:0",
                ip_address="127.0.0.1",
            )
        return self._hardware_monitor

    def detect_host_hardware(self) -> HostHardwareSummary:
        """Profile real local CPU, RAM, GPU, and disk capacity via WorkerResourceMonitor."""
        prof = self._get_monitor().get_profile()
        disk = shutil.disk_usage(str(Path.home()))
        return HostHardwareSummary(
            hostname=platform.node() or "local-pc",
            os_name=platform.system(),
            os_release=platform.release(),
            cpu_cores_logical=prof.cpu_cores_logical,
            cpu_cores_physical=prof.cpu_cores_physical,
            cpu_freq_mhz=round(prof.cpu_freq_mhz, 1),
            cpu_utilization_percent=round(prof.cpu_utilization_percent, 1),
            ram_total_bytes=prof.ram_total_bytes,
            ram_available_bytes=prof.ram_available_bytes,
            disk_total_bytes=disk.total,
            disk_free_bytes=disk.free,
            gpu_available=prof.gpu_available,
            gpu_device_name=prof.gpu_device_name,
            vram_total_bytes=prof.vram_total_bytes,
            vram_available_bytes=prof.vram_available_bytes,
        )

    def _extract_version(self, executable_path: str) -> Optional[str]:
        p = Path(executable_path)
        try:
            mtime_ns = p.stat().st_mtime_ns
        except OSError:
            return None

        cache_key = (str(p), mtime_ns)
        if cache_key in self._version_cache:
            return self._version_cache[cache_key]

        version_text: Optional[str] = None
        try:
            proc = subprocess.run(
                [str(p), "--version"],
                capture_output=True,
                text=True,
                timeout=3.0,
            )
            out = (proc.stdout or proc.stderr or "").strip()
            if out:
                version_text = out.splitlines()[0].strip()
        except Exception:
            version_text = None

        self._version_cache[cache_key] = version_text
        return version_text

    def _find_blender(self) -> Tuple[Optional[str], str]:
        override = self.config_store.get_tool_override("blender")
        if _is_usable_binary(override):
            return override, "user_override"

        for env_key in ("AIDAR_BLENDER_PATH", "AIDAR_BLENDER_EXECUTABLE"):
            env_val = os.environ.get(env_key, "").strip()
            if _is_usable_binary(env_val):
                return env_val, "env"

        on_path = shutil.which("blender")
        if _is_usable_binary(on_path):
            return on_path, "path"

        if os.name == "nt":
            pf_matches = sorted(
                glob.glob(r"C:\Program Files\Blender Foundation\Blender *\blender.exe"),
                reverse=True,
            )
            for cand in pf_matches:
                if _is_usable_binary(cand):
                    return cand, "system_scan"

        runtime_resolved = _resolve_blender_executable("blender")
        if runtime_resolved != "blender" and _is_usable_binary(runtime_resolved):
            return runtime_resolved, "system_scan"

        return None, "missing"

    def _find_ffmpeg(self) -> Tuple[Optional[str], str]:
        override = self.config_store.get_tool_override("ffmpeg")
        if _is_usable_binary(override):
            return override, "user_override"

        for env_key in ("AIDAR_FFMPEG_PATH", "AIDAR_FFMPEG_EXECUTABLE"):
            env_val = os.environ.get(env_key, "").strip()
            if _is_usable_binary(env_val):
                return env_val, "env"

        on_path = shutil.which("ffmpeg")
        if _is_usable_binary(on_path):
            return on_path, "path"

        runtime_resolved = _resolve_ffmpeg_executable("ffmpeg")
        if runtime_resolved != "ffmpeg" and _is_usable_binary(runtime_resolved):
            return runtime_resolved, "system_scan"

        return None, "missing"

    def detect_tool(self, tool: ToolName, *, include_version: bool = True) -> DetectedToolInfo:
        """Detect a single external tool following strict precedence rules."""
        if tool == "blender":
            exe_path, source = self._find_blender()
        elif tool == "ffmpeg":
            exe_path, source = self._find_ffmpeg()
        else:
            raise invalid_input_file_error(f"Unsupported tool '{tool}'.", field="tool")

        version = self._extract_version(exe_path) if (exe_path and include_version) else None
        return DetectedToolInfo(
            tool=tool,
            available=exe_path is not None,
            executable_path=exe_path,
            version=version,
            source=source,  # type: ignore[arg-type]
        )

    def detect_all_tools(self, *, include_version: bool = True) -> Dict[str, DetectedToolInfo]:
        """Return detection status for every supported external tool."""
        return {
            "blender": self.detect_tool("blender", include_version=include_version),
            "ffmpeg": self.detect_tool("ffmpeg", include_version=include_version),
        }

    def set_tool_path(self, tool: ToolName, raw_path: str) -> DetectedToolInfo:
        """Validate and persist a user-configured executable path for a tool."""
        resolved = validate_executable_path(raw_path, tool=tool)
        self.config_store.set_tool_override(tool, resolved)
        return self.detect_tool(tool, include_version=True)
