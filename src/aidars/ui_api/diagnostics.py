"""Secret-scrubbed diagnostic bundle exporter for AIDAR alpha troubleshooting."""
from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import platform
import re
import sys
import tempfile
import threading
from typing import TYPE_CHECKING, Any, Deque, Dict, List, Optional, Sequence
import zipfile

from pydantic import BaseModel, Field

if TYPE_CHECKING:
    from aidars.ui_api.router import UIServiceState

_BEARER_RE = re.compile(r"(Bearer\s+)[A-Za-z0-9._~+/=-]{6,}", re.IGNORECASE)
_KV_SECRET_RE = re.compile(
    r"(?i)\b(AIDAR_UI_SESSION_TOKEN|AIDAR_WORKER_BOOTSTRAP_SECRET|AIDAR_RELAY_AUTH_KEY|"
    r"bootstrap_secret|admin_token|worker_join_credential|session_token|auth_key|api_key)\b"
    r"(\s*[:=]\s*[\"']?)([^\"'\s,;}{\]]+)"
)
_JSON_SECRET_RE = re.compile(
    r'(?i)("[^"]*(?:token|secret|password|credential|auth_key|api_key)[^"]*"\s*:\s*)"([^"]*)"'
)
_HEX64_RE = re.compile(r"(?<![0-9a-fA-F])[0-9a-fA-F]{64}(?![0-9a-fA-F])")
_SECRET_KEY_SUBSTRINGS = ("token", "secret", "password", "credential", "auth_key", "api_key")


class DiagnosticExportResponse(BaseModel):
    """Metadata returned by POST /api/v1/ui/diagnostics/export."""

    zip_path: str
    filename: str
    size_bytes: int = Field(..., ge=0)
    included_files: List[str] = Field(default_factory=list)


class MemoryLogRingBuffer(logging.Handler):
    """Thread-safe bounded in-memory log buffer for diagnostic bundle exports."""

    def __init__(self, max_lines: int = 500) -> None:
        super().__init__(level=logging.INFO)
        self._lines: Deque[str] = deque(maxlen=max(50, int(max_lines)))
        self._lock = threading.Lock()
        self.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = self.format(record)
        except Exception:
            msg = f"{record.levelname} {record.name}: {record.getMessage()}"
        with self._lock:
            self._lines.append(msg)

    def snapshot(self) -> List[str]:
        with self._lock:
            return list(self._lines)


_GLOBAL_LOG_BUFFER = MemoryLogRingBuffer(max_lines=600)


def attach_ui_log_buffer() -> MemoryLogRingBuffer:
    """Attach the shared ring buffer handler to the `aidars` logger once."""
    aidar_logger = logging.getLogger("aidars")
    if _GLOBAL_LOG_BUFFER not in aidar_logger.handlers:
        aidar_logger.addHandler(_GLOBAL_LOG_BUFFER)
    if aidar_logger.level == logging.NOTSET or aidar_logger.level > logging.INFO:
        aidar_logger.setLevel(logging.INFO)
    return _GLOBAL_LOG_BUFFER


def scrub_secrets(
    text: str,
    *,
    extra_secrets: Sequence[str] = (),
    redact_hex64: bool = True,
) -> str:
    """Redact Bearer tokens, known session/bootstrap secrets, and 64-char hex session tokens."""
    if not text:
        return ""
    cleaned = text
    for secret in extra_secrets:
        tok = (secret or "").strip()
        if len(tok) >= 6:
            cleaned = cleaned.replace(tok, "[REDACTED]")
    cleaned = _BEARER_RE.sub(r"\1[REDACTED]", cleaned)
    cleaned = _KV_SECRET_RE.sub(r"\1\2[REDACTED]", cleaned)
    cleaned = _JSON_SECRET_RE.sub(r'\1"[REDACTED]"', cleaned)
    if redact_hex64:
        cleaned = _HEX64_RE.sub("[REDACTED_HEX64]", cleaned)
    return cleaned


def sanitize_mapping(value: Any, *, extra_secrets: Sequence[str] = ()) -> Any:
    """Recursively redact sensitive dict keys and string secrets inside JSON structures."""
    if isinstance(value, dict):
        sanitized: Dict[str, Any] = {}
        for k, v in value.items():
            key_lower = str(k).lower()
            if any(marker in key_lower for marker in _SECRET_KEY_SUBSTRINGS):
                sanitized[str(k)] = "[REDACTED]" if v not in (None, "") else v
            else:
                sanitized[str(k)] = sanitize_mapping(v, extra_secrets=extra_secrets)
        return sanitized
    if isinstance(value, list):
        return [sanitize_mapping(item, extra_secrets=extra_secrets) for item in value]
    if isinstance(value, tuple):
        return [sanitize_mapping(item, extra_secrets=extra_secrets) for item in value]
    if isinstance(value, str):
        return scrub_secrets(value, extra_secrets=extra_secrets, redact_hex64=True)
    return value


def _collect_known_secrets(state: "UIServiceState") -> List[str]:
    candidates: List[str] = []
    explicit_tok = state.expected_session_token()
    if explicit_tok:
        candidates.append(explicit_tok)
    for env_name in (
        "AIDAR_UI_SESSION_TOKEN",
        "AIDAR_WORKER_BOOTSTRAP_SECRET",
        "AIDAR_RELAY_AUTH_KEY",
    ):
        val = os.environ.get(env_name, "").strip()
        if val:
            candidates.append(val)
    pairing_secret = getattr(state.pairing, "_worker_bootstrap_secret", None)
    if isinstance(pairing_secret, str) and pairing_secret.strip():
        candidates.append(pairing_secret.strip())
    return candidates


def resolve_diagnostics_output_dir(requested_dir: Optional[str | Path] = None) -> Path:
    """Choose a safe writable directory for exported diagnostic zip bundles."""
    if requested_dir is not None and str(requested_dir).strip():
        target = Path(str(requested_dir).strip()).expanduser()
        target.mkdir(parents=True, exist_ok=True)
        return target

    downloads = Path.home() / "Downloads"
    try:
        if downloads.is_dir() and os.access(downloads, os.W_OK):
            return downloads
    except OSError:
        pass

    fallback = Path(tempfile.gettempdir()) / "aidar_diagnostics"
    fallback.mkdir(parents=True, exist_ok=True)
    return fallback


def export_diagnostic_bundle(
    state: "UIServiceState",
    *,
    output_dir: Optional[str | Path] = None,
    extra_log_lines: Optional[Sequence[str]] = None,
) -> DiagnosticExportResponse:
    """Build a secret-scrubbed timestamped diagnostic archive and return its path/size."""
    target_dir = resolve_diagnostics_output_dir(output_dir)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    filename = f"aidar_diagnostics_{stamp}.zip"
    zip_path = target_dir / filename
    counter = 1
    while zip_path.exists():
        filename = f"aidar_diagnostics_{stamp}_{counter}.zip"
        zip_path = target_dir / filename
        counter += 1

    secrets = _collect_known_secrets(state)
    hw = state.detector.detect_host_hardware()
    tools = state.detector.detect_all_tools(include_version=True)
    guardrails_status = state.guardrails.get_status()

    system_summary = sanitize_mapping(
        {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "ui_mode": state.ui_mode,
            "coordinator_id": state.coordinator.coordinator_id,
            "os": {
                "system": platform.system(),
                "release": platform.release(),
                "version": platform.version(),
                "machine": platform.machine(),
            },
            "python_version": sys.version,
            "hardware": hw.model_dump(mode="json"),
            "tools": {k: v.model_dump(mode="json") for k, v in tools.items()},
            "guardrails": guardrails_status.model_dump(mode="json"),
            "worker_count": len(state.coordinator.registry.list_workers(active_only=False)),
        },
        extra_secrets=secrets,
    )

    ui_cfg_sanitized = sanitize_mapping(state.detector.config_store.load(), extra_secrets=secrets)

    with state.event_bus._lock:  # Snapshot bounded replay buffer cleanly without registering WS subscriber
        events_snapshot = [ev.model_dump(mode="json") for ev in state.event_bus._buffer]
    recent_events_sanitized = sanitize_mapping(events_snapshot, extra_secrets=secrets)

    log_lines = list(getattr(state, "log_buffer", _GLOBAL_LOG_BUFFER).snapshot())
    if extra_log_lines:
        log_lines.extend(str(line) for line in extra_log_lines)
    if not log_lines:
        log_lines.append("INFO aidars.ui_api: Diagnostic bundle exported (no buffered warnings/errors).")
    scrubbed_logs = scrub_secrets("\n".join(log_lines) + "\n", extra_secrets=secrets, redact_hex64=True)

    files_content: Dict[str, str] = {
        "system_summary.json": json.dumps(system_summary, indent=2, sort_keys=True),
        "ui_config_sanitized.json": json.dumps(ui_cfg_sanitized, indent=2, sort_keys=True),
        "recent_events.json": json.dumps(recent_events_sanitized, indent=2, sort_keys=True),
        "engine_logs.txt": scrubbed_logs,
    }

    with zipfile.ZipFile(zip_path, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for member_name, member_body in files_content.items():
            zf.writestr(member_name, member_body.encode("utf-8"))

    size_bytes = zip_path.stat().st_size
    return DiagnosticExportResponse(
        zip_path=str(zip_path.resolve()),
        filename=filename,
        size_bytes=size_bytes,
        included_files=list(files_content.keys()),
    )
