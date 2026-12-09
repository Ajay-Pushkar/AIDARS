"""Unit tests for ActionableError taxonomy, OS hardware probe reuse, and executable detection."""
from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from aidars.ui_api.detector import ToolDetector, UIConfigStore, validate_executable_path
from aidars.ui_api.errors import (
    ActionableAPIError,
    ActionableError,
    blender_not_found_error,
    ffmpeg_not_found_error,
    insufficient_ram_error,
    internal_engine_error,
    invalid_input_file_error,
    job_not_found_error,
    no_workers_online_error,
    pairing_code_expired_error,
    pairing_code_invalid_error,
    register_ui_error_handlers,
    unauthorized_session_error,
    worker_disconnected_error,
)


def _make_dummy_executable(path: Path, version_text: str = "Blender 4.5.11") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    if os.name == "nt":
        bat = path if path.suffix.lower() in (".bat", ".cmd") else path.with_suffix(".cmd")
        bat.write_text(f"@echo off\necho {version_text}\n", encoding="utf-8")
        return bat
    path.write_text(f"#!/bin/sh\necho '{version_text}'\n", encoding="utf-8")
    path.chmod(0o755)
    return path


def test_canonical_actionable_errors_serialize_cleanly_without_tracebacks() -> None:
    factories = [
        blender_not_found_error("checked PATH"),
        ffmpeg_not_found_error(),
        no_workers_online_error(),
        insufficient_ram_error(8192.0, 4096.0),
        invalid_input_file_error("Missing .blend", field="input_path"),
        job_not_found_error("job-missing"),
        pairing_code_invalid_error(),
        pairing_code_expired_error(),
        worker_disconnected_error("worker-1"),
        unauthorized_session_error(),
        internal_engine_error("Simulated crash", exc=RuntimeError("SecretTracebackContext\nFile foo.py, line 1")),
    ]

    seen_codes = set()
    for api_err in factories:
        assert isinstance(api_err, ActionableAPIError)
        err = api_err.error
        assert isinstance(err, ActionableError)
        seen_codes.add(err.code)
        dumped = json.dumps(err.model_dump(mode="json"))
        assert "Traceback (most recent call last)" not in dumped
        assert "SecretTracebackContext" not in dumped
        assert err.action.type
        assert err.action.label

    assert seen_codes == {
        "BLENDER_NOT_FOUND",
        "FFMPEG_NOT_FOUND",
        "NO_WORKERS_ONLINE",
        "INSUFFICIENT_RAM",
        "INVALID_INPUT_FILE",
        "JOB_NOT_FOUND",
        "PAIRING_CODE_INVALID",
        "PAIRING_CODE_EXPIRED",
        "WORKER_DISCONNECTED",
        "UNAUTHORIZED_SESSION",
        "INTERNAL_ENGINE_ERROR",
    }

    app = FastAPI()
    register_ui_error_handlers(app, standalone=True)

    @app.get("/api/v1/ui/boom")
    async def boom() -> None:
        raise RuntimeError("Sensitive traceback line 42")

    client = TestClient(app, raise_server_exceptions=False)
    resp = client.get("/api/v1/ui/boom")
    assert resp.status_code == 500
    body = resp.json()
    assert body["code"] == "INTERNAL_ENGINE_ERROR"
    assert body["action"]["type"] == "EXPORT_DIAGNOSTICS"
    assert "Sensitive traceback" not in json.dumps(body)


def test_tool_detector_precedence_and_validation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg_path = tmp_path / "ui_config.json"
    monkeypatch.setenv("AIDAR_UI_CONFIG_PATH", str(cfg_path))
    store = UIConfigStore()
    detector = ToolDetector(config_store=store)

    # Real OS hardware check via WorkerResourceMonitor
    hw = detector.detect_host_hardware()
    assert hw.cpu_cores_logical >= 1
    assert hw.ram_total_bytes > 0
    assert hw.disk_total_bytes > 0

    # Prepare distinct fake executables to verify env -> override precedence
    suffix = ".cmd" if os.name == "nt" else ""
    env_bin = _make_dummy_executable(tmp_path / "env_blender" / f"blender{suffix}", "Blender 4.4.0-env")
    override_bin = _make_dummy_executable(tmp_path / "override_blender" / f"blender{suffix}", "Blender 4.5.11-override")

    monkeypatch.setenv("AIDAR_BLENDER_PATH", str(env_bin))
    info_env = detector.detect_tool("blender")
    assert info_env.available is True
    assert info_env.source == "env"
    assert Path(info_env.executable_path) == env_bin
    assert info_env.version and "4.4.0-env" in info_env.version

    # Saving user override must take highest precedence over env and PATH
    saved_info = detector.set_tool_path("blender", str(override_bin))
    assert saved_info.available is True
    assert saved_info.source == "user_override"
    assert Path(saved_info.executable_path) == override_bin.resolve()
    assert saved_info.version and "4.5.11-override" in saved_info.version
    assert cfg_path.exists()

    # Reject non-existent path, directory path, and non-executable file
    with pytest.raises(ActionableAPIError) as exc_missing:
        validate_executable_path(str(tmp_path / "does_not_exist.exe"), tool="blender")
    assert exc_missing.value.error.code == "INVALID_INPUT_FILE"

    with pytest.raises(ActionableAPIError) as exc_dir:
        validate_executable_path(str(tmp_path), tool="blender")
    assert exc_dir.value.error.code == "INVALID_INPUT_FILE"

    plain_txt = tmp_path / "not_exec.txt"
    plain_txt.write_text("hello", encoding="utf-8")
    if os.name == "nt":
        # Non-executable extension on Windows should fail validation cleanly
        with pytest.raises(ActionableAPIError) as exc_txt:
            validate_executable_path(str(plain_txt), tool="blender")
        assert exc_txt.value.error.code == "INVALID_INPUT_FILE"
