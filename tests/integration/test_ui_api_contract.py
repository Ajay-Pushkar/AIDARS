"""Integration tests for all 9 Local UI API routes, OpenAPI export, WS events, and desktop sidecar."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.distributed.models import WorkerCapabilities, WorkerRegistrationPayload, WorkerResourceProfile
from aidars.distributed.worker import DistributedWorker
from aidars.ui_api.detector import ToolDetector, UIConfigStore
from aidars.ui_api.router import UIServiceState, create_ui_api_app
from aidars.ui_api.sidecar import UI_SESSION_TOKEN_ENV


def _register_dummy_worker(state: UIServiceState, worker_id: str = "node-alpha") -> None:
    profile = WorkerResourceProfile(
        worker_id=worker_id,
        endpoint_url="http://127.0.0.1:9911",
        ip_address="127.0.0.1",
        cpu_cores_total=8,
        cpu_cores_logical=8,
        cpu_cores_physical=4,
        cpu_freq_mhz=3600.0,
        cpu_utilization_percent=5.0,
        ram_total_bytes=16 * 1024**3,
        ram_available_bytes=12 * 1024**3,
        can_execute_workloads=True,
    )
    payload = WorkerRegistrationPayload(
        worker_id=worker_id,
        endpoint_url="http://127.0.0.1:9911",
        ip_address="127.0.0.1",
        port=9911,
        hostname="render-alpha",
        capabilities=WorkerCapabilities(),
        tags={"cap:python": "true", "cap:blender": "true", "cap:ffmpeg": "true"},
        capacity_bytes=50 * 1024**3,
        used_bytes=0,
        resource_profile=profile,
        can_execute_workloads=True,
    )
    state.coordinator.register_worker_sync(payload)


def test_openapi_schema_and_auth_enforcement(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AIDAR_UI_CONFIG_PATH", str(tmp_path / "ui_config.json"))
    token = "test-desktop-session-token-xyz"
    state = UIServiceState(
        cas_adapter=LocalCASAdapter(tmp_path / "ui_cas"),
        ui_mode="desktop",
        session_token=token,
    )
    app = create_ui_api_app(state=state, ui_mode="desktop", session_token=token, start_background_tasks=False)

    schema = app.openapi()
    paths = set(schema["paths"].keys())
    expected_http_routes = {
        "/api/v1/ui/bootstrap",
        "/api/v1/ui/workloads/catalog",
        "/api/v1/ui/jobs",
        "/api/v1/ui/jobs/{job_id}/cancel",
        "/api/v1/ui/jobs/{job_id}/artifacts",
        "/api/v1/ui/nodes/pair",
        "/api/v1/ui/settings/tools",
        "/api/v1/ui/shutdown",
    }
    assert expected_http_routes.issubset(paths)
    assert any(getattr(r, "path", None) == "/api/v1/ui/events" for r in app.routes)
    assert "ActionableError" in schema["components"]["schemas"]
    assert "WorkloadSchema" in schema["components"]["schemas"]

    client = TestClient(app)

    # Unauthenticated calls MUST return 401 UNAUTHORIZED_SESSION ActionableError
    unauth = client.get("/api/v1/ui/bootstrap")
    assert unauth.status_code == 401
    assert unauth.json()["code"] == "UNAUTHORIZED_SESSION"

    wrong = client.get("/api/v1/ui/workloads/catalog", headers={"Authorization": "Bearer wrong-token"})
    assert wrong.status_code == 401
    assert wrong.json()["code"] == "UNAUTHORIZED_SESSION"

    # Authorized bootstrap & catalog succeed
    headers = {"Authorization": f"Bearer {token}"}
    boot = client.get("/api/v1/ui/bootstrap", headers=headers)
    assert boot.status_code == 200
    bdata = boot.json()
    assert bdata["ui_mode"] == "desktop"
    assert bdata["host_hardware"]["cpu_cores_logical"] >= 1
    assert "blender" in bdata["tools"]
    assert "ffmpeg" in bdata["tools"]

    cat = client.get("/api/v1/ui/workloads/catalog", headers=headers)
    assert cat.status_code == 200
    assert len(cat.json()) >= 6


def test_ui_api_validation_job_dispatch_ws_cancel_artifacts_and_pairing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("AIDAR_UI_CONFIG_PATH", str(tmp_path / "ui_config.json"))
    monkeypatch.setenv("AIDAR_UI_CAS_DIR", str(tmp_path / "ui_cas"))
    token = "ui-contract-secret-token"
    detector = ToolDetector(config_store=UIConfigStore(tmp_path / "ui_config.json"))
    state = UIServiceState(ui_mode="desktop", session_token=token, detector=detector)
    app = create_ui_api_app(state=state, ui_mode="desktop", session_token=token, start_background_tasks=False)
    headers = {"Authorization": f"Bearer {token}"}

    # Force missing Blender so BLENDER_NOT_FOUND triggers cleanly
    monkeypatch.setenv("AIDAR_BLENDER_PATH", "")
    monkeypatch.setenv("AIDAR_BLENDER_EXECUTABLE", "")
    monkeypatch.setattr(detector, "_find_blender", lambda: (None, "missing"))

    fake_blend = tmp_path / "scene.blend"
    fake_blend.write_bytes(b"BLENDER-v405")
    script_py = tmp_path / "sample.py"
    script_py.write_text("print('hi')\n", encoding="utf-8")

    client = TestClient(app)

    # 1. Missing tool -> BLENDER_NOT_FOUND ActionableError
    r_missing_tool = client.post(
        "/api/v1/ui/jobs",
        headers=headers,
        json={
            "workload_type": "blender_animation",
            "inputs": {"input_path": str(fake_blend), "frame_start": 1, "frame_end": 4},
        },
    )
    assert r_missing_tool.status_code == 422
    assert r_missing_tool.json()["code"] == "BLENDER_NOT_FOUND"
    assert r_missing_tool.json()["action"]["type"] == "PICK_EXECUTABLE"

    # 2. Configure tool override via POST /api/v1/ui/settings/tools
    dummy_exec = tmp_path / ("blender.cmd" if os.name == "nt" else "blender")
    dummy_exec.write_text("@echo off\necho Blender 4.5.11\n" if os.name == "nt" else "#!/bin/sh\necho Blender 4.5.11\n")
    if os.name != "nt":
        dummy_exec.chmod(0o755)
    monkeypatch.undo()
    monkeypatch.setenv("AIDAR_UI_CONFIG_PATH", str(tmp_path / "ui_config.json"))
    r_tool = client.post(
        "/api/v1/ui/settings/tools",
        headers=headers,
        json={"tool": "blender", "executable_path": str(dummy_exec)},
    )
    assert r_tool.status_code == 200
    assert r_tool.json()["available"] is True

    # 3. Missing input file -> INVALID_INPUT_FILE
    r_bad_file = client.post(
        "/api/v1/ui/jobs",
        headers=headers,
        json={"workload_type": "custom_script", "inputs": {"script_path": str(tmp_path / "nope.py")}},
    )
    assert r_bad_file.status_code == 400
    assert r_bad_file.json()["code"] == "INVALID_INPUT_FILE"

    # 4. Valid inputs with zero online workers -> NO_WORKERS_ONLINE
    r_no_workers = client.post(
        "/api/v1/ui/jobs",
        headers=headers,
        json={"workload_type": "custom_script", "inputs": {"script_path": str(script_py)}},
    )
    assert r_no_workers.status_code == 503
    assert r_no_workers.json()["code"] == "NO_WORKERS_ONLINE"
    assert r_no_workers.json()["action"]["type"] == "OPEN_ADD_DEVICE"

    # 5. Register active worker, connect WS client, submit job, verify events & cancel
    _register_dummy_worker(state, "node-dynamic-01")
    with client.websocket_connect(f"/api/v1/ui/events?token={token}") as ws:
        r_submit = client.post(
            "/api/v1/ui/jobs",
            headers=headers,
            json={"workload_type": "custom_script", "inputs": {"script_path": str(script_py)}},
        )
        assert r_submit.status_code == 202, r_submit.text
        job_id = r_submit.json()["job_id"]
        assert r_submit.json()["status"] == "queued"

        ev1 = ws.receive_json()
        assert ev1["type"] == "job.queued"
        assert ev1["job_id"] == job_id

        # Populate CAS artifacts + frame_manifest.json on the job to verify chronological ordering
        f2_bytes = b"\x89PNG\r\n\x1a\nFRAME2"
        f1_bytes = b"\x89PNG\r\n\x1a\nFRAME1"
        h2 = state.cas.store_bytes(f2_bytes)
        h1 = state.cas.store_bytes(f1_bytes)
        manifest_bytes = json.dumps({h2: "frame_000002.png", h1: "frame_000001.png"}).encode("utf-8")
        hm = state.cas.store_bytes(manifest_bytes)
        state.coordinator.artifact_registry.record_artifacts(
            producer_workload_id=r_submit.json()["workload_id"],
            producer_job_id=job_id,
            content_hashes=[h2, h1, hm],
            sizes={h2: len(f2_bytes), h1: len(f1_bytes), hm: len(manifest_bytes)},
        )

        r_art = client.get(f"/api/v1/ui/jobs/{job_id}/artifacts", headers=headers)
        assert r_art.status_code == 200
        arts = r_art.json()["artifacts"]
        assert [a["filename"] for a in arts] == ["frame_000001.png", "frame_000002.png", "frame_manifest.json"]
        assert arts[0]["mime_type"] == "image/png"
        assert arts[0]["local_path"]

        r_cancel = client.post(f"/api/v1/ui/jobs/{job_id}/cancel", headers=headers)
        assert r_cancel.status_code == 200
        assert r_cancel.json()["cancelled"] is True

    # 6. Pairing create_code -> join_code without leaking session token
    r_pair_create = client.post(
        "/api/v1/ui/nodes/pair",
        headers=headers,
        json={"action": "create_code", "ttl_seconds": 120, "transport_mode": "lan"},
    )
    assert r_pair_create.status_code == 200
    code = r_pair_create.json()["session"]["code"]
    assert len(code) == 6 and code.isdigit()

    r_pair_join = client.post(
        "/api/v1/ui/nodes/pair",
        headers=headers,
        json={"action": "join_code", "code": code, "worker_info": {"worker_id": "remote-node-2"}},
    )
    assert r_pair_join.status_code == 200
    redeemed = r_pair_join.json()["redeemed"]
    assert redeemed["paired"] is True
    assert redeemed["worker_join_credential"] != token


def test_desktop_sidecar_subprocess_handshake_auth_and_shutdown(tmp_path: Path) -> None:
    env = os.environ.copy()
    env.pop(UI_SESSION_TOKEN_ENV, None)

    # 1. Desktop mode fails fast if AIDAR_UI_SESSION_TOKEN is missing
    missing_tok = subprocess.run(
        [sys.executable, "-m", "aidars.ui_api.sidecar", "--ui-port", "0", "--ui-mode", "desktop"],
        env=env,
        capture_output=True,
        text=True,
        timeout=10.0,
    )
    assert missing_tok.returncode != 0
    assert UI_SESSION_TOKEN_ENV in missing_tok.stderr

    # 2. Desktop mode refuses non-loopback host
    env[UI_SESSION_TOKEN_ENV] = "sidecar-live-token-001"
    non_loopback = subprocess.run(
        [sys.executable, "-m", "aidars.ui_api.sidecar", "--ui-port", "0", "--ui-mode", "desktop", "--host", "0.0.0.0"],
        env=env,
        capture_output=True,
        text=True,
        timeout=10.0,
    )
    assert non_loopback.returncode != 0

    # 3. Normal desktop sidecar startup emits single-line JSON readiness handshake and shuts down cleanly
    env["AIDAR_UI_CAS_DIR"] = str(tmp_path / "sidecar_cas")
    env["AIDAR_UI_CONFIG_PATH"] = str(tmp_path / "sidecar_cfg.json")
    proc = subprocess.Popen(
        [sys.executable, "-m", "aidars.ui_api.sidecar", "--ui-port", "0", "--ui-mode", "desktop"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        line = proc.stdout.readline()
        assert line.strip(), f"Empty stdout handshake; stderr={proc.stderr.read() if proc.stderr else ''}"
        handshake = json.loads(line)
        assert handshake["ready"] is True
        assert handshake["host"] == "127.0.0.1"
        assert isinstance(handshake["port"], int) and handshake["port"] > 0
        assert handshake["mode"] == "desktop"
        base_url = f"http://{handshake['host']}:{handshake['port']}"

        # Unauthenticated request rejected with 401
        r_unauth = httpx.get(f"{base_url}/api/v1/ui/bootstrap", timeout=5.0)
        assert r_unauth.status_code == 401
        assert r_unauth.json()["code"] == "UNAUTHORIZED_SESSION"

        # Authenticated bootstrap succeeds
        headers = {"Authorization": f"Bearer {env[UI_SESSION_TOKEN_ENV]}"}
        r_boot = httpx.get(f"{base_url}/api/v1/ui/bootstrap", headers=headers, timeout=5.0)
        assert r_boot.status_code == 200
        assert r_boot.json()["ui_mode"] == "desktop"

        # Graceful shutdown via POST /api/v1/ui/shutdown exits with code 0
        r_shut = httpx.post(f"{base_url}/api/v1/ui/shutdown", headers=headers, timeout=5.0)
        assert r_shut.status_code == 200
        assert r_shut.json()["shutting_down"] is True

        rc = proc.wait(timeout=10.0)
        assert rc == 0
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5.0)


def test_pair_unreachable_host_returns_503_actionable_error(tmp_path: Path) -> None:
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        unused_port = s.getsockname()[1]

    state = UIServiceState(
        cas_adapter=LocalCASAdapter(cas_dir=tmp_path / "cas"),
        detector=ToolDetector(config_store=UIConfigStore(config_path=tmp_path / "cfg.json")),
        ui_mode="desktop",
        session_token="phase3-pair-token",
    )
    app = create_ui_api_app(state=state, start_background_tasks=False)
    headers = {"Authorization": "Bearer phase3-pair-token"}

    with TestClient(app) as client:
        resp = client.post(
            "/api/v1/ui/nodes/pair",
            headers=headers,
            json={
                "action": "join_code",
                "code": "123456",
                "host_url": f"http://127.0.0.1:{unused_port}",
            },
        )
        assert resp.status_code == 503
        body = resp.json()
        assert body["code"] == "HOST_UNREACHABLE"
        assert body["recoverable"] is True
        assert body["action"]["type"] == "RETRY_PAIRING"
        assert "Traceback" not in resp.text


def test_guardrails_routes_bootstrap_and_ws_event(tmp_path: Path) -> None:
    cfg_path = tmp_path / "ui_cfg.json"
    state = UIServiceState(
        cas_adapter=LocalCASAdapter(cas_dir=tmp_path / "cas"),
        detector=ToolDetector(config_store=UIConfigStore(config_path=cfg_path)),
        ui_mode="desktop",
        session_token="phase3-guard-token",
    )
    app = create_ui_api_app(state=state, start_background_tasks=False)
    headers = {"Authorization": "Bearer phase3-guard-token"}

    with TestClient(app) as client:
        boot = client.get("/api/v1/ui/bootstrap", headers=headers)
        assert boot.status_code == 200
        boot_json = boot.json()
        assert "guardrails" in boot_json
        assert boot_json["guardrails"]["max_cpu_percent"] == 75
        assert boot_json["worker_accepting_jobs"] is True

        g_get = client.get("/api/v1/ui/settings/guardrails", headers=headers)
        assert g_get.status_code == 200
        assert g_get.json()["guardrails"]["max_ram_percent"] == 70

        with client.websocket_connect("/api/v1/ui/events?token=phase3-guard-token&last_seq=0") as ws:
            g_post = client.post(
                "/api/v1/ui/settings/guardrails",
                headers=headers,
                json={
                    "max_cpu_percent": 55,
                    "max_ram_percent": 60,
                    "pause_when_active": True,
                    "idle_threshold_seconds": 180,
                    "paused_manually": True,
                },
            )
            assert g_post.status_code == 200
            posted = g_post.json()
            assert posted["guardrails"]["max_cpu_percent"] == 55
            assert posted["worker_accepting_jobs"] is False
            assert posted["worker_status_reason"] == "paused_manually"

            ev = ws.receive_json()
            assert ev["type"] == "guardrails.updated"
            assert ev["payload"]["guardrails"]["paused_manually"] is True


def test_wan_cas_chunk_http_resumable_roundtrip(tmp_path: Path) -> None:
    from aidars.storage.wan_transfer import WANTransferSession, compress_payload

    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    state = UIServiceState(
        cas_adapter=cas,
        detector=ToolDetector(config_store=UIConfigStore(config_path=tmp_path / "cfg.json")),
        ui_mode="desktop",
        session_token="phase3-wan-token",
    )
    app = create_ui_api_app(state=state, start_background_tasks=False)
    headers = {"Authorization": "Bearer phase3-wan-token"}

    blob = b"AIDAR_PHASE3_WAN_HTTP_CAS_PAYLOAD_" * 3000
    manifest = WANTransferSession.build_manifest(blob, chunk_size=32 * 1024)

    with TestClient(app) as client:
        r_miss = client.get(
            f"/api/v1/ui/cas/wan/{manifest.blob_sha256}/missing",
            params={"total_chunks": manifest.total_chunks},
            headers=headers,
        )
        assert r_miss.status_code == 200
        assert r_miss.json()["missing_chunks"] == list(range(manifest.total_chunks))

        for chunk_meta in manifest.chunks:
            start = chunk_meta.index * manifest.chunk_size
            raw_slice = blob[start : start + manifest.chunk_size]
            comp, codec = compress_payload(raw_slice, codec=manifest.compression)
            r_up = client.post(
                f"/api/v1/ui/cas/wan/{manifest.blob_sha256}/chunks/{chunk_meta.index}",
                headers={
                    **headers,
                    "X-Chunk-Sha256": chunk_meta.sha256,
                    "X-Compression": codec,
                    "X-Raw-Size": str(chunk_meta.raw_size),
                    "X-Total-Chunks": str(manifest.total_chunks),
                    "X-Total-Bytes": str(manifest.total_raw_size),
                },
                content=comp,
            )
            assert r_up.status_code == 200

        r_fin = client.post(
            f"/api/v1/ui/cas/wan/{manifest.blob_sha256}/complete",
            headers=headers,
            json={
                "total_chunks": manifest.total_chunks,
                "total_raw_size": manifest.total_raw_size,
                "compression": manifest.compression,
            },
        )
        assert r_fin.status_code == 200
        assert r_fin.json()["committed"] is True
        assert cas.has_asset(manifest.blob_sha256)
        assert cas.get_asset_path(manifest.blob_sha256).read_bytes() == blob  # type: ignore[union-attr]


def test_diagnostics_export_and_relay_setting_roundtrip(tmp_path: Path) -> None:
    import zipfile

    cfg_path = tmp_path / "ui_cfg.json"
    state = UIServiceState(
        cas_adapter=LocalCASAdapter(cas_dir=tmp_path / "cas"),
        detector=ToolDetector(config_store=UIConfigStore(config_path=cfg_path)),
        ui_mode="desktop",
        session_token="phase4-diag-token-secret-xyz",
    )
    app = create_ui_api_app(state=state, start_background_tasks=False)
    headers = {"Authorization": "Bearer phase4-diag-token-secret-xyz"}

    with TestClient(app) as client:
        r_set = client.post(
            "/api/v1/ui/settings/relay",
            headers=headers,
            json={"relay_url": "wss://relay.aidar.example:8080/"},
        )
        assert r_set.status_code == 200
        assert r_set.json()["relay_url"] == "wss://relay.aidar.example:8080"

        r_boot = client.get("/api/v1/ui/bootstrap", headers=headers)
        assert r_boot.status_code == 200
        assert r_boot.json()["relay_url"] == "wss://relay.aidar.example:8080"

        export_dir = tmp_path / "diag_out"
        r_diag = client.post(
            "/api/v1/ui/diagnostics/export",
            headers=headers,
            json={"output_dir": str(export_dir)},
        )
        assert r_diag.status_code == 200
        diag_json = r_diag.json()
        zip_path = Path(diag_json["zip_path"])
        assert zip_path.exists()
        assert diag_json["size_bytes"] > 0

        with zipfile.ZipFile(zip_path, "r") as zf:
            for name in zf.namelist():
                raw = zf.read(name).decode("utf-8")
                assert "phase4-diag-token-secret-xyz" not in raw


def test_two_separate_sidecars_pairing_end_to_end(tmp_path: Path) -> None:
    """Spin up Host A and Worker B sidecars with distinct session tokens and pair end-to-end."""
    host_token = "host-a-session-token-111111"
    worker_token = "worker-b-session-token-999999"

    def _spawn_sidecar(tag: str, tok: str) -> subprocess.Popen[str]:
        env = os.environ.copy()
        env[UI_SESSION_TOKEN_ENV] = tok
        env["AIDAR_UI_CAS_DIR"] = str(tmp_path / f"{tag}_cas")
        env["AIDAR_UI_CONFIG_PATH"] = str(tmp_path / f"{tag}_cfg.json")
        return subprocess.Popen(
            [sys.executable, "-m", "aidars.ui_api.sidecar", "--ui-port", "0", "--ui-mode", "desktop"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    proc_a = _spawn_sidecar("host_a", host_token)
    proc_b = _spawn_sidecar("worker_b", worker_token)
    try:
        assert proc_a.stdout is not None and proc_b.stdout is not None
        hs_a = json.loads(proc_a.stdout.readline())
        hs_b = json.loads(proc_b.stdout.readline())
        url_a = f"http://{hs_a['host']}:{hs_a['port']}"
        url_b = f"http://{hs_b['host']}:{hs_b['port']}"

        headers_a = {"Authorization": f"Bearer {host_token}"}
        headers_b = {"Authorization": f"Bearer {worker_token}"}

        # 1. Host A generates a 6-digit pairing code using Host A's private session token
        r_create = httpx.post(
            f"{url_a}/api/v1/ui/nodes/pair",
            headers=headers_a,
            json={"action": "create_code", "ttl_seconds": 300, "transport_mode": "lan"},
            timeout=5.0,
        )
        assert r_create.status_code == 200, r_create.text
        code = r_create.json()["session"]["code"]
        assert len(code) == 6 and code.isdigit()

        # 2. Worker B without host_url cannot silently pass Host A's code
        r_missing_host = httpx.post(
            f"{url_b}/api/v1/ui/nodes/pair",
            headers=headers_b,
            json={"action": "join_code", "code": code},
            timeout=5.0,
        )
        assert r_missing_host.status_code == 400
        assert r_missing_host.json()["code"] == "PAIRING_CODE_INVALID"

        # 3. Worker B joins Host A via /nodes/pair -> {host_url}/nodes/pair/redeem (without Host A's token)
        formatted_code = f"{code[:3]}-{code[3:]}"
        r_join = httpx.post(
            f"{url_b}/api/v1/ui/nodes/pair",
            headers=headers_b,
            json={
                "action": "join_code",
                "code": formatted_code,
                "host_url": url_a,
                "worker_info": {"worker_id": "alpha-worker-b", "hostname": "alpha-worker-b"},
            },
            timeout=10.0,
        )
        assert r_join.status_code == 200, r_join.text
        redeemed = r_join.json()["redeemed"]
        assert redeemed["paired"] is True
        assert redeemed["worker_join_credential"]
        assert redeemed["worker_join_credential"] != host_token
        assert redeemed["worker_join_credential"] != worker_token

        # 4. Host A's bootstrap node list immediately includes Worker B with hardware telemetry
        r_boot = httpx.get(f"{url_a}/api/v1/ui/bootstrap", headers=headers_a, timeout=5.0)
        assert r_boot.status_code == 200
        workers = r_boot.json()["workers"]
        matched = [w for w in workers if w["worker_id"] == "alpha-worker-b"]
        assert len(matched) == 1, f"Expected alpha-worker-b in Host A workers: {workers}"
        assert matched[0]["status"] == "active"
        assert (matched[0]["cpu_cores_logical"] or 0) >= 1

        # Clean shutdown of both sidecars
        assert httpx.post(f"{url_a}/api/v1/ui/shutdown", headers=headers_a, timeout=5.0).status_code == 200
        assert httpx.post(f"{url_b}/api/v1/ui/shutdown", headers=headers_b, timeout=5.0).status_code == 200
        assert proc_a.wait(timeout=10.0) == 0
        assert proc_b.wait(timeout=10.0) == 0
    finally:
        for proc in (proc_a, proc_b):
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=5.0)


