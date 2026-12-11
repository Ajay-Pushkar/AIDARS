"""Unit tests for one-click secret-scrubbed diagnostic bundle export."""
from __future__ import annotations

import json
import logging
from pathlib import Path
import zipfile

from fastapi.testclient import TestClient

from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.ui_api.detector import ToolDetector, UIConfigStore
from aidars.ui_api.diagnostics import export_diagnostic_bundle, scrub_secrets
from aidars.ui_api.router import UIServiceState, create_ui_api_app


def test_scrub_secrets_redacts_tokens_and_headers() -> None:
    raw = (
        "Authorization: Bearer abcdef1234567890_secret\n"
        "AIDAR_UI_SESSION_TOKEN=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n"
        '{"bootstrap_secret": "join-sec-999", "admin_token": "adm-555", "ok": "normal"}\n'
    )
    scrubbed = scrub_secrets(raw, extra_secrets=["my-live-token-xyz"])
    assert "abcdef1234567890_secret" not in scrubbed
    assert "0123456789abcdef0123456789abcdef" not in scrubbed
    assert "join-sec-999" not in scrubbed
    assert "adm-555" not in scrubbed
    assert "[REDACTED]" in scrubbed
    assert '"ok": "normal"' in scrubbed


def test_diagnostic_bundle_export_scrubs_all_secrets_inside_zip(tmp_path: Path) -> None:
    cfg_path = tmp_path / "ui_config.json"
    store = UIConfigStore(config_path=cfg_path)
    store.save(
        {
            "tools": {"blender": "C:/Blender/blender.exe"},
            "relay_url": "wss://relay.aidar.example",
            "admin_token": "super-secret-admin-token-001",
            "bootstrap_secret": "super-secret-bootstrap-999",
        }
    )

    session_tok = "ab" * 32  # 64-char hex session token
    state = UIServiceState(
        cas_adapter=LocalCASAdapter(cas_dir=tmp_path / "cas"),
        detector=ToolDetector(config_store=store),
        ui_mode="desktop",
        session_token=session_tok,
    )
    logging.getLogger("aidars.ui_api.test").warning(
        "Auth header Authorization: Bearer %s bootstrap_secret=leak-me-123",
        session_tok,
    )
    state.event_bus.publish("pairing.updated", payload={"status": "paired", "token": "leak-event-tok"})

    export_dir = tmp_path / "exports"
    result = export_diagnostic_bundle(
        state,
        output_dir=export_dir,
        extra_log_lines=[f"raw token line {session_tok}"],
    )
    zip_file = Path(result.zip_path)
    assert zip_file.exists()
    assert result.size_bytes > 0
    assert set(result.included_files) == {
        "system_summary.json",
        "ui_config_sanitized.json",
        "recent_events.json",
        "engine_logs.txt",
    }

    with zipfile.ZipFile(zip_file, "r") as zf:
        for member in zf.namelist():
            content = zf.read(member).decode("utf-8")
            assert session_tok not in content, f"Session token leaked in {member}"
            assert "super-secret-admin-token-001" not in content
            assert "super-secret-bootstrap-999" not in content
            assert "leak-me-123" not in content
            assert "leak-event-tok" not in content

        cfg_dump = json.loads(zf.read("ui_config_sanitized.json").decode("utf-8"))
        assert cfg_dump["relay_url"] == "wss://relay.aidar.example"
        assert cfg_dump["admin_token"] == "[REDACTED]"

    # Also test route POST /api/v1/ui/diagnostics/export
    app = create_ui_api_app(state=state, start_background_tasks=False)
    with TestClient(app) as client:
        resp = client.post(
            "/api/v1/ui/diagnostics/export",
            headers={"Authorization": f"Bearer {session_tok}"},
            json={"output_dir": str(export_dir)},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert Path(body["zip_path"]).exists()
        assert body["filename"].endswith(".zip")
