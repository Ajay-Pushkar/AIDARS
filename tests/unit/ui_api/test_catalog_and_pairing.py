"""Unit tests for schema-driven WorkloadCatalog and 6-digit PairingManager."""
from __future__ import annotations

from pathlib import Path

import pytest

from aidars.ui_api.catalog import WorkloadCatalog
from aidars.ui_api.errors import ActionableAPIError
from aidars.ui_api.events import UIEventBus
from aidars.ui_api.pairing import PairingManager


def test_workload_catalog_covers_all_adapters_and_valid_fields() -> None:
    catalog = WorkloadCatalog()
    schemas = catalog.list_schemas()
    ids = {s.id for s in schemas}

    assert {
        "blender_single_frame",
        "blender_fluid_navier_stokes",
        "blender_animation",
        "ml_distributed_training",
        "pytorch_ddp_training",
        "video_distributed_render",
        "llm_inference",
        "custom_script",
    }.issubset(ids)

    for s in schemas:
        assert s.label.strip()
        assert s.description.strip()
        assert s.category in ("3D & VFX", "AI & ML", "Video", "General")
        assert s.output_preview_type in ("image", "video", "metrics", "files")
        field_keys = [f.key for f in s.fields]
        assert len(field_keys) == len(set(field_keys)), f"Duplicate field keys in {s.id}"
        for f in s.fields:
            assert f.type in ("file", "directory", "select", "number", "boolean", "string")
            if f.type == "select":
                assert f.options and len(f.options) >= 2


def test_zero_hardcoded_worker_ids_across_src_aidars() -> None:
    src_root = Path(__file__).resolve().parents[3] / "src" / "aidars"
    for py_file in src_root.rglob("*.py"):
        text = py_file.read_text(encoding="utf-8", errors="ignore").lower()
        assert "pc-a" not in text, f"Hardcoded 'pc-a' found in {py_file}"
        assert "pc-b" not in text, f"Hardcoded 'pc-b' found in {py_file}"


def test_pairing_manager_6_digit_ttl_and_single_use_consumption() -> None:
    bus = UIEventBus()
    pm = PairingManager(event_bus=bus, worker_bootstrap_secret="scoped-worker-join-secret", default_coordinator_port=8444)

    session = pm.create_pairing_session(ttl_seconds=300, transport_mode="lan", now=1000.0)
    assert len(session.code) == 6
    assert session.code.isdigit()
    assert session.used is False
    assert session.expires_at == 1300.0
    assert len(session.host_endpoints) >= 1
    assert session.handshake_nonce

    # Wrong code fails cleanly
    wrong = f"{(int(session.code) + 1) % 1_000_000:06d}"
    with pytest.raises(ActionableAPIError) as exc_bad:
        pm.redeem_pairing_code(wrong, {"worker_id": "w-remote"}, now=1010.0)
    assert exc_bad.value.error.code == "PAIRING_CODE_INVALID"

    # Expired code fails with PAIRING_CODE_EXPIRED
    expired_sess = pm.create_pairing_session(ttl_seconds=300, now=2000.0)
    with pytest.raises(ActionableAPIError) as exc_exp:
        pm.redeem_pairing_code(expired_sess.code, {"worker_id": "w-remote"}, now=2301.0)
    assert exc_exp.value.error.code == "PAIRING_CODE_EXPIRED"

    # First redemption succeeds and returns scoped worker join credential (never UI session token)
    res = pm.redeem_pairing_code(session.code, {"worker_id": "w-remote", "hostname": "render-node"}, now=1050.0)
    assert res.paired is True
    assert res.worker_join_credential == "scoped-worker-join-secret"
    assert res.handshake_nonce == session.handshake_nonce

    # Single-use replay rejected atomically
    with pytest.raises(ActionableAPIError) as exc_replay:
        pm.redeem_pairing_code(session.code, {"worker_id": "w-attacker"}, now=1060.0)
    assert exc_replay.value.error.code == "PAIRING_CODE_INVALID"

    replayed = bus.replay_since(0)
    assert any(ev.type == "pairing.updated" and ev.payload.get("status") == "paired" for ev in replayed)
