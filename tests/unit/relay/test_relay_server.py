"""Unit tests for the stateless zero-knowledge WebSocket binary relay server."""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from aidars.relay.server import create_relay_app


def test_relay_health_and_bidirectional_binary_bridge() -> None:
    app = create_relay_app(max_frame_bytes=64 * 1024)
    with TestClient(app) as client:
        h = client.get("/health")
        assert h.status_code == 200
        assert h.json()["status"] == "ok"
        assert h.json()["active_channels"] == 0
        assert h.json()["max_frame_bytes"] == 64 * 1024

        with client.websocket_connect("/v1/relay/channel_alpha_01/host") as host_ws:
            with client.websocket_connect("/v1/relay/channel_alpha_01/worker") as worker_ws:
                h_mid = client.get("/health")
                assert h_mid.json()["active_channels"] == 1

                opaque_to_host = b"\x00\x01\x02opaque-encrypted-worker-frame"
                worker_ws.send_bytes(opaque_to_host)
                assert host_ws.receive_bytes() == opaque_to_host

                opaque_to_worker = b"\xff\xfeopaque-encrypted-host-response"
                host_ws.send_bytes(opaque_to_worker)
                assert worker_ws.receive_bytes() == opaque_to_worker

        h_after = client.get("/health")
        assert h_after.json()["active_channels"] == 0


def test_relay_rejects_invalid_channel_role_auth_and_oversized_frame() -> None:
    app = create_relay_app(max_frame_bytes=1024, auth_key="relay-secret-42")
    with TestClient(app) as client:
        # Invalid short channel ID
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/v1/relay/bad/host?auth_key=relay-secret-42"):
                pass

        # Invalid role
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/v1/relay/valid_channel_001/observer?auth_key=relay-secret-42"):
                pass

        # Invalid auth key
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/v1/relay/valid_channel_001/host?auth_key=wrong"):
                pass

        # Valid host + worker, then oversized binary frame triggers close(1009)
        with client.websocket_connect("/v1/relay/valid_channel_001/host?auth_key=relay-secret-42") as host_ws:
            with client.websocket_connect("/v1/relay/valid_channel_001/worker?auth_key=relay-secret-42") as worker_ws:
                worker_ws.send_bytes(b"X" * 2048)
                with pytest.raises(WebSocketDisconnect) as exc_info:
                    worker_ws.receive_bytes()
                assert exc_info.value.code == 1009

                # Peer disconnect propagates cleanly to host
                with pytest.raises(WebSocketDisconnect):
                    host_ws.receive_bytes()
