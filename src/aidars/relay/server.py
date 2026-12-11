"""Stateless zero-knowledge WebSocket binary relay for cross-ISP AIDAR mesh tunnels."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import hmac
import logging
import os
import re
import time
from typing import Any, Dict, Literal, Optional, Sequence

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
import uvicorn

logger = logging.getLogger(__name__)

DEFAULT_MAX_FRAME_BYTES = 4 * 1024 * 1024  # 4 MiB
DEFAULT_CHANNEL_TTL_SECONDS = 1800  # 30 minutes
_CHANNEL_RE = re.compile(r"^[A-Za-z0-9_-]{8,128}$")

RelayRole = Literal["host", "worker"]


@dataclass
class _RelayChannel:
    channel_id: str
    host: Optional[WebSocket] = None
    worker: Optional[WebSocket] = None
    updated_at: float = field(default_factory=time.monotonic)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


def _is_valid_channel_id(channel_id: str) -> bool:
    return bool(_CHANNEL_RE.match(channel_id or ""))


async def _safe_close(ws: Optional[WebSocket], *, code: int = 1000, reason: str = "") -> None:
    if ws is None:
        return
    try:
        await ws.close(code=code, reason=reason)
    except Exception:
        pass


def create_relay_app(
    *,
    max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    channel_ttl_seconds: float = DEFAULT_CHANNEL_TTL_SECONDS,
    auth_key: Optional[str] = None,
) -> FastAPI:
    """Create the stateless zero-knowledge AIDAR WebSocket binary relay application."""
    resolved_max_frame = max(1024, int(max_frame_bytes))
    resolved_ttl = max(10.0, float(channel_ttl_seconds))
    configured_auth = (
        auth_key.strip()
        if isinstance(auth_key, str) and auth_key.strip()
        else (os.environ.get("AIDAR_RELAY_AUTH_KEY", "").strip() or None)
    )

    channels: Dict[str, _RelayChannel] = {}
    channels_lock = asyncio.Lock()

    async def _reap_expired_channels() -> None:
        now = time.monotonic()
        stale: list[_RelayChannel] = []
        async with channels_lock:
            for cid, ch in list(channels.items()):
                if (now - ch.updated_at) > resolved_ttl:
                    stale.append(channels.pop(cid))
        for ch in stale:
            await _safe_close(ch.host, code=1001, reason="Channel idle TTL expired")
            await _safe_close(ch.worker, code=1001, reason="Channel idle TTL expired")

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        stop_event = asyncio.Event()

        async def _sweeper() -> None:
            interval = min(60.0, max(5.0, resolved_ttl / 4.0))
            while not stop_event.is_set():
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=interval)
                except asyncio.TimeoutError:
                    await _reap_expired_channels()

        sweep_task = asyncio.create_task(_sweeper())
        try:
            yield
        finally:
            stop_event.set()
            sweep_task.cancel()
            try:
                await sweep_task
            except asyncio.CancelledError:
                pass
            async with channels_lock:
                remaining = list(channels.values())
                channels.clear()
            for ch in remaining:
                await _safe_close(ch.host, code=1001, reason="Relay shutting down")
                await _safe_close(ch.worker, code=1001, reason="Relay shutting down")

    app = FastAPI(
        title="AIDAR Zero-Knowledge Relay",
        description="Stateless opaque binary WebSocket bridge for NAT/CGNAT mesh peers.",
        version="0.6.0",
        lifespan=lifespan,
    )
    app.state.relay_channels = channels

    @app.get("/health")
    async def relay_health() -> Dict[str, Any]:
        await _reap_expired_channels()
        return {
            "status": "ok",
            "active_channels": len(channels),
            "max_frame_bytes": resolved_max_frame,
        }

    @app.websocket("/v1/relay/{channel_id}/{role}")
    async def relay_channel_ws(websocket: WebSocket, channel_id: str, role: str) -> None:
        if not _is_valid_channel_id(channel_id) or role not in ("host", "worker"):
            await websocket.close(code=1008, reason="Invalid channel_id or role")
            return

        if configured_auth is not None:
            presented = (
                websocket.headers.get("x-relay-auth-key")
                or websocket.query_params.get("auth_key")
                or ""
            ).strip()
            if not presented or not hmac.compare_digest(presented, configured_auth):
                await websocket.close(code=1008, reason="Invalid relay auth key")
                return

        await websocket.accept()

        async with channels_lock:
            ch = channels.get(channel_id)
            if ch is None:
                ch = _RelayChannel(channel_id=channel_id)
                channels[channel_id] = ch

        old_socket: Optional[WebSocket] = None
        async with ch.lock:
            ch.updated_at = time.monotonic()
            if role == "host":
                old_socket = ch.host
                ch.host = websocket
            else:
                old_socket = ch.worker
                ch.worker = websocket

        if old_socket is not None and old_socket is not websocket:
            await _safe_close(old_socket, code=1001, reason="Replaced by new peer connection")

        try:
            while True:
                msg = await websocket.receive()
                msg_type = msg.get("type")
                if msg_type == "websocket.disconnect":
                    break

                payload = msg.get("bytes")
                if payload is None:
                    # Only opaque binary payloads are forwarded across the relay.
                    await websocket.close(code=1003, reason="Binary frames only")
                    break

                if len(payload) > resolved_max_frame:
                    await websocket.close(code=1009, reason="Frame exceeds max_frame_bytes")
                    break

                ch.updated_at = time.monotonic()
                peer_ws = ch.worker if role == "host" else ch.host
                if peer_ws is None:
                    continue

                try:
                    await peer_ws.send_bytes(payload)
                except Exception:
                    # Peer dropped while sending; disconnect cleanly.
                    await _safe_close(peer_ws, code=1001, reason="Peer transfer error")
                    break
        except WebSocketDisconnect:
            pass
        except asyncio.CancelledError:
            pass
        finally:
            peer_to_close: Optional[WebSocket] = None
            async with ch.lock:
                if role == "host" and ch.host is websocket:
                    ch.host = None
                    peer_to_close = ch.worker
                    ch.worker = None
                elif role == "worker" and ch.worker is websocket:
                    ch.worker = None
                    peer_to_close = ch.host
                    ch.host = None

            if peer_to_close is not None:
                await _safe_close(peer_to_close, code=1001, reason="Peer disconnected")

            async with channels_lock:
                existing = channels.get(channel_id)
                if existing is ch and existing.host is None and existing.worker is None:
                    channels.pop(channel_id, None)

    return app


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m aidars.relay.server",
        description="Run the stateless AIDAR zero-knowledge WebSocket relay server.",
    )
    parser.add_argument("--host", default="0.0.0.0", help="Bind host (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8765, help="Bind port (default: 8765)")
    parser.add_argument(
        "--max-frame-bytes",
        type=int,
        default=DEFAULT_MAX_FRAME_BYTES,
        help="Max allowed binary WebSocket frame size in bytes (default: 4 MiB)",
    )
    parser.add_argument(
        "--channel-ttl-seconds",
        type=float,
        default=DEFAULT_CHANNEL_TTL_SECONDS,
        help="Idle channel expiration TTL in seconds (default: 1800)",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    app = create_relay_app(
        max_frame_bytes=args.max_frame_bytes,
        channel_ttl_seconds=args.channel_ttl_seconds,
    )
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
