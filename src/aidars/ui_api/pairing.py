"""6-digit single-use device pairing state machine for LAN and future Phase 3 mesh joins."""
from __future__ import annotations

from collections import deque
import hmac
import ipaddress
import re
import secrets
import socket
import threading
import time
from typing import Any, Deque, Dict, List, Literal, Optional

import psutil
from pydantic import BaseModel, Field

from aidars.ui_api.errors import (
    ActionableAPIError,
    ActionableError,
    ErrorAction,
    pairing_code_expired_error,
    pairing_code_invalid_error,
)
from aidars.ui_api.events import UIEventBus

TransportMode = Literal["lan", "mesh"]


class PairingSession(BaseModel):
    """State record for a single-use 6-digit pairing invitation."""

    code: str
    created_at: float
    expires_at: float
    used: bool = False
    transport_mode: TransportMode = "lan"
    host_endpoints: List[str] = Field(default_factory=list)
    handshake_nonce: str


class PairingRedeemResult(BaseModel):
    """Scoped join payload returned when a worker redeems a valid 6-digit pairing code."""

    paired: bool = True
    transport_mode: TransportMode
    coordinator_url: str
    host_endpoints: List[str]
    handshake_nonce: str
    worker_join_credential: str
    expires_at: float
    worker_info: Dict[str, Any] = Field(default_factory=dict)


def detect_non_loopback_ips() -> List[str]:
    """Discover non-loopback local IPv4 addresses dynamically (zero hardcoded LAN IPs)."""
    found: List[str] = []
    seen = set()
    try:
        for _, addrs in psutil.net_if_addrs().items():
            for addr in addrs:
                if addr.family != socket.AF_INET:
                    continue
                ip_str = (addr.address or "").split("%", 1)[0].strip()
                if not ip_str:
                    continue
                try:
                    ip_obj = ipaddress.ip_address(ip_str)
                except ValueError:
                    continue
                if ip_obj.is_loopback or ip_obj.is_link_local or ip_obj.is_unspecified:
                    continue
                if ip_str not in seen:
                    seen.add(ip_str)
                    found.append(ip_str)
    except Exception:
        pass

    if not found:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
                s.connect(("8.8.8.8", 80))
                candidate = s.getsockname()[0]
                if candidate and candidate != "127.0.0.1":
                    found.append(candidate)
        except OSError:
            pass

    if not found:
        found.append("127.0.0.1")
    return found


class PairingManager:
    """Thread-safe manager issuing and atomically consuming 6-digit pairing codes."""

    def __init__(
        self,
        event_bus: Optional[UIEventBus] = None,
        *,
        worker_bootstrap_secret: Optional[str] = None,
        default_coordinator_port: int = 8000,
        max_redeem_attempts_per_minute: int = 10,
    ) -> None:
        self._event_bus = event_bus
        self._worker_bootstrap_secret = worker_bootstrap_secret or secrets.token_urlsafe(24)
        self._default_port = int(default_coordinator_port)
        self._sessions: Dict[str, PairingSession] = {}
        self._failed_attempts: Dict[str, Deque[float]] = {}
        self._max_redeem_attempts = max(1, int(max_redeem_attempts_per_minute))
        self._rate_window_seconds = 60.0
        self._lock = threading.RLock()

    def set_bootstrap_secret(self, secret: str) -> None:
        if secret:
            with self._lock:
                self._worker_bootstrap_secret = secret

    def _prune_expired_locked(self, now: float) -> None:
        if len(self._sessions) < 64:
            return
        stale = [code for code, sess in self._sessions.items() if now > sess.expires_at + 60.0]
        for code in stale:
            del self._sessions[code]

    def create_pairing_session(
        self,
        *,
        ttl_seconds: int = 300,
        transport_mode: TransportMode = "lan",
        coordinator_port: Optional[int] = None,
        mesh_endpoint: Optional[str] = None,
        now: Optional[float] = None,
    ) -> PairingSession:
        """Mint a fresh CSPRNG 6-digit single-use pairing code and emit pairing.updated."""
        current_time = float(now if now is not None else time.time())
        ttl = max(10, min(3600, int(ttl_seconds)))
        port = int(coordinator_port if coordinator_port is not None else self._default_port)

        endpoints: List[str] = []
        if transport_mode == "mesh" and mesh_endpoint:
            endpoints.append(mesh_endpoint.rstrip("/"))
        for ip in detect_non_loopback_ips():
            ep = f"http://{ip}:{port}" if port > 0 else f"http://{ip}"
            if ep not in endpoints:
                endpoints.append(ep)

        with self._lock:
            self._prune_expired_locked(current_time)
            code = f"{secrets.randbelow(1_000_000):06d}"
            while code in self._sessions and not self._sessions[code].used:
                code = f"{secrets.randbelow(1_000_000):06d}"

            session = PairingSession(
                code=code,
                created_at=current_time,
                expires_at=current_time + float(ttl),
                used=False,
                transport_mode=transport_mode,
                host_endpoints=endpoints,
                handshake_nonce=secrets.token_urlsafe(24),
            )
            self._sessions[code] = session

        if self._event_bus is not None:
            self._event_bus.publish(
                "pairing.updated",
                {
                    "status": "code_created",
                    "transport_mode": transport_mode,
                    "expires_at": session.expires_at,
                    "host_endpoints": session.host_endpoints,
                },
            )
        return session

    def _record_failed_attempt_locked(self, client_key: str, now: float) -> None:
        bucket = self._failed_attempts.setdefault(client_key, deque())
        bucket.append(now)

    def _check_rate_limit_locked(self, client_key: str, now: float) -> None:
        bucket = self._failed_attempts.get(client_key)
        if not bucket:
            return
        cutoff = now - self._rate_window_seconds
        while bucket and bucket[0] < cutoff:
            bucket.popleft()
        if not bucket:
            self._failed_attempts.pop(client_key, None)
            return
        if len(bucket) >= self._max_redeem_attempts:
            raise ActionableAPIError(
                ActionableError(
                    code="PAIRING_CODE_INVALID",
                    title="Too many pairing attempts",
                    message="Wait a minute before retrying or generate a fresh pairing code on the host PC.",
                    recoverable=True,
                    action=ErrorAction(type="RETRY_PAIRING", label="Try Again", payload={}),
                ),
                status_code=429,
            )

    def redeem_pairing_code(
        self,
        code: str,
        worker_info: Optional[Dict[str, Any]] = None,
        *,
        now: Optional[float] = None,
        client_key: str = "default",
    ) -> PairingRedeemResult:
        """Atomically validate and consume a 6-digit pairing code, returning scoped worker join credentials."""
        current_time = float(now if now is not None else time.time())
        cleaned = re.sub(r"[\s-]+", "", str(code or ""))
        info = dict(worker_info or {})

        with self._lock:
            self._check_rate_limit_locked(client_key, current_time)

            if len(cleaned) != 6 or not cleaned.isdigit():
                self._record_failed_attempt_locked(client_key, current_time)
                raise pairing_code_invalid_error("Pairing code must be an exact 6-digit numeric code.")

            matched: Optional[PairingSession] = None
            for candidate_code, sess in self._sessions.items():
                if hmac.compare_digest(candidate_code, cleaned):
                    matched = sess
                    break

            if matched is None:
                self._record_failed_attempt_locked(client_key, current_time)
                raise pairing_code_invalid_error("Pairing code is invalid or unknown.")

            if current_time > matched.expires_at:
                self._record_failed_attempt_locked(client_key, current_time)
                raise pairing_code_expired_error()

            if matched.used:
                self._record_failed_attempt_locked(client_key, current_time)
                raise pairing_code_invalid_error("Pairing code has already been redeemed.")

            matched.used = True
            self._failed_attempts.pop(client_key, None)
            primary_url = matched.host_endpoints[0] if matched.host_endpoints else f"http://127.0.0.1:{self._default_port}"
            result = PairingRedeemResult(
                paired=True,
                transport_mode=matched.transport_mode,
                coordinator_url=primary_url,
                host_endpoints=list(matched.host_endpoints),
                handshake_nonce=matched.handshake_nonce,
                worker_join_credential=self._worker_bootstrap_secret,
                expires_at=matched.expires_at,
                worker_info=info,
            )

        if self._event_bus is not None:
            self._event_bus.publish(
                "pairing.updated",
                {
                    "status": "paired",
                    "transport_mode": matched.transport_mode,
                    "worker_id": info.get("worker_id") or info.get("hostname"),
                },
            )
        return result

    def get_session(self, code: str) -> Optional[PairingSession]:
        cleaned = re.sub(r"[\s-]+", "", str(code or ""))
        with self._lock:
            return self._sessions.get(cleaned)
