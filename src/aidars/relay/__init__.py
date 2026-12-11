"""AIDAR zero-knowledge stateless WebSocket binary relay package."""
from aidars.relay.server import (
    DEFAULT_CHANNEL_TTL_SECONDS,
    DEFAULT_MAX_FRAME_BYTES,
    create_relay_app,
)

__all__ = [
    "DEFAULT_CHANNEL_TTL_SECONDS",
    "DEFAULT_MAX_FRAME_BYTES",
    "create_relay_app",
]
