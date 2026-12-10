"""AIDAR storage primitives for WAN-resilient CAS transfers."""
from aidars.storage.wan_transfer import (
    CompressionCodec,
    DEFAULT_WAN_CHUNK_SIZE,
    DEFAULT_WAN_CHUNK_THRESHOLD,
    TransferProgressSnapshot,
    WANBlobManifest,
    WANChunkMeta,
    WANTransferClient,
    WANTransferError,
    WANTransferSession,
    compress_payload,
    decompress_payload,
    detect_best_compression,
)

__all__ = [
    "CompressionCodec",
    "DEFAULT_WAN_CHUNK_SIZE",
    "DEFAULT_WAN_CHUNK_THRESHOLD",
    "TransferProgressSnapshot",
    "WANBlobManifest",
    "WANChunkMeta",
    "WANTransferClient",
    "WANTransferError",
    "WANTransferSession",
    "compress_payload",
    "decompress_payload",
    "detect_best_compression",
]
