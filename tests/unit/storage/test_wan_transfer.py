"""Unit tests for chunked, resumable, zstd/zlib-compressed WAN CAS transfers."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Dict, List

import pytest

from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.storage.wan_transfer import (
    CompressionCodec,
    TransferProgressSnapshot,
    WANChunkMeta,
    WANTransferClient,
    WANTransferError,
    WANTransferSession,
    compress_payload,
    decompress_payload,
    detect_best_compression,
)


def _sample_compressible_blob(size: int = 220_000) -> bytes:
    """Generate deterministic structured binary content resembling .blend/EXR blocks."""
    block = b"AIDAR_VDB_VOXEL_FRAME_HEADER_0001_DATA_" * 16 + os.urandom(0)
    repeats = (size // len(block)) + 1
    return (block * repeats)[:size]


def test_compression_roundtrip_and_codec_tagging() -> None:
    payload = _sample_compressible_blob(65_536)
    detected = detect_best_compression()
    assert detected in ("zstd", "zlib")

    compressed, used_codec = compress_payload(payload, codec=detected)
    assert used_codec == detected
    assert len(compressed) < len(payload)
    assert decompress_payload(compressed, used_codec) == payload

    # Explicit zlib fallback works regardless of zstd availability
    z_comp, z_codec = compress_payload(payload, codec="zlib")
    assert z_codec == "zlib"
    assert decompress_payload(z_comp, "zlib") == payload

    # Uncompressed passthrough
    raw_comp, raw_codec = compress_payload(payload, codec="none")
    assert raw_codec == "none"
    assert raw_comp == payload
    assert decompress_payload(raw_comp, "none") == payload


def test_resumable_chunked_upload_skips_staged_chunks_and_commits_cas(tmp_path: Path) -> None:
    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    session = WANTransferSession(cas_dir=cas.cas_dir, cas_adapter=cas)

    blob = _sample_compressible_blob(200_000)
    blob_sha = hashlib.sha256(blob).hexdigest()
    chunk_size = 64 * 1024  # 4 chunks

    manifest = WANTransferSession.build_manifest(blob, chunk_size=chunk_size)
    assert manifest.total_chunks == 4
    assert manifest.total_raw_size == len(blob)
    assert manifest.blob_sha256 == blob_sha
    assert manifest.compression in ("zstd", "zlib")

    # Simulate partial upload that drops right after chunk 1 completes (chunks 0 & 1 staged)
    uploaded_first_pass: List[int] = []

    class SimulatedDrop(RuntimeError):
        pass

    def flaky_upload(idx: int, compressed: bytes, meta: WANChunkMeta, codec: CompressionCodec) -> None:
        if idx == 2:
            raise SimulatedDrop("Simulated residential WAN socket drop on chunk 2")
        session.accept_chunk(
            blob_sha256=blob_sha,
            chunk_index=idx,
            payload=compressed,
            expected_chunk_sha256=meta.sha256,
            compression=codec,
            expected_raw_size=meta.raw_size,
        )
        uploaded_first_pass.append(idx)

    client = WANTransferClient(chunk_size=chunk_size, max_retries_per_chunk=2, base_retry_delay_seconds=0.0)
    with pytest.raises(WANTransferError):
        client.upload_blob(
            blob,
            query_missing=session.missing_chunks,
            upload_chunk=flaky_upload,
            finalize_blob=lambda m: session.finalize(
                blob_sha256=m.blob_sha256,
                total_chunks=m.total_chunks,
                total_raw_size=m.total_raw_size,
            ),
        )

    assert uploaded_first_pass == [0, 1]
    assert session.missing_chunks(blob_sha, 4) == [2, 3]
    assert not cas.has_asset(blob_sha)

    # Resume transfer -> verify chunks 0 & 1 are NOT re-uploaded!
    uploaded_second_pass: List[int] = []
    progress_events: List[TransferProgressSnapshot] = []

    def healthy_upload(idx: int, compressed: bytes, meta: WANChunkMeta, codec: CompressionCodec) -> None:
        uploaded_second_pass.append(idx)
        session.accept_chunk(
            blob_sha256=blob_sha,
            chunk_index=idx,
            payload=compressed,
            expected_chunk_sha256=meta.sha256,
            compression=codec,
            expected_raw_size=meta.raw_size,
        )

    resume_client = WANTransferClient(
        chunk_size=chunk_size,
        max_retries_per_chunk=3,
        base_retry_delay_seconds=0.0,
        progress_callback=progress_events.append,
    )
    resume_client.upload_blob(
        blob,
        query_missing=session.missing_chunks,
        upload_chunk=healthy_upload,
        finalize_blob=lambda m: session.finalize(
            blob_sha256=m.blob_sha256,
            total_chunks=m.total_chunks,
            total_raw_size=m.total_raw_size,
        ),
    )

    assert uploaded_second_pass == [2, 3]
    assert cas.has_asset(blob_sha)
    assert cas.get_asset_path(blob_sha).read_bytes() == blob  # type: ignore[union-attr]
    # Staging directory for this blob is cleaned up upon atomic commit
    assert not (cas.cas_dir / "staging" / blob_sha).exists()
    assert len(progress_events) >= 3
    assert progress_events[-1].resumed_chunks == 2
    assert progress_events[-1].completed_chunks == 4
    assert progress_events[-1].bytes_transferred == len(blob)


def test_corrupt_chunk_and_transient_retry_handling(tmp_path: Path) -> None:
    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    session = WANTransferSession(cas_dir=cas.cas_dir, cas_adapter=cas)

    blob = b"XYZ_3D_SCENE_GEOMETRY_" * 4000
    blob_sha = hashlib.sha256(blob).hexdigest()
    manifest = WANTransferSession.build_manifest(blob, chunk_size=32 * 1024)

    first_chunk_raw = blob[: 32 * 1024]
    compressed_ok, codec = compress_payload(first_chunk_raw)
    tampered = b"CORRUPT!" + compressed_ok[8:]

    with pytest.raises(WANTransferError):
        session.accept_chunk(
            blob_sha256=blob_sha,
            chunk_index=0,
            payload=tampered,
            expected_chunk_sha256=manifest.chunks[0].sha256,
            compression=codec,
            expected_raw_size=manifest.chunks[0].raw_size,
        )
    assert 0 in session.missing_chunks(blob_sha, manifest.total_chunks)

    # Verify exponential retry succeeds when chunk 0 fails once and succeeds on retry 2
    attempts: Dict[int, int] = {}

    def transient_flaky_upload(idx: int, payload: bytes, meta: WANChunkMeta, used_codec: CompressionCodec) -> None:
        attempts[idx] = attempts.get(idx, 0) + 1
        if idx == 0 and attempts[idx] == 1:
            raise TimeoutError("transient timeout")
        session.accept_chunk(
            blob_sha256=blob_sha,
            chunk_index=idx,
            payload=payload,
            expected_chunk_sha256=meta.sha256,
            compression=used_codec,
            expected_raw_size=meta.raw_size,
        )

    client = WANTransferClient(chunk_size=32 * 1024, max_retries_per_chunk=3, base_retry_delay_seconds=0.0)
    client.upload_blob(
        blob,
        query_missing=session.missing_chunks,
        upload_chunk=transient_flaky_upload,
        finalize_blob=lambda m: session.finalize(
            blob_sha256=m.blob_sha256,
            total_chunks=m.total_chunks,
            total_raw_size=m.total_raw_size,
        ),
    )
    assert attempts[0] == 2
    assert cas.has_asset(blob_sha)
