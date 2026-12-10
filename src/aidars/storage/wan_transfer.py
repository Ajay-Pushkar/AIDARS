"""Chunked, resumable, zstd-compressed WAN CAS transfer engine."""
from __future__ import annotations

import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import time
import zlib
from typing import Any, Callable, Dict, List, Literal, Optional, Sequence

from pydantic import BaseModel, Field

from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.distributed.models import validate_sha256_hex

CompressionCodec = Literal["zstd", "zlib", "none"]

DEFAULT_WAN_CHUNK_THRESHOLD = 4 * 1024 * 1024  # 4 MiB
DEFAULT_WAN_CHUNK_SIZE = 1 * 1024 * 1024  # 1 MiB

try:
    from compression import zstd as _stdlib_zstd  # Python 3.14+ stdlib
except ImportError:  # pragma: no cover - older Python fallback
    _stdlib_zstd = None  # type: ignore[assignment]


class WANTransferError(Exception):
    """Raised on chunk corruption, size mismatch, or unrecoverable WAN transfer failure."""


class WANChunkMeta(BaseModel):
    """Metadata describing a single chunk of a CAS blob."""

    index: int = Field(..., ge=0)
    sha256: str
    raw_size: int = Field(..., ge=0)
    compressed_size: int = Field(..., ge=0)


class WANBlobManifest(BaseModel):
    """Chunked manifest describing how a blob is split and compressed for WAN transfer."""

    blob_sha256: str
    total_raw_size: int = Field(..., ge=0)
    chunk_size: int = Field(..., ge=1)
    total_chunks: int = Field(..., ge=1)
    compression: CompressionCodec = "zstd"
    chunks: List[WANChunkMeta] = Field(default_factory=list)


class TransferProgressSnapshot(BaseModel):
    """Progress snapshot emitted during chunked WAN transfers."""

    blob_sha256: str
    bytes_transferred: int = Field(..., ge=0)
    total_bytes: int = Field(..., ge=0)
    throughput_mbps: float = Field(..., ge=0.0)
    resumed_chunks: int = Field(default=0, ge=0)
    completed_chunks: int = Field(default=0, ge=0)
    total_chunks: int = Field(default=1, ge=1)
    compression: CompressionCodec = "zstd"


ProgressCallback = Callable[[TransferProgressSnapshot], None]


def detect_best_compression() -> CompressionCodec:
    """Return the fastest/best supported stdlib compression codec ('zstd' or 'zlib')."""
    if _stdlib_zstd is not None and hasattr(_stdlib_zstd, "compress"):
        return "zstd"
    return "zlib"


def compress_payload(data: bytes, codec: Optional[CompressionCodec] = None) -> tuple[bytes, CompressionCodec]:
    """Compress raw chunk bytes using requested or auto-detected codec."""
    selected = codec or detect_best_compression()
    if selected == "zstd":
        if _stdlib_zstd is not None and hasattr(_stdlib_zstd, "compress"):
            return _stdlib_zstd.compress(data), "zstd"
        selected = "zlib"
    if selected == "zlib":
        return zlib.compress(data, level=3), "zlib"
    if selected == "none":
        return data, "none"
    raise WANTransferError(f"Unsupported compression codec: {selected}")


def decompress_payload(data: bytes, codec: CompressionCodec) -> bytes:
    """Decompress chunk payload strictly according to manifest compression codec."""
    try:
        if codec == "zstd":
            if _stdlib_zstd is None or not hasattr(_stdlib_zstd, "decompress"):
                raise WANTransferError("zstd codec requested but compression.zstd is unavailable in this runtime")
            return _stdlib_zstd.decompress(data)
        if codec == "zlib":
            return zlib.decompress(data)
        if codec == "none":
            return data
    except WANTransferError:
        raise
    except Exception as exc:
        raise WANTransferError(f"Failed to decompress {codec} chunk payload: {exc}") from exc
    raise WANTransferError(f"Unsupported compression codec: {codec}")


def should_chunk_blob(total_size: int, threshold_bytes: int = DEFAULT_WAN_CHUNK_THRESHOLD) -> bool:
    """Return True if a blob exceeds the WAN chunking threshold."""
    return total_size > max(0, int(threshold_bytes))


class WANTransferSession:
    """Manages resumable chunk staging, verification, and atomic commit into CAS."""

    def __init__(
        self,
        cas_dir: Path | str,
        *,
        cas_adapter: Optional[LocalCASAdapter] = None,
        progress_callback: Optional[ProgressCallback] = None,
    ) -> None:
        self.cas_adapter = cas_adapter or LocalCASAdapter(cas_dir=Path(cas_dir))
        self.cas_dir = self.cas_adapter.cas_dir
        self.staging_root = self.cas_dir / "staging"
        self.staging_root.mkdir(parents=True, exist_ok=True)
        self._progress_callback = progress_callback

    def _blob_stage_dir(self, blob_sha256: str) -> Path:
        norm = validate_sha256_hex(blob_sha256)
        return self.staging_root / norm

    def _chunk_part_path(self, stage_dir: Path, chunk_index: int) -> Path:
        return stage_dir / f"chunk_{chunk_index:06d}.part"

    def _chunk_meta_path(self, stage_dir: Path) -> Path:
        return stage_dir / "chunks_meta.json"

    def _load_staged_meta(self, stage_dir: Path) -> Dict[str, Any]:
        meta_path = self._chunk_meta_path(stage_dir)
        if not meta_path.exists():
            return {"chunks": {}}
        try:
            data = json.loads(meta_path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                data.setdefault("chunks", {})
                return data
        except Exception:
            pass
        return {"chunks": {}}

    def _save_staged_meta(self, stage_dir: Path, data: Dict[str, Any]) -> None:
        stage_dir.mkdir(parents=True, exist_ok=True)
        meta_path = self._chunk_meta_path(stage_dir)
        tmp = stage_dir / "chunks_meta.tmp"
        tmp.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")
        os.replace(tmp, meta_path)

    def missing_chunks(self, blob_sha256: str, total_chunks: int) -> List[int]:
        """Return sorted chunk indices [0..total_chunks-1] not yet staged on disk."""
        norm = validate_sha256_hex(blob_sha256)
        if self.cas_adapter.has_asset(norm):
            return []
        if total_chunks < 1:
            raise ValueError("total_chunks must be >= 1")
        stage_dir = self._blob_stage_dir(norm)
        if not stage_dir.exists():
            return list(range(total_chunks))
        missing: List[int] = []
        for idx in range(total_chunks):
            part = self._chunk_part_path(stage_dir, idx)
            if not part.exists():
                missing.append(idx)
        return missing

    def accept_chunk(
        self,
        *,
        blob_sha256: str,
        chunk_index: int,
        payload: bytes,
        expected_chunk_sha256: str,
        compression: CompressionCodec = "zstd",
        expected_raw_size: Optional[int] = None,
    ) -> WANChunkMeta:
        """Decompress, verify SHA-256 & raw size, and stage a single chunk atomically."""
        if chunk_index < 0:
            raise WANTransferError(f"Invalid chunk_index: {chunk_index}")
        norm_blob = validate_sha256_hex(blob_sha256)
        norm_chunk = validate_sha256_hex(expected_chunk_sha256)

        raw_bytes = decompress_payload(payload, compression)
        actual_sha = hashlib.sha256(raw_bytes).hexdigest()
        if actual_sha != norm_chunk:
            raise WANTransferError(
                f"Chunk {chunk_index} SHA-256 mismatch for blob {norm_blob}: "
                f"expected {norm_chunk}, got {actual_sha}"
            )
        if expected_raw_size is not None and len(raw_bytes) != expected_raw_size:
            raise WANTransferError(
                f"Chunk {chunk_index} raw size mismatch: expected {expected_raw_size}, got {len(raw_bytes)}"
            )

        stage_dir = self._blob_stage_dir(norm_blob)
        stage_dir.mkdir(parents=True, exist_ok=True)
        part_path = self._chunk_part_path(stage_dir, chunk_index)
        tmp_path = stage_dir / f"chunk_{chunk_index:06d}.tmp"
        tmp_path.write_bytes(raw_bytes)
        os.replace(tmp_path, part_path)

        meta_record = WANChunkMeta(
            index=chunk_index,
            sha256=actual_sha,
            raw_size=len(raw_bytes),
            compressed_size=len(payload),
        )
        state = self._load_staged_meta(stage_dir)
        state["chunks"][str(chunk_index)] = meta_record.model_dump()
        state["compression"] = compression
        self._save_staged_meta(stage_dir, state)
        return meta_record

    def finalize(
        self,
        *,
        blob_sha256: str,
        total_chunks: int,
        total_raw_size: Optional[int] = None,
    ) -> str:
        """Reassemble all staged chunks, verify full blob SHA-256, commit to CAS, and cleanup staging."""
        norm_blob = validate_sha256_hex(blob_sha256)
        if self.cas_adapter.has_asset(norm_blob):
            self.cleanup_staging(norm_blob)
            return norm_blob

        missing = self.missing_chunks(norm_blob, total_chunks)
        if missing:
            raise WANTransferError(
                f"Cannot finalize blob {norm_blob}; missing chunks: {missing[:10]}"
            )

        stage_dir = self._blob_stage_dir(norm_blob)
        state = self._load_staged_meta(stage_dir)
        chunks_meta = state.get("chunks") or {}

        cas_tmp_path = self.cas_adapter.create_staging_file(sha256_hex=norm_blob, prefix="wan")
        hasher = hashlib.sha256()
        assembled_bytes = 0
        try:
            with open(cas_tmp_path, "wb") as out_fh:
                for idx in range(total_chunks):
                    part_path = self._chunk_part_path(stage_dir, idx)
                    raw = part_path.read_bytes()
                    expected_meta = chunks_meta.get(str(idx))
                    if isinstance(expected_meta, dict) and expected_meta.get("sha256"):
                        if hashlib.sha256(raw).hexdigest() != expected_meta["sha256"]:
                            raise WANTransferError(f"Staged chunk {idx} failed integrity re-check")
                    out_fh.write(raw)
                    hasher.update(raw)
                    assembled_bytes += len(raw)

            if total_raw_size is not None and assembled_bytes != total_raw_size:
                raise WANTransferError(
                    f"Assembled blob size mismatch: expected {total_raw_size}, got {assembled_bytes}"
                )

            actual_blob_sha = hasher.hexdigest()
            if actual_blob_sha != norm_blob:
                raise WANTransferError(
                    f"Final blob SHA-256 mismatch: expected {norm_blob}, got {actual_blob_sha}"
                )

            ok = self.cas_adapter.commit_staged_file(cas_tmp_path, expected_sha256=norm_blob)
            if not ok:
                raise WANTransferError(f"LocalCASAdapter failed atomic commit for blob {norm_blob}")
            committed_sha = norm_blob
        except Exception:
            if cas_tmp_path.exists():
                try:
                    cas_tmp_path.unlink()
                except OSError:
                    pass
            raise

        self.cleanup_staging(norm_blob)
        return committed_sha

    def cleanup_staging(self, blob_sha256: str) -> None:
        stage_dir = self._blob_stage_dir(blob_sha256)
        if stage_dir.exists():
            shutil.rmtree(stage_dir, ignore_errors=True)

    @staticmethod
    def build_manifest(
        source: bytes | Path | str,
        *,
        chunk_size: int = DEFAULT_WAN_CHUNK_SIZE,
        compression: Optional[CompressionCodec] = None,
    ) -> WANBlobManifest:
        """Compute a chunk manifest (without mutating CAS) for bytes or a file path."""
        if chunk_size < 1:
            raise ValueError("chunk_size must be >= 1")
        codec = compression or detect_best_compression()

        if isinstance(source, (Path, str)):
            raw = Path(source).read_bytes()
        else:
            raw = source

        total_raw_size = len(raw)
        blob_sha = hashlib.sha256(raw).hexdigest()
        total_chunks = max(1, math.ceil(total_raw_size / chunk_size)) if total_raw_size > 0 else 1

        chunk_metas: List[WANChunkMeta] = []
        for idx in range(total_chunks):
            start = idx * chunk_size
            chunk_raw = raw[start : start + chunk_size]
            compressed, actual_codec = compress_payload(chunk_raw, codec=codec)
            codec = actual_codec
            chunk_metas.append(
                WANChunkMeta(
                    index=idx,
                    sha256=hashlib.sha256(chunk_raw).hexdigest(),
                    raw_size=len(chunk_raw),
                    compressed_size=len(compressed),
                )
            )

        return WANBlobManifest(
            blob_sha256=blob_sha,
            total_raw_size=total_raw_size,
            chunk_size=chunk_size,
            total_chunks=total_chunks,
            compression=codec,
            chunks=chunk_metas,
        )


ChunkUploaderFn = Callable[[int, bytes, WANChunkMeta, CompressionCodec], Any]
MissingQueryFn = Callable[[str, int], Sequence[int]]
FinalizeFn = Callable[[WANBlobManifest], Any]


class WANTransferClient:
    """Resumable chunk sender with exponential-backoff retries and progress reporting."""

    def __init__(
        self,
        *,
        chunk_size: int = DEFAULT_WAN_CHUNK_SIZE,
        compression: Optional[CompressionCodec] = None,
        max_retries_per_chunk: int = 3,
        base_retry_delay_seconds: float = 0.05,
        progress_callback: Optional[ProgressCallback] = None,
    ) -> None:
        self.chunk_size = chunk_size
        self.compression = compression or detect_best_compression()
        self.max_retries_per_chunk = max(1, int(max_retries_per_chunk))
        self.base_retry_delay_seconds = max(0.0, float(base_retry_delay_seconds))
        self.progress_callback = progress_callback

    def _emit_progress(
        self,
        *,
        manifest: WANBlobManifest,
        bytes_transferred: int,
        resumed_chunks: int,
        completed_chunks: int,
        started_at: float,
    ) -> None:
        if self.progress_callback is None:
            return
        elapsed = max(1e-6, time.monotonic() - started_at)
        throughput_mbps = (bytes_transferred * 8.0) / (elapsed * 1_000_000.0)
        snapshot = TransferProgressSnapshot(
            blob_sha256=manifest.blob_sha256,
            bytes_transferred=bytes_transferred,
            total_bytes=manifest.total_raw_size,
            throughput_mbps=round(throughput_mbps, 3),
            resumed_chunks=resumed_chunks,
            completed_chunks=completed_chunks,
            total_chunks=manifest.total_chunks,
            compression=manifest.compression,
        )
        self.progress_callback(snapshot)

    def upload_blob(
        self,
        source: bytes | Path | str,
        *,
        query_missing: MissingQueryFn,
        upload_chunk: ChunkUploaderFn,
        finalize_blob: FinalizeFn,
    ) -> WANBlobManifest:
        """Upload only missing chunks with exponential backoff and return final manifest."""
        raw = Path(source).read_bytes() if isinstance(source, (Path, str)) else source
        manifest = WANTransferSession.build_manifest(
            raw,
            chunk_size=self.chunk_size,
            compression=self.compression,
        )
        started_at = time.monotonic()

        missing = list(query_missing(manifest.blob_sha256, manifest.total_chunks))
        resumed_chunks = manifest.total_chunks - len(missing)
        completed_chunks = resumed_chunks
        already_bytes = sum(
            manifest.chunks[i].raw_size for i in range(manifest.total_chunks) if i not in missing
        )
        bytes_transferred = 0

        if resumed_chunks > 0:
            self._emit_progress(
                manifest=manifest,
                bytes_transferred=already_bytes,
                resumed_chunks=resumed_chunks,
                completed_chunks=completed_chunks,
                started_at=started_at,
            )

        for idx in missing:
            meta = manifest.chunks[idx]
            start = idx * manifest.chunk_size
            chunk_raw = raw[start : start + manifest.chunk_size]
            compressed, codec = compress_payload(chunk_raw, codec=manifest.compression)

            last_exc: Optional[Exception] = None
            for attempt in range(self.max_retries_per_chunk):
                try:
                    upload_chunk(idx, compressed, meta, codec)
                    last_exc = None
                    break
                except Exception as exc:
                    last_exc = exc
                    if attempt + 1 < self.max_retries_per_chunk:
                        delay = self.base_retry_delay_seconds * (2 ** attempt)
                        if delay > 0:
                            time.sleep(delay)

            if last_exc is not None:
                raise WANTransferError(
                    f"Failed uploading chunk {idx}/{manifest.total_chunks} for blob "
                    f"{manifest.blob_sha256} after {self.max_retries_per_chunk} attempts: {last_exc}"
                ) from last_exc

            bytes_transferred += meta.raw_size
            completed_chunks += 1
            self._emit_progress(
                manifest=manifest,
                bytes_transferred=already_bytes + bytes_transferred,
                resumed_chunks=resumed_chunks,
                completed_chunks=completed_chunks,
                started_at=started_at,
            )

        finalize_blob(manifest)
        return manifest

    def upload_to_session(
        self,
        source: bytes | Path | str,
        session: WANTransferSession,
    ) -> tuple[WANBlobManifest, str]:
        """Convenience helper transferring directly into a target `WANTransferSession`."""

        def _upload(idx: int, compressed: bytes, meta: WANChunkMeta, codec: CompressionCodec) -> None:
            session.accept_chunk(
                blob_sha256=manifest_holder["sha"],
                chunk_index=idx,
                payload=compressed,
                expected_chunk_sha256=meta.sha256,
                compression=codec,
                expected_raw_size=meta.raw_size,
            )

        raw = Path(source).read_bytes() if isinstance(source, (Path, str)) else source
        manifest_preview = WANTransferSession.build_manifest(
            raw, chunk_size=self.chunk_size, compression=self.compression
        )
        manifest_holder = {"sha": manifest_preview.blob_sha256}

        committed_holder: Dict[str, str] = {}

        def _finalize(manifest: WANBlobManifest) -> None:
            committed_holder["sha"] = session.finalize(
                blob_sha256=manifest.blob_sha256,
                total_chunks=manifest.total_chunks,
                total_raw_size=manifest.total_raw_size,
            )

        manifest = self.upload_blob(
            raw,
            query_missing=session.missing_chunks,
            upload_chunk=_upload,
            finalize_blob=_finalize,
        )
        return manifest, committed_holder.get("sha", manifest.blob_sha256)
