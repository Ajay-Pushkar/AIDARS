"""Unified Local UI API FastAPI router, session auth middleware, and coordinator wiring."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import hashlib
import hmac
import ipaddress
import logging
import mimetypes
import os
from pathlib import Path
import re
from typing import Any, Awaitable, Callable, Dict, List, Literal, Optional

import httpx
from fastapi import APIRouter, Body, Depends, FastAPI, Header, Query, Request, WebSocket, WebSocketDisconnect, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.utils import get_openapi
from pydantic import BaseModel, Field

from aidars.adapters.blender.adapter import BlenderAdapter
from aidars.adapters.blender.fluid_cache import _extract_frame_sort_key, _try_parse_frame_manifest
from aidars.adapters.custom.adapter import CustomScriptAdapter
from aidars.adapters.ffmpeg.adapter import FFmpegAdapter
from aidars.adapters.llm.adapter import LLMAdapter
from aidars.adapters.ml_training.adapter import MLTrainingAdapter
from aidars.adapters.pytorch_ddp.adapter import PyTorchDDPAdapter
from aidars.core.assets.manager import AssetManager
from aidars.distributed.auth import BOOTSTRAP_SECRET_ENV_VAR, _hash_token
from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.distributed.coordinator import CoordinatorService
from aidars.distributed.job_registry import JobState
from aidars.distributed.models import (
    WorkerCapabilities,
    WorkerInfo,
    WorkerResourceProfile,
    WorkerStatus,
    WorkloadSpec,
    validate_sha256_hex,
)
from aidars.distributed.worker import DistributedWorker
from aidars.storage.wan_transfer import (
    CompressionCodec,
    TransferProgressSnapshot,
    WANTransferError,
    WANTransferSession,
)
from aidars.ui_api.catalog import WorkloadCatalog, WorkloadSchema
from aidars.ui_api.detector import (
    DetectedToolInfo,
    HostHardwareSummary,
    ToolDetector,
    ToolName,
)
from aidars.ui_api.diagnostics import (
    DiagnosticExportResponse,
    attach_ui_log_buffer,
    export_diagnostic_bundle,
)
from aidars.ui_api.errors import (
    ActionableAPIError,
    ActionableError,
    blender_not_found_error,
    ffmpeg_not_found_error,
    host_unreachable_error,
    insufficient_ram_error,
    invalid_input_file_error,
    job_not_found_error,
    no_workers_online_error,
    pairing_code_invalid_error,
    register_ui_error_handlers,
    unauthorized_session_error,
)
from aidars.ui_api.events import UIEvent, UIEventBus
from aidars.ui_api.guardrails import (
    GuardrailsManager,
    GuardrailsStateResponse,
    WorkerGuardrails,
)
from aidars.ui_api.pairing import PairingManager, PairingRedeemResult, PairingSession, TransportMode

logger = logging.getLogger(__name__)

APP_VERSION = "0.5.0"
UI_SESSION_TOKEN_ENV = "AIDAR_UI_SESSION_TOKEN"

UI_OPENAPI_RESPONSES: Dict[int | str, Dict[str, Any]] = {
    400: {"model": ActionableError, "description": "Invalid input or pairing request"},
    401: {"model": ActionableError, "description": "Unauthorized desktop session"},
    404: {"model": ActionableError, "description": "Job or workload not found"},
    422: {"model": ActionableError, "description": "Missing tool executable, low RAM, or validation error"},
    500: {"model": ActionableError, "description": "Sanitized internal engine error"},
    503: {"model": ActionableError, "description": "No online workers or worker disconnected"},
}


# ============================================================================
# Request / Response Models
# ============================================================================


class WorkerNodeSummary(BaseModel):
    worker_id: str
    hostname: Optional[str] = None
    ip_address: str
    endpoint_url: str
    status: str
    cpu_cores_logical: Optional[int] = None
    ram_total_bytes: Optional[int] = None
    ram_available_bytes: Optional[int] = None
    gpu_available: bool = False
    gpu_device_name: Optional[str] = None
    capabilities: List[str] = Field(default_factory=list)


class JobSummary(BaseModel):
    job_id: str
    state: str
    total_chunks: int
    completed_chunks: int
    failed_chunks: int
    running_chunks: int
    created_at: float


class BootstrapResponse(BaseModel):
    app_version: str
    ui_mode: Literal["desktop", "dev"]
    coordinator_id: str
    host_hardware: HostHardwareSummary
    tools: Dict[str, DetectedToolInfo]
    workers: List[WorkerNodeSummary]
    active_jobs: List[JobSummary]
    latest_event_seq: int
    guardrails: WorkerGuardrails = Field(default_factory=WorkerGuardrails)
    worker_accepting_jobs: bool = True
    worker_status_reason: str = "ready"
    relay_url: Optional[str] = None


class RelaySettingUpdateRequest(BaseModel):
    relay_url: Optional[str] = None


class RelaySettingResponse(BaseModel):
    relay_url: Optional[str] = None


class DiagnosticExportRequest(BaseModel):
    output_dir: Optional[str] = None


class WANMissingChunksResponse(BaseModel):
    blob_sha256: str
    total_chunks: int
    missing_chunks: List[int] = Field(default_factory=list)
    already_cached: bool = False


class WANChunkUploadResponse(BaseModel):
    blob_sha256: str
    chunk_index: int
    chunk_sha256: str
    raw_size: int
    compressed_size: int


class WANFinalizeRequest(BaseModel):
    total_chunks: int = Field(..., ge=1)
    total_raw_size: Optional[int] = Field(default=None, ge=0)
    compression: CompressionCodec = "zstd"


class WANFinalizeResponse(BaseModel):
    blob_sha256: str
    committed: bool = True


class UIJobSubmitRequest(BaseModel):
    workload_type: str = Field(..., description="WorkloadSchema id from /api/v1/ui/workloads/catalog")
    inputs: Dict[str, Any] = Field(default_factory=dict)


class UIJobSubmitResponse(BaseModel):
    job_id: str
    status: str
    workload_id: str
    workload_type: str
    chunk_count: int = 1


class UIJobCancelResponse(BaseModel):
    job_id: str
    status: str
    cancelled: bool


class UIArtifactItem(BaseModel):
    artifact_id: str
    filename: str
    size_bytes: int
    mime_type: str
    local_path: Optional[str] = None
    preview_url: Optional[str] = None
    sha256: str


class UIJobArtifactsResponse(BaseModel):
    job_id: str
    artifacts: List[UIArtifactItem] = Field(default_factory=list)
    total: int = 0


class UIPairRequest(BaseModel):
    action: Literal["create_code", "join_code"]
    ttl_seconds: int = Field(default=300, ge=10, le=3600)
    transport_mode: TransportMode = "lan"
    mesh_endpoint: Optional[str] = None
    code: Optional[str] = None
    host_url: Optional[str] = None
    worker_info: Dict[str, Any] = Field(default_factory=dict)


class UIPairResponse(BaseModel):
    action: Literal["create_code", "join_code"]
    session: Optional[PairingSession] = None
    redeemed: Optional[PairingRedeemResult] = None


class UIPairRedeemRequest(BaseModel):
    code: str
    worker_info: Dict[str, Any] = Field(default_factory=dict)


class ToolSettingUpdateRequest(BaseModel):
    tool: ToolName
    executable_path: str


class UIShutdownResponse(BaseModel):
    shutting_down: bool = True
    message: str = "AIDAR UI sidecar shutdown initiated."


# ============================================================================
# Shared Service Container
# ============================================================================


class UIServiceState:
    """Holds all dependencies shared by the UI API router and desktop sidecar."""

    def __init__(
        self,
        *,
        coordinator: Optional[CoordinatorService] = None,
        cas_adapter: Optional[LocalCASAdapter] = None,
        detector: Optional[ToolDetector] = None,
        catalog: Optional[WorkloadCatalog] = None,
        event_bus: Optional[UIEventBus] = None,
        pairing: Optional[PairingManager] = None,
        ui_mode: Literal["desktop", "dev"] = "desktop",
        session_token: Optional[str] = None,
        coordinator_port: int = 8000,
        local_worker: Optional[DistributedWorker] = None,
        shutdown_callback: Optional[Callable[[], Awaitable[None] | None]] = None,
    ) -> None:
        if cas_adapter is None:
            cas_dir = os.environ.get("AIDAR_UI_CAS_DIR", "./data/ui_cas")
            cas_adapter = LocalCASAdapter(cas_dir=cas_dir)
        self.cas = cas_adapter
        self.asset_manager = AssetManager(self.cas)
        self.coordinator = coordinator or CoordinatorService()
        self.detector = detector or ToolDetector()
        self.catalog = catalog or WorkloadCatalog()
        self.event_bus = event_bus or UIEventBus(buffer_size=100)
        self.log_buffer = attach_ui_log_buffer()
        self.guardrails = GuardrailsManager(
            config_store=self.detector.config_store,
            event_bus=self.event_bus,
        )
        self.wan_transfers = WANTransferSession(
            cas_dir=self.cas.cas_dir,
            cas_adapter=self.cas,
        )
        bootstrap_secret = os.environ.get(BOOTSTRAP_SECRET_ENV_VAR, "").strip() or None
        self.pairing = pairing or PairingManager(
            event_bus=self.event_bus,
            worker_bootstrap_secret=bootstrap_secret,
            default_coordinator_port=coordinator_port,
        )
        if self.coordinator.credential_store._bootstrap_secret_hash is None:
            self.coordinator.credential_store._bootstrap_secret_hash = _hash_token(
                self.pairing._worker_bootstrap_secret
            )
            self.coordinator.orchestrator.worker_bootstrap_secret = self.pairing._worker_bootstrap_secret
        self.ui_mode: Literal["desktop", "dev"] = ui_mode
        self._explicit_session_token = session_token
        self.coordinator_port = int(coordinator_port)
        self.local_worker = local_worker
        self._shutdown_callback = shutdown_callback
        self.shutdown_requested = False
        self._monitor_tasks: Dict[str, asyncio.Task[Any]] = {}

    def expected_session_token(self) -> Optional[str]:
        if self._explicit_session_token is not None:
            tok = self._explicit_session_token.strip()
            return tok or None
        raw = os.environ.get(UI_SESSION_TOKEN_ENV, "").strip()
        return raw or None

    def verify_token(self, presented: Optional[str]) -> bool:
        expected = self.expected_session_token()
        if expected is None:
            if self.ui_mode == "desktop":
                return False
            return True
        if not presented:
            return False
        return hmac.compare_digest(presented.strip(), expected)

    def set_shutdown_callback(self, cb: Callable[[], Awaitable[None] | None]) -> None:
        self._shutdown_callback = cb

    async def trigger_shutdown(self) -> None:
        self.shutdown_requested = True
        for t in list(self._monitor_tasks.values()):
            t.cancel()
        self._monitor_tasks.clear()
        self.event_bus.close_all()
        if self._shutdown_callback is not None:
            res = self._shutdown_callback()
            if asyncio.iscoroutine(res):
                await res

    def start_job_monitor(self, job_id: str) -> None:
        if job_id in self._monitor_tasks:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        task = loop.create_task(self._watch_job_progress(job_id))
        self._monitor_tasks[job_id] = task

    async def _watch_job_progress(self, job_id: str) -> None:
        last_completed = -1
        seen_rescued: set[str] = set()
        try:
            while not self.shutdown_requested:
                agg = self.coordinator.job_registry.get_aggregate(job_id)
                if agg is None:
                    break

                # Detect speculative/retry rescues from AttemptRegistry
                job_rec = self.coordinator.job_registry.get_job(job_id)
                if job_rec is not None:
                    for wid in job_rec.workload_ids:
                        if wid in seen_rescued:
                            continue
                        attempts = self.coordinator.attempt_registry.list_attempts_for_workload(wid)
                        if len(attempts) > 1:
                            seen_rescued.add(wid)
                            self.event_bus.publish(
                                "chunk.rescued",
                                {
                                    "workload_id": wid,
                                    "attempt_count": len(attempts),
                                    "worker_id": attempts[-1].worker_id,
                                },
                                job_id=job_id,
                            )

                if agg.completed != last_completed:
                    last_completed = agg.completed
                    pct = round((100.0 * agg.completed / max(1, agg.total)), 1)
                    self.event_bus.publish(
                        "job.progress",
                        {
                            "percent": pct,
                            "stage": agg.state.value.lower(),
                            "completed_chunks": agg.completed,
                            "total_chunks": agg.total,
                        },
                        job_id=job_id,
                    )

                if agg.is_terminal:
                    if agg.state == JobState.COMPLETED:
                        self.event_bus.publish(
                            "job.completed",
                            {
                                "completed_chunks": agg.completed,
                                "total_chunks": agg.total,
                                "output_count": len(agg.output_asset_hashes),
                            },
                            job_id=job_id,
                        )
                    else:
                        self.event_bus.publish(
                            "job.failed",
                            {
                                "state": agg.state.value.lower(),
                                "failed_chunks": agg.failed,
                                "total_chunks": agg.total,
                            },
                            job_id=job_id,
                        )
                    break

                await asyncio.sleep(0.25)
        except asyncio.CancelledError:
            pass
        finally:
            self._monitor_tasks.pop(job_id, None)


# ============================================================================
# Job Validation & Adapter Dispatch Helpers
# ============================================================================


def _validate_job_inputs(
    schema: WorkloadSchema,
    inputs: Dict[str, Any],
    detected_tools: Dict[str, DetectedToolInfo],
) -> None:
    """Validate required fields, required executables, and input files before adapter evaluation."""
    for tool_name in schema.requires_tools:
        info = detected_tools.get(tool_name)
        if info is None or not info.available or not info.executable_path:
            if tool_name == "blender":
                raise blender_not_found_error()
            if tool_name == "ffmpeg":
                raise ffmpeg_not_found_error()

    for field in schema.fields:
        val = inputs.get(field.key, field.default)
        is_missing = val is None or (isinstance(val, str) and not val.strip())
        if field.required and is_missing:
            raise invalid_input_file_error(
                f"Required input '{field.label}' ({field.key}) is missing.",
                field=field.key,
            )
        if is_missing:
            continue

        if field.type == "file":
            p = Path(str(val))
            if not p.exists() or not p.is_file():
                raise invalid_input_file_error(
                    f"File not found for '{field.label}': {val}",
                    field=field.key,
                )
            if field.accept and p.suffix.lower() not in [ext.lower() for ext in field.accept]:
                allowed = ", ".join(field.accept)
                raise invalid_input_file_error(
                    f"Invalid file extension '{p.suffix}' for '{field.label}'. Expected: {allowed}",
                    field=field.key,
                )
        elif field.type == "directory":
            p = Path(str(val))
            if not p.exists():
                raise invalid_input_file_error(
                    f"Dataset path does not exist for '{field.label}': {val}",
                    field=field.key,
                )


def _build_workloads_for_submission(
    schema: WorkloadSchema,
    inputs: Dict[str, Any],
    detected_tools: Dict[str, DetectedToolInfo],
    active_workers: List[Any],
    asset_manager: AssetManager,
) -> List[WorkloadSpec]:
    """Translate validated UI job inputs into concrete AIDAR WorkloadSpecs."""
    worker_profiles = [w.resource_profile for w in active_workers if w.resource_profile is not None] or active_workers
    blender_bin = detected_tools["blender"].executable_path if "blender" in detected_tools else None
    ffmpeg_bin = detected_tools["ffmpeg"].executable_path if "ffmpeg" in detected_tools else None

    if schema.id == "blender_single_frame":
        adapter = BlenderAdapter(asset_manager=asset_manager)
        mode_map = {
            "buckets": "spatial_border_tiles",
            "passes": "render_layer_collections",
            "samples": "monte_carlo_samples",
        }
        raw_mode = str(inputs.get("mode", "buckets")).lower()
        req: Dict[str, Any] = {
            "input_path": str(inputs["input_path"]),
            "frame_start": 1,
            "frame_end": 1,
            "samples": int(inputs.get("samples", 128)),
            "resolution_percentage": int(inputs.get("resolution_scale", 100)),
            "single_frame_mode": mode_map.get(raw_mode, "spatial_border_tiles"),
            "enable_aov_passes": bool(inputs.get("export_aov_exr", False)),
            "requires_gpu": bool(inputs.get("requires_gpu", False)),
            "active_workers": worker_profiles,
        }
        if blender_bin:
            req["blender_executable"] = blender_bin
        return adapter.evaluate_request(req)

    if schema.id == "blender_fluid_navier_stokes":
        adapter = BlenderAdapter(asset_manager=asset_manager)
        req = {
            "input_path": str(inputs["input_path"]),
            "frame_start": int(inputs.get("frame_start", 1)),
            "frame_end": int(inputs.get("frame_end", 48)),
            "requires_gpu": bool(inputs.get("requires_gpu", False)),
            "physics_modifiers": [
                {
                    "object_name": "FluidDomain",
                    "modifier_name": "Fluid",
                    "modifier_type": "FLUID",
                    "fluid_type": "DOMAIN",
                    "is_baked": False,
                    "resolution": int(inputs.get("grid_resolution", 64)),
                }
            ],
            "compile_mp4": bool(inputs.get("compile_mp4", True)),
            "active_workers": worker_profiles,
        }
        if blender_bin:
            req["blender_executable"] = blender_bin
        return adapter.evaluate_request(req)

    if schema.id == "blender_animation":
        adapter = BlenderAdapter(asset_manager=asset_manager)
        req = {
            "input_path": str(inputs["input_path"]),
            "frame_start": int(inputs.get("frame_start", 1)),
            "frame_end": int(inputs.get("frame_end", 24)),
            "samples": int(inputs.get("samples", 64)),
            "output_format": str(inputs.get("output_format", "PNG")),
            "requires_gpu": bool(inputs.get("requires_gpu", False)),
            "active_workers": worker_profiles,
        }
        if blender_bin:
            req["blender_executable"] = blender_bin
        return adapter.evaluate_request(req)

    if schema.id == "ml_distributed_training":
        adapter = MLTrainingAdapter(asset_manager=asset_manager)
        req = {
            "dataset_path": str(inputs["dataset_path"]),
            "script_path": str(inputs["script_path"]) if inputs.get("script_path") else "train.py",
            "platform": str(inputs.get("platform", "pytorch")),
            "epochs": int(inputs.get("epochs", 5)),
            "batch_size": int(inputs.get("batch_size", 16)),
            "strategy": str(inputs.get("strategy", "DATA_PARALLEL")),
            "requires_gpu": bool(inputs.get("requires_gpu", False)),
            "active_workers": active_workers,
        }
        return adapter.evaluate_request(req, active_workers=active_workers)

    if schema.id == "pytorch_ddp_training":
        adapter = PyTorchDDPAdapter(asset_manager=asset_manager)
        req = {
            "script_path": str(inputs["script_path"]),
            "dataset_path": str(inputs["dataset_path"]) if inputs.get("dataset_path") else None,
            "epochs": int(inputs.get("epochs", 3)),
            "batch_size": int(inputs.get("batch_size", 32)),
            "requires_gpu": bool(inputs.get("requires_gpu", False)),
            "active_workers": active_workers,
        }
        return adapter.evaluate_request(req, active_workers=active_workers)

    if schema.id == "video_distributed_render":
        adapter = FFmpegAdapter(asset_manager=asset_manager)
        req = {
            "input_video_path": str(inputs["input_video_path"]),
            "codec": str(inputs.get("codec", "libx264")),
            "preset": str(inputs.get("preset", "medium")),
            "segment_duration": float(inputs.get("segment_duration", 10)),
            "output_path": str(inputs.get("output_path", "output.mp4")),
            "workers": worker_profiles,
        }
        if ffmpeg_bin:
            req["ffmpeg_executable"] = ffmpeg_bin
        return adapter.evaluate_request(req, active_workers=worker_profiles)

    if schema.id == "llm_inference":
        adapter = LLMAdapter(asset_manager=asset_manager)
        req = {
            "model": str(inputs.get("model", "llama3.2")),
            "prompt": str(inputs["prompt"]),
            "max_tokens": int(inputs.get("max_tokens", 512)),
            "temperature": float(inputs.get("temperature", 0.3)),
            "requires_gpu": bool(inputs.get("requires_gpu", False)),
        }
        return adapter.evaluate_request(req)

    if schema.id == "custom_script":
        adapter = CustomScriptAdapter(asset_manager=asset_manager)
        raw_args = str(inputs.get("args", "") or "").strip()
        req = {
            "script_path": str(inputs["script_path"]),
            "args": raw_args.split() if raw_args else [],
            "expected_output_count": int(inputs.get("expected_output_count", 0)),
        }
        return adapter.evaluate_request(req)

    raise invalid_input_file_error(f"Unsupported workload type: {schema.id}", field="workload_type")


def _extract_bearer(authorization: Optional[str]) -> Optional[str]:
    if not authorization:
        return None
    parts = authorization.split(" ", 1)
    if len(parts) == 2 and parts[0].lower() == "bearer":
        return parts[1].strip() or None
    return None


def _build_worker_summaries(coordinator: CoordinatorService) -> List[WorkerNodeSummary]:
    items: List[WorkerNodeSummary] = []
    for w in coordinator.registry.list_workers(active_only=False):
        prof = w.resource_profile
        caps_list: List[str] = []
        for k, v in (w.tags or {}).items():
            if k.startswith("cap:") and str(v).lower() == "true":
                caps_list.append(k[4:])
        if not caps_list and w.capabilities is not None:
            if getattr(w.capabilities, "can_serve_cas", False):
                caps_list.append("cas_serve")
            if getattr(w.capabilities, "can_receive_cas", False):
                caps_list.append("cas_receive")
        items.append(
            WorkerNodeSummary(
                worker_id=w.worker_id,
                hostname=w.hostname,
                ip_address=w.ip_address,
                endpoint_url=w.endpoint_url,
                status=w.status.value,
                cpu_cores_logical=(prof.cpu_cores_logical if prof else None),
                ram_total_bytes=(prof.ram_total_bytes if prof else None),
                ram_available_bytes=(prof.ram_available_bytes if prof else None),
                gpu_available=(bool(prof.gpu_available) if prof else False),
                gpu_device_name=(prof.gpu_device_name if prof else None),
                capabilities=sorted(set(caps_list)),
            )
        )
    return items


def _build_job_summaries(coordinator: CoordinatorService) -> List[JobSummary]:
    items: List[JobSummary] = []
    for job in coordinator.job_registry.list_jobs():
        agg = coordinator.job_registry.get_aggregate(job.job_id)
        if agg is None:
            continue
        items.append(
            JobSummary(
                job_id=job.job_id,
                state=agg.state.value,
                total_chunks=agg.total,
                completed_chunks=agg.completed,
                failed_chunks=agg.failed,
                running_chunks=agg.running,
                created_at=job.created_at,
            )
        )
    items.sort(key=lambda j: j.created_at, reverse=True)
    return items


# ============================================================================
# Router & Application Factories
# ============================================================================


def _build_local_worker_join_info(state: UIServiceState, base_info: Dict[str, Any]) -> Dict[str, Any]:
    """Enrich outbound join_code metadata with this worker's live hardware telemetry."""
    enriched = dict(base_info or {})
    try:
        hw = state.detector.detect_host_hardware()
        enriched.setdefault("hostname", hw.hostname)
        enriched.setdefault("worker_id", hw.hostname or f"node-{state.coordinator.coordinator_id}")
        enriched.setdefault("cpu_cores_logical", hw.cpu_cores_logical)
        enriched.setdefault("cpu_cores_physical", hw.cpu_cores_physical)
        enriched.setdefault("cpu_freq_mhz", hw.cpu_freq_mhz)
        enriched.setdefault("cpu_utilization_percent", hw.cpu_utilization_percent)
        enriched.setdefault("ram_total_bytes", hw.ram_total_bytes)
        enriched.setdefault("ram_available_bytes", hw.ram_available_bytes)
        enriched.setdefault("gpu_available", hw.gpu_available)
        enriched.setdefault("gpu_device_name", hw.gpu_device_name)
    except Exception:
        enriched.setdefault("worker_id", f"node-{state.coordinator.coordinator_id}")
    if state.local_worker is not None:
        enriched.setdefault("port", getattr(state.local_worker, "port", 8000) or 8000)
    return enriched


def _register_redeemed_worker(
    state: UIServiceState,
    redeemed: PairingRedeemResult,
    *,
    client_ip: str = "127.0.0.1",
) -> WorkerInfo:
    """Register a newly paired remote peer in Host coordinator registry and emit node.telemetry."""
    info = dict(redeemed.worker_info or {})
    raw_id = str(info.get("worker_id") or info.get("hostname") or f"peer-{redeemed.handshake_nonce[:8]}")
    worker_id = re.sub(r"[^A-Za-z0-9_.-]+", "-", raw_id).strip("-")[:120] or f"peer-{redeemed.handshake_nonce[:8]}"
    hostname = str(info.get("hostname") or worker_id)
    raw_ip = str(info.get("ip_address") or client_ip or "127.0.0.1").strip() or "127.0.0.1"
    try:
        ipaddress.ip_address(raw_ip)
        ip_address = raw_ip
    except ValueError:
        ip_address = "127.0.0.1"
    try:
        port = max(1, min(65535, int(info.get("port") or 8000)))
    except (TypeError, ValueError):
        port = 8000
    endpoint_url = str(info.get("endpoint_url") or f"http://{ip_address}:{port}")

    ram_total = int(info.get("ram_total_bytes") or 0)
    ram_avail = int(info.get("ram_available_bytes") or ram_total)
    cpus_logical = max(1, int(info.get("cpu_cores_logical") or 4))
    cpus_physical = max(1, int(info.get("cpu_cores_physical") or max(1, cpus_logical // 2)))
    cpu_freq = max(100.0, float(info.get("cpu_freq_mhz") or 3000.0))
    cpu_util = max(0.0, min(100.0, float(info.get("cpu_utilization_percent") or 0.0)))
    gpu_avail = bool(info.get("gpu_available", False))
    gpu_name = str(info["gpu_device_name"]) if info.get("gpu_device_name") else None

    profile = WorkerResourceProfile(
        worker_id=worker_id,
        endpoint_url=endpoint_url,
        ip_address=ip_address,
        cpu_cores_total=cpus_logical,
        cpu_cores_logical=cpus_logical,
        cpu_cores_physical=cpus_physical,
        cpu_freq_mhz=cpu_freq,
        cpu_utilization_percent=cpu_util,
        ram_total_bytes=ram_total,
        ram_available_bytes=ram_avail,
        has_gpu=gpu_avail,
        gpu_device_name=gpu_name,
        can_execute_workloads=True,
    )
    node_info = WorkerInfo(
        worker_id=worker_id,
        endpoint_url=endpoint_url,
        ip_address=ip_address,
        port=port,
        hostname=hostname,
        status=WorkerStatus.ACTIVE,
        capabilities=WorkerCapabilities(),
        resource_profile=profile,
        tags={"transport_mode": redeemed.transport_mode},
        can_execute_workloads=True,
    )
    registered = state.coordinator.registry.register_worker(node_info)
    state.event_bus.publish(
        "node.telemetry",
        {
            "worker_id": registered.worker_id,
            "hostname": registered.hostname,
            "ip_address": registered.ip_address,
            "status": registered.status.value,
            "cpu_cores_logical": cpus_logical,
            "ram_available_bytes": ram_avail,
        },
    )
    return registered


def create_peer_pairing_router(state: UIServiceState) -> APIRouter:
    """Create the unauthenticated peer pairing redemption router (secured by 6-digit code + TTL + rate limit)."""
    peer_router = APIRouter(
        prefix="/api/v1/ui",
        tags=["Peer Pairing"],
        responses=UI_OPENAPI_RESPONSES,
    )

    @peer_router.post(
        "/nodes/pair/redeem",
        response_model=UIPairResponse,
        summary="Redeem a 6-digit pairing code from a remote peer (exempt from host UI session token)",
    )
    async def ui_pair_redeem(req: UIPairRedeemRequest, request: Request) -> UIPairResponse:
        client_ip = (request.client.host if request.client else None) or "127.0.0.1"
        redeemed = state.pairing.redeem_pairing_code(
            req.code,
            worker_info=req.worker_info,
            client_key=client_ip,
        )
        _register_redeemed_worker(state, redeemed, client_ip=client_ip)
        return UIPairResponse(action="join_code", redeemed=redeemed)

    return peer_router


def create_ui_router(state: UIServiceState) -> APIRouter:
    """Create the 9-route /api/v1/ui FastAPI router bound to `UIServiceState`."""

    async def require_ui_session(authorization: Optional[str] = Header(default=None, alias="Authorization")) -> None:
        if not state.verify_token(_extract_bearer(authorization)):
            raise unauthorized_session_error()

    router = APIRouter(
        prefix="/api/v1/ui",
        tags=["Local UI API"],
        dependencies=[Depends(require_ui_session)],
        responses=UI_OPENAPI_RESPONSES,
    )

    @router.get("/bootstrap", response_model=BootstrapResponse, summary="Fetch UI bootstrap hardware, tools, cluster, and job state")
    async def ui_bootstrap() -> BootstrapResponse:
        guard_status = state.guardrails.get_status()
        return BootstrapResponse(
            app_version=APP_VERSION,
            ui_mode=state.ui_mode,
            coordinator_id=state.coordinator.coordinator_id,
            host_hardware=state.detector.detect_host_hardware(),
            tools=state.detector.detect_all_tools(include_version=True),
            workers=_build_worker_summaries(state.coordinator),
            active_jobs=_build_job_summaries(state.coordinator),
            latest_event_seq=state.event_bus.latest_seq,
            guardrails=guard_status.guardrails,
            worker_accepting_jobs=guard_status.worker_accepting_jobs,
            worker_status_reason=guard_status.worker_status_reason,
            relay_url=state.detector.config_store.get_relay_url(),
        )

    @router.get("/workloads/catalog", response_model=List[WorkloadSchema], summary="List dynamic workload form schemas")
    async def ui_workloads_catalog() -> List[WorkloadSchema]:
        return state.catalog.list_schemas()

    @router.post("/jobs", response_model=UIJobSubmitResponse, status_code=status.HTTP_202_ACCEPTED, summary="Validate inputs and dispatch a distributed AIDAR job")
    async def ui_submit_job(req: UIJobSubmitRequest) -> UIJobSubmitResponse:
        schema = state.catalog.get(req.workload_type)
        if schema is None:
            raise invalid_input_file_error(
                f"Unknown workload_type '{req.workload_type}'.",
                field="workload_type",
            )

        tools = state.detector.detect_all_tools(include_version=False)
        _validate_job_inputs(schema, req.inputs, tools)

        active_workers = [
            w for w in state.coordinator.registry.list_workers(active_only=True)
            if w.can_execute_workloads
        ]
        if not active_workers:
            raise no_workers_online_error()

        specs = _build_workloads_for_submission(
            schema=schema,
            inputs=req.inputs,
            detected_tools=tools,
            active_workers=active_workers,
            asset_manager=state.asset_manager,
        )
        if not specs:
            raise invalid_input_file_error("Adapter produced no runnable workloads for the given inputs.")

        max_worker_ram = max(
            ((w.resource_profile.ram_available_bytes if w.resource_profile else w.capacity_bytes) for w in active_workers),
            default=0,
        )
        min_needed = min(s.min_ram_bytes for s in specs)
        if max_worker_ram > 0 and min_needed > max_worker_ram:
            raise insufficient_ram_error(
                required_mb=min_needed / (1024**2),
                available_mb=max_worker_ram / (1024**2),
            )

        # Ensure input assets staged via local AssetManager exist in local worker CAS when a local worker shares/uses CAS
        if state.local_worker is not None and state.local_worker.cas is not state.cas:
            for spec in specs:
                for h in spec.input_asset_hashes:
                    if state.cas.has_asset(h) and not state.local_worker.cas.has_asset(h):
                        state.local_worker.cas.store_file(state.cas.get_asset_path(h), expected_sha256=h)

        job_id = await state.coordinator.orchestrator.submit_job(specs)
        state.event_bus.publish(
            "job.queued",
            {
                "workload_type": req.workload_type,
                "workload_id": specs[0].workload_id,
                "total_chunks": len(specs),
            },
            job_id=job_id,
        )
        state.start_job_monitor(job_id)
        return UIJobSubmitResponse(
            job_id=job_id,
            status="queued",
            workload_id=specs[0].workload_id,
            workload_type=req.workload_type,
            chunk_count=len(specs),
        )

    @router.post("/jobs/{job_id}/cancel", response_model=UIJobCancelResponse, summary="Cancel an active or queued AIDAR job")
    async def ui_cancel_job(job_id: str) -> UIJobCancelResponse:
        if state.coordinator.job_registry.get_job(job_id) is None:
            raise job_not_found_error(job_id)
        cancelled = await state.coordinator.orchestrator.cancel_job(job_id)
        if not cancelled:
            raise job_not_found_error(job_id)
        state.event_bus.publish(
            "job.failed",
            {"reason": "cancelled", "cancelled": True},
            job_id=job_id,
        )
        return UIJobCancelResponse(job_id=job_id, status="cancelled", cancelled=True)

    @router.get("/jobs/{job_id}/artifacts", response_model=UIJobArtifactsResponse, summary="List job output artifacts with chronological animation ordering")
    async def ui_job_artifacts(job_id: str) -> UIJobArtifactsResponse:
        job = state.coordinator.job_registry.get_job(job_id)
        if job is None:
            raise job_not_found_error(job_id)

        all_artifacts = [
            a for a in state.coordinator.artifact_registry.list_artifacts()
            if a.producer_job_id == job_id
        ]

        # Collect hash->filename mappings from any staged frame_manifest.json artifacts
        hash_to_filename: Dict[str, str] = {}
        cas_stores = [state.cas]
        if state.local_worker is not None and state.local_worker.cas not in cas_stores:
            cas_stores.append(state.local_worker.cas)

        def _locate_local_cas_path(content_hash: str) -> Optional[str]:
            for cs in cas_stores:
                if cs.has_asset(content_hash):
                    return str(cs.get_asset_path(content_hash))
            return None

        # Include hashes from WorkloadRecords if ArtifactRegistry hasn't materialized synthetic entries
        seen_hashes: set[str] = {a.content_hash for a in all_artifacts}
        raw_items: List[Dict[str, Any]] = []
        for art in all_artifacts:
            raw_items.append({
                "artifact_id": art.artifact_id,
                "sha256": art.content_hash,
                "size_bytes": int(art.size_bytes),
                "storage_location": art.storage_location,
                "local_path": _locate_local_cas_path(art.content_hash),
            })

        agg = state.coordinator.job_registry.get_aggregate(job_id)
        if agg is not None:
            for ch in sorted(agg.output_asset_hashes):
                if ch not in seen_hashes:
                    seen_hashes.add(ch)
                    lp = _locate_local_cas_path(ch)
                    sz = os.path.getsize(lp) if (lp and os.path.exists(lp)) else 0
                    raw_items.append({
                        "artifact_id": f"art-{ch[:16]}",
                        "sha256": ch,
                        "size_bytes": int(sz),
                        "storage_location": lp,
                        "local_path": lp,
                    })

        # Parse any frame_manifest.json blobs present in local/worker CAS
        manifest_hashes: set[str] = set()
        for item in raw_items:
            lp = item.get("local_path")
            if lp and os.path.isfile(lp):
                parsed = _try_parse_frame_manifest(Path(lp))
                if parsed is not None:
                    hash_to_filename.update(parsed)
                    manifest_hashes.add(item["sha256"])

        # Determine worker stream base if available
        worker_stream_map: Dict[str, str] = {}
        for wid in job.workload_ids:
            wrec = state.coordinator.workload_registry.get_workload(wid)
            if wrec and wrec.placement_decision and wrec.placement_decision.selected_worker_id and wrec.execution_result:
                worker = state.coordinator.registry.get_worker(wrec.placement_decision.selected_worker_id)
                if worker and worker.endpoint_url:
                    for ch in wrec.execution_result.output_asset_hashes:
                        worker_stream_map[ch] = f"{worker.endpoint_url.rstrip('/')}/api/v1/assets/{ch}/stream"

        result_items: List[tuple[tuple[int, int, str], UIArtifactItem]] = []
        for idx, item in enumerate(raw_items):
            ch = item["sha256"]
            lp = item.get("local_path")
            if ch in manifest_hashes:
                filename = "frame_manifest.json"
                mime = "application/json"
            elif ch in hash_to_filename:
                filename = hash_to_filename[ch]
                mime = mimetypes.guess_type(filename)[0] or "application/octet-stream"
            elif item.get("storage_location") and Path(str(item["storage_location"])).name != ch:
                filename = Path(str(item["storage_location"])).name
                mime = mimetypes.guess_type(filename)[0] or "application/octet-stream"
            else:
                ext = ""
                if lp and os.path.isfile(lp):
                    with open(lp, "rb") as f:
                        hdr = f.read(16)
                    if hdr.startswith(b"\x89PNG\r\n\x1a\n"):
                        ext = ".png"
                    elif hdr[:4] == b"v/\x31\x01" or hdr[:4] == b"\x76\x2f\x31\x01":
                        ext = ".exr"
                    elif hdr[:4] == b"PK\x03\x04":
                        ext = ".zip"
                    elif b"ftyp" in hdr[:16]:
                        ext = ".mp4"
                    elif hdr.lstrip().startswith(b"{"):
                        ext = ".json"
                filename = f"artifact_{idx + 1:04d}{ext}"
                mime = mimetypes.guess_type(filename)[0] or "application/octet-stream"

            preview_url = worker_stream_map.get(ch)
            if not preview_url and lp:
                preview_url = Path(lp).resolve().as_uri()

            ui_item = UIArtifactItem(
                artifact_id=item["artifact_id"],
                filename=filename,
                size_bytes=item["size_bytes"],
                mime_type=mime,
                local_path=lp,
                preview_url=preview_url,
                sha256=ch,
            )
            sort_key = (1, 0, filename) if ch in manifest_hashes else (0, _extract_frame_sort_key(filename)[0], filename)
            result_items.append((sort_key, ui_item))

        result_items.sort(key=lambda pair: pair[0])
        ordered = [item for _, item in result_items]
        return UIJobArtifactsResponse(job_id=job_id, artifacts=ordered, total=len(ordered))

    @router.post("/nodes/pair", response_model=UIPairResponse, summary="Create or redeem a 6-digit device pairing code")
    async def ui_pair_node(req: UIPairRequest, request: Request) -> UIPairResponse:
        if req.action == "create_code":
            session = state.pairing.create_pairing_session(
                ttl_seconds=req.ttl_seconds,
                transport_mode=req.transport_mode,
                coordinator_port=state.coordinator_port,
                mesh_endpoint=req.mesh_endpoint,
            )
            return UIPairResponse(action="create_code", session=session)

        cleaned_code = re.sub(r"[\s-]+", "", str(req.code or ""))
        if not cleaned_code:
            raise invalid_input_file_error("A 6-digit pairing 'code' is required for join_code.", field="code")

        enriched_worker_info = _build_local_worker_join_info(state, req.worker_info)

        if req.host_url:
            target = req.host_url.rstrip("/")
            try:
                async with httpx.AsyncClient(timeout=10.0) as client:
                    resp = await client.post(
                        f"{target}/api/v1/ui/nodes/pair/redeem",
                        json={
                            "code": cleaned_code,
                            "worker_info": enriched_worker_info,
                        },
                    )
            except (httpx.ConnectError, httpx.TimeoutException, httpx.HTTPError):
                raise host_unreachable_error(target)
            if resp.status_code >= 400:
                try:
                    err_body = resp.json()
                    if "code" in err_body and "action" in err_body:
                        raise ActionableAPIError(ActionableError.model_validate(err_body), status_code=resp.status_code)
                except ActionableAPIError:
                    raise
                except Exception:
                    pass
                raise invalid_input_file_error(f"Remote host rejected pairing ({resp.status_code}).", field="host_url")
            data = resp.json()
            return UIPairResponse.model_validate(data)

        # Without host_url, only allow local redemption when the code actually belongs to this host session;
        # otherwise instruct the user to supply the host invite link or Host Address.
        if state.pairing.get_session(cleaned_code) is None:
            raise pairing_code_invalid_error(
                "Pairing code was not found on this PC. Paste the Host's aidar://pair/... invite link or enter the Host Address to join another PC."
            )

        client_ip = (request.client.host if request.client else None) or "127.0.0.1"
        redeemed = state.pairing.redeem_pairing_code(
            cleaned_code,
            worker_info=enriched_worker_info,
            client_key=client_ip,
        )
        _register_redeemed_worker(state, redeemed, client_ip=client_ip)
        return UIPairResponse(action="join_code", redeemed=redeemed)

    @router.post("/settings/tools", response_model=DetectedToolInfo, summary="Validate and save an external tool executable path")
    async def ui_set_tool_path(req: ToolSettingUpdateRequest) -> DetectedToolInfo:
        return state.detector.set_tool_path(req.tool, req.executable_path)

    @router.get("/settings/guardrails", response_model=GuardrailsStateResponse, summary="Read worker resource guardrails and live acceptance status")
    async def ui_get_guardrails() -> GuardrailsStateResponse:
        return state.guardrails.get_status()

    @router.post("/settings/guardrails", response_model=GuardrailsStateResponse, summary="Persist worker resource guardrails and broadcast updates")
    async def ui_set_guardrails(req: WorkerGuardrails) -> GuardrailsStateResponse:
        return state.guardrails.update_guardrails(req)

    @router.get("/settings/relay", response_model=RelaySettingResponse, summary="Read configured cross-ISP relay URL")
    async def ui_get_relay() -> RelaySettingResponse:
        return RelaySettingResponse(relay_url=state.detector.config_store.get_relay_url())

    @router.post("/settings/relay", response_model=RelaySettingResponse, summary="Save optional cross-ISP relay server URL")
    async def ui_set_relay(req: RelaySettingUpdateRequest) -> RelaySettingResponse:
        saved = state.detector.config_store.set_relay_url(req.relay_url)
        return RelaySettingResponse(relay_url=saved)

    @router.post("/diagnostics/export", response_model=DiagnosticExportResponse, summary="Export a secret-scrubbed diagnostic zip bundle")
    async def ui_export_diagnostics(
        req: Optional[DiagnosticExportRequest] = Body(default=None),
    ) -> DiagnosticExportResponse:
        target_dir = req.output_dir if req is not None else None
        return export_diagnostic_bundle(state, output_dir=target_dir)

    @router.get("/cas/wan/{blob_sha256}/missing", response_model=WANMissingChunksResponse, summary="Query missing WAN CAS chunks for resumable upload")
    async def ui_wan_missing_chunks(
        blob_sha256: str,
        total_chunks: int = Query(..., ge=1),
    ) -> WANMissingChunksResponse:
        try:
            norm = validate_sha256_hex(blob_sha256)
        except ValueError as exc:
            raise invalid_input_file_error(f"Invalid blob SHA-256: {exc}", field="blob_sha256")
        already_cached = state.cas.has_asset(norm)
        missing = [] if already_cached else state.wan_transfers.missing_chunks(norm, total_chunks)
        return WANMissingChunksResponse(
            blob_sha256=norm,
            total_chunks=total_chunks,
            missing_chunks=missing,
            already_cached=already_cached,
        )

    @router.post("/cas/wan/{blob_sha256}/chunks/{chunk_index}", response_model=WANChunkUploadResponse, summary="Upload a compressed, verified WAN CAS chunk")
    async def ui_wan_upload_chunk(
        blob_sha256: str,
        chunk_index: int,
        request: Request,
        x_chunk_sha256: str = Header(..., alias="X-Chunk-Sha256"),
        x_compression: CompressionCodec = Header(default="zstd", alias="X-Compression"),
        x_raw_size: Optional[int] = Header(default=None, alias="X-Raw-Size"),
        x_total_chunks: Optional[int] = Header(default=None, alias="X-Total-Chunks"),
        x_total_bytes: Optional[int] = Header(default=None, alias="X-Total-Bytes"),
    ) -> WANChunkUploadResponse:
        payload = await request.body()
        try:
            meta = state.wan_transfers.accept_chunk(
                blob_sha256=blob_sha256,
                chunk_index=chunk_index,
                payload=payload,
                expected_chunk_sha256=x_chunk_sha256,
                compression=x_compression,
                expected_raw_size=x_raw_size,
            )
        except (WANTransferError, ValueError) as exc:
            raise invalid_input_file_error(str(exc), field="chunk")

        if x_total_chunks is not None and x_total_bytes is not None:
            norm_blob = validate_sha256_hex(blob_sha256)
            missing_now = state.wan_transfers.missing_chunks(norm_blob, max(1, x_total_chunks))
            completed = max(0, x_total_chunks - len(missing_now))
            stage_meta = state.wan_transfers._load_staged_meta(
                state.wan_transfers._blob_stage_dir(norm_blob)
            ).get("chunks", {})
            bytes_done = sum(int(v.get("raw_size", 0)) for v in stage_meta.values() if isinstance(v, dict))
            state.event_bus.publish(
                "transfer.progress",
                payload=TransferProgressSnapshot(
                    blob_sha256=norm_blob,
                    bytes_transferred=bytes_done,
                    total_bytes=max(0, x_total_bytes),
                    throughput_mbps=0.0,
                    resumed_chunks=0,
                    completed_chunks=completed,
                    total_chunks=max(1, x_total_chunks),
                    compression=x_compression,
                ).model_dump(mode="json"),
            )

        return WANChunkUploadResponse(
            blob_sha256=validate_sha256_hex(blob_sha256),
            chunk_index=meta.index,
            chunk_sha256=meta.sha256,
            raw_size=meta.raw_size,
            compressed_size=meta.compressed_size,
        )

    @router.post("/cas/wan/{blob_sha256}/complete", response_model=WANFinalizeResponse, summary="Reassemble, verify, and atomically commit WAN CAS blob")
    async def ui_wan_complete(
        blob_sha256: str,
        req: WANFinalizeRequest,
    ) -> WANFinalizeResponse:
        try:
            committed_sha = state.wan_transfers.finalize(
                blob_sha256=blob_sha256,
                total_chunks=req.total_chunks,
                total_raw_size=req.total_raw_size,
            )
        except (WANTransferError, ValueError) as exc:
            raise invalid_input_file_error(str(exc), field="blob_sha256")
        return WANFinalizeResponse(blob_sha256=committed_sha, committed=True)

    @router.post("/shutdown", response_model=UIShutdownResponse, summary="Gracefully terminate background tasks and shut down UI sidecar")
    async def ui_shutdown() -> UIShutdownResponse:
        loop = asyncio.get_running_loop()
        loop.call_later(0.05, lambda: asyncio.create_task(state.trigger_shutdown()))
        return UIShutdownResponse(shutting_down=True)

    return router


def _register_ui_websocket_route(app: FastAPI, state: UIServiceState) -> None:
    """Register WS /api/v1/ui/events directly without HTTP Header dependency blocking ?token= auth."""

    @app.websocket("/api/v1/ui/events")
    async def ui_events_ws(
        websocket: WebSocket,
        last_seq: Optional[int] = Query(default=None),
        token: Optional[str] = Query(default=None),
    ) -> None:
        auth_header = websocket.headers.get("authorization")
        presented = _extract_bearer(auth_header) or token
        if not state.verify_token(presented):
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Unauthorized desktop session")
            return

        await websocket.accept()
        missed, subscription = state.event_bus.subscribe(last_seq=last_seq)
        try:
            for ev in missed:
                await websocket.send_json(ev.model_dump(mode="json"))

            while True:
                ev = await subscription.next_event()
                if ev is None:
                    break
                await websocket.send_json(ev.model_dump(mode="json"))
        except WebSocketDisconnect:
            pass
        except asyncio.CancelledError:
            pass
        finally:
            subscription.close()


def create_ui_api_app(
    state: Optional[UIServiceState] = None,
    *,
    ui_mode: Literal["desktop", "dev"] = "desktop",
    session_token: Optional[str] = None,
    start_background_tasks: bool = True,
) -> FastAPI:
    """Instantiate the standalone FastAPI UI Sidecar application cleanly."""
    resolved_state = state or UIServiceState(ui_mode=ui_mode, session_token=session_token)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if start_background_tasks:
            await resolved_state.coordinator.start()
        yield
        resolved_state.event_bus.close_all()
        for t in list(resolved_state._monitor_tasks.values()):
            t.cancel()
        resolved_state._monitor_tasks.clear()
        if resolved_state.local_worker is not None:
            try:
                await resolved_state.local_worker.stop()
            except Exception:
                pass
        if start_background_tasks:
            await resolved_state.coordinator.stop()

    docs_url = None if resolved_state.ui_mode == "desktop" else "/docs"
    redoc_url = None if resolved_state.ui_mode == "desktop" else "/redoc"
    app = FastAPI(
        title="AIDAR Local UI API",
        description="Localhost-only Desktop Sidecar API for AIDAR distributed compute orchestration.",
        version=APP_VERSION,
        docs_url=docs_url,
        redoc_url=redoc_url,
        lifespan=lifespan,
    )
    app.state.ui_state = resolved_state

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["tauri://localhost", "http://tauri.localhost", "https://tauri.localhost"],
        allow_origin_regex=r"^https?://(localhost|127\.0\.0\.1)(:\d+)?$",
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    register_ui_error_handlers(app, ui_prefix="/api/v1/ui", standalone=True)
    app.include_router(create_peer_pairing_router(resolved_state))
    app.include_router(create_ui_router(resolved_state))
    _register_ui_websocket_route(app, resolved_state)

    # Also mount existing coordinator routes when invoked from a combined sidecar/cluster host
    if resolved_state.coordinator is not None:
        for route in resolved_state.coordinator.app.router.routes:
            path = getattr(route, "path", "")
            if path.startswith("/api/v1/") and not path.startswith("/api/v1/ui"):
                app.router.routes.append(route)

    def _custom_openapi() -> Dict[str, Any]:
        if app.openapi_schema:
            return app.openapi_schema
        schema = get_openapi(
            title=app.title,
            version=app.version,
            description=app.description,
            routes=app.routes,
        )
        schemas = schema.setdefault("components", {}).setdefault("schemas", {})
        schemas.setdefault(
            "UIEvent",
            UIEvent.model_json_schema(ref_template="#/components/schemas/{model}"),
        )
        schemas.setdefault(
            "TransferProgressSnapshot",
            TransferProgressSnapshot.model_json_schema(ref_template="#/components/schemas/{model}"),
        )
        app.openapi_schema = schema
        return schema

    app.openapi = _custom_openapi  # type: ignore[method-assign]
    return app
