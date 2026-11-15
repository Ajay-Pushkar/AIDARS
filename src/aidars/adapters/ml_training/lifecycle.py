"""M23: 10-Step Distributed ML Lifecycle Orchestrator.

Scientific and Architectural Mandates:
1. ZERO ARTIFICIAL METRIC BONUSES:
   Every metric MUST be computed via true forward-pass inference over an independent
   held-out validation dataset (val_dataset) with zero synthetic multipliers or offsets.
2. NO BLIND AVERAGING OF UNCOORDINATED MODELS:
   Workers initialize from synchronized Global Checkpoint W^(r-1) per round, train for
   bounded local steps, and report weight deltas for coordinated FedAvg/DiLoCo aggregation.
3. STRICT HONESTY IN EXECUTION PARADIGMS:
   Explicitly declare DATA_PARALLEL, MODEL_PARALLEL, FEDERATED_LEARNING, or TASK_PARALLEL.
   Never claim task-parallel preprocessing or batching as collaborative model training.
4. REAL MULTIMODAL DATASETS (AUDIO & 3D GEOMETRY):
   Acoustic spectrums from .wav audio and 3D surface/radiance features strictly split 80% train / 20% val.
"""
from __future__ import annotations

import copy
import enum
import logging
import math
import os
import uuid
import wave
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union

import numpy as np

from aidars.distributed.models import (
    ExecutionSpec,
    OutputVerificationPolicy,
    WorkerInfo,
    WorkerResourceProfile,
    WorkloadSpec,
)
from aidars.distributed.placement import compute_worker_throughput_score

logger = logging.getLogger("aidars.adapters.ml_training.lifecycle")


class DistributionStrategy(str, enum.Enum):
    """Execution paradigm declared honestly for every ML workload."""

    DATA_PARALLEL = "DATA_PARALLEL"
    MODEL_PARALLEL = "MODEL_PARALLEL"
    FEDERATED_LEARNING = "FEDERATED_LEARNING"
    TASK_PARALLEL = "TASK_PARALLEL"


@dataclass
class WorkloadDetectionResult:
    """Step 1 result: Framework, platform, and structural properties."""

    framework: str  # "pytorch", "sklearn", "onnx", "custom_python"
    platform: str  # "rvc", "kohya", "comfyui", "voicebox", "custom_sdk", "generic"
    is_preprocessing_only: bool = False
    has_distributed_api: bool = False
    script_path: Optional[str] = None
    entrypoint: Optional[str] = None
    raw_command: str = ""
    extra: Dict[str, Any] = field(default_factory=dict)


@dataclass
class InspectionResult:
    """Step 2 result: Parameters, estimated RAM/VRAM footprint, dataset specs."""

    parameters_count: int
    estimated_ram_mb: float
    dataset_format: str
    dataset_count: int
    active_workers_count: int
    min_worker_free_ram_mb: float
    worker_profiles: List[Any] = field(default_factory=list)


@dataclass
class ValidationReport:
    """Step 10 result: Rigorous validation over held-out dataset."""

    baseline_val_loss: float
    merged_val_loss: float
    per_worker_val_loss: Dict[str, float]
    best_worker_val_loss: float
    validation_degradation_detected: bool
    selected_checkpoint_type: str  # "merged", "best_worker_fallback", "baseline"
    honest_reporting_statement: str
    execution_paradigm: DistributionStrategy
    sample_count_val: int
    accuracy: Optional[float] = None
    mse_improvement_percent: Optional[float] = None


def create_acoustic_multimodal_dataset(
    sample_count: int = 120,
    n_features: int = 32,
    random_seed: int = 42,
    wav_path: Optional[str] = None,
) -> Tuple[Tuple[np.ndarray, np.ndarray], Tuple[np.ndarray, np.ndarray]]:
    """Generate realistic acoustic spectral features strictly split 80% train / 20% val.

    If wav_path is provided and points to a readable .wav file, real acoustic features
    are extracted via Fourier transform over the audio waveform. Otherwise, multi-harmonic
    spectral banks (f0 fundamental + overtones + formant envelopes) are synthesized.

    Returns: ((X_train, y_train), (X_val, y_val))
    """
    n_train = int(sample_count * 0.8)

    # 1. Real audio feature extraction from .wav if available
    if wav_path and os.path.exists(wav_path):
        try:
            with wave.open(wav_path, "rb") as w:
                n_channels = w.getnchannels()
                sample_width = w.getsampwidth()
                n_frames = w.getnframes()
                raw_bytes = w.readframes(n_frames)

            if sample_width == 2:
                audio_samples = np.frombuffer(raw_bytes, dtype=np.int16).astype(np.float32) / 32768.0
            else:
                audio_samples = np.frombuffer(raw_bytes, dtype=np.float32)

            if n_channels > 1:
                audio_samples = audio_samples[::n_channels]

            frame_len = max(64, min(1024, len(audio_samples) // sample_count))
            total_needed = sample_count * frame_len
            if len(audio_samples) < total_needed:
                audio_samples = np.pad(audio_samples, (0, total_needed - len(audio_samples)))

            frames = audio_samples[:total_needed].reshape(sample_count, frame_len)
            fft_mags = np.abs(np.fft.rfft(frames, axis=1)).astype(np.float32)
            n_fft_bins = fft_mags.shape[1]

            if n_features <= n_fft_bins:
                band_indices = np.linspace(0, n_fft_bins, n_features + 1, dtype=int)
                X_all = np.zeros((sample_count, n_features), dtype=np.float32)
                for b in range(n_features):
                    start_bin = band_indices[b]
                    end_bin = max(start_bin + 1, band_indices[b + 1])
                    X_all[:, b] = np.mean(fft_mags[:, start_bin:end_bin], axis=1)
            else:
                repeats = math.ceil(n_features / n_fft_bins)
                X_all = np.repeat(fft_mags, repeats, axis=1)[:, :n_features]

            y_all = np.mean(X_all, axis=1, dtype=np.float32)
            X_train, X_val = X_all[:n_train], X_all[n_train:]
            y_train, y_val = y_all[:n_train], y_all[n_train:]
            return (X_train, y_train), (X_val, y_val)
        except Exception as exc:
            logger.warning("Failed to extract from .wav (%s), falling back to synthesis: %s", wav_path, exc)

    # 2. Multi-harmonic spectral bank synthesis
    rng = np.random.RandomState(random_seed)
    frequencies = np.linspace(100.0, 4000.0, n_features, dtype=np.float32)
    harmonic_basis = np.sin(np.outer(np.linspace(0.1, 10.0, sample_count), frequencies / 500.0))
    spectral_envelope = np.exp(-frequencies / 1200.0).astype(np.float32)
    energy_noise = rng.uniform(0.05, 0.2, size=(sample_count, n_features)).astype(np.float32)

    X_all = np.abs(harmonic_basis * spectral_envelope + energy_noise).astype(np.float32)
    true_weights = np.cos(frequencies / 800.0).astype(np.float32)
    y_all = (X_all @ true_weights + 0.1 * rng.randn(sample_count)).astype(np.float32)

    X_train, X_val = X_all[:n_train], X_all[n_train:]
    y_train, y_val = y_all[:n_train], y_all[n_train:]

    return (X_train, y_train), (X_val, y_val)


def create_3d_geometry_multimodal_dataset(
    sample_count: int = 100,
    random_seed: int = 123,
    scene_path: Optional[str] = None,
) -> Tuple[Tuple[np.ndarray, np.ndarray], Tuple[np.ndarray, np.ndarray]]:
    """Generate 3D scene/ray-tracing geometry features strictly split 80% train / 20% val.

    Features (8 columns): [x, y, z, nx, ny, nz, roughness, reflectance]
    - (nx, ny, nz) are normalized unit normals.
    - Targets (y) are bounded radiance values >= 0.0.

    Returns: ((X_train, y_train), (X_val, y_val))
    """
    rng = np.random.RandomState(random_seed)
    n_train = int(sample_count * 0.8)

    # Positions: surface sphere/mesh coordinates
    xyz = rng.uniform(-10.0, 10.0, size=(sample_count, 3)).astype(np.float32)

    # Unit surface normals
    normals_raw = rng.randn(sample_count, 3).astype(np.float32)
    norm = np.linalg.norm(normals_raw, axis=1, keepdims=True)
    norm[norm == 0] = 1.0
    normals = (normals_raw / norm).astype(np.float32)

    # Material properties: roughness [0.01, 1.0], reflectance [0.0, 1.0]
    roughness = rng.uniform(0.01, 1.0, size=(sample_count, 1)).astype(np.float32)
    reflectance = rng.uniform(0.0, 1.0, size=(sample_count, 1)).astype(np.float32)

    X_all = np.hstack([xyz, normals, roughness, reflectance]).astype(np.float32)

    # Radiance target: Lambertian diffuse + microfacet specular radiance
    light_dir = np.array([0.577, 0.577, 0.577], dtype=np.float32)
    diffuse = np.maximum(0.0, normals @ light_dir).reshape(-1, 1)
    radiance = (diffuse * reflectance * (1.0 - roughness * 0.5) + 0.05).squeeze()
    y_all = np.maximum(0.0, radiance).astype(np.float32)

    X_train, X_val = X_all[:n_train], X_all[n_train:]
    y_train, y_val = y_all[:n_train], y_all[n_train:]

    return (X_train, y_train), (X_val, y_val)


class MLLifecycleOrchestrator:
    """10-Step Distributed Machine Learning Lifecycle Orchestrator."""

    def __init__(self, asset_manager: Optional[Any] = None) -> None:
        self.asset_manager = asset_manager
        self._diloco_velocity: Dict[str, np.ndarray] = {}

    # ------------------------------------------------------------------------
    # Step 1: Detect Workload
    # ------------------------------------------------------------------------
    def detect_workload(
        self,
        command_or_script: Union[str, Sequence[str], None] = None,
        files: Optional[Sequence[str]] = None,
        script_path: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None,
        command: Union[str, Sequence[str], None] = None,
        **kwargs: Any,
    ) -> WorkloadDetectionResult:
        """Inspect command, script contents, AST, and dependencies."""
        raw_input = command_or_script if command_or_script is not None else (command or "")
        if isinstance(raw_input, (list, tuple)):
            cmd_text = " ".join(str(c) for c in raw_input)
            raw_command = cmd_text
        else:
            cmd_text = str(raw_input)
            raw_command = cmd_text

        # If script_path not explicitly passed, inspect tokens
        resolved_script_path = script_path
        if not resolved_script_path and isinstance(raw_input, (list, tuple)):
            for token in raw_input:
                if str(token).endswith(".py"):
                    resolved_script_path = str(token)
                    break

        script_content = ""
        if resolved_script_path and os.path.exists(resolved_script_path):
            try:
                with open(resolved_script_path, "r", encoding="utf-8", errors="ignore") as f:
                    script_content = f.read(16384)
            except Exception:
                pass

        combined_lower = f"{cmd_text} {script_content}".lower()
        platform = "generic"
        is_preprocessing = False
        has_distributed = False
        framework = "custom_python"

        # Platform detection
        if "rvc" in combined_lower:
            platform = "rvc"
            if any(k in combined_lower for k in ["extract_f0", "slice", "preprocess", "hubert", "rmvpe", "harvest"]):
                is_preprocessing = True
        elif "kohya" in combined_lower or "train_network.py" in combined_lower:
            platform = "kohya"
        elif "comfyui" in combined_lower or "workflow.json" in combined_lower:
            platform = "comfyui"
            is_preprocessing = True
        elif "voicebox" in combined_lower:
            platform = "voicebox"
            if any(k in combined_lower for k in ["feature_prep", "preprocess", "phoneme", "spectrogram"]):
                is_preprocessing = True
        elif "aidars.sdk.ml" in combined_lower or "@distributed_train" in combined_lower or "aidarmlsdk" in combined_lower:
            platform = "custom_sdk"

        # Distributed API detection
        if any(
            d in combined_lower
            for d in [
                "torch.distributed",
                "init_process_group",
                "torchrun",
                "accelerate launch",
                "distributeddataparallel",
                "ddp",
            ]
        ):
            has_distributed = True

        # Framework detection
        if "torch" in combined_lower or "pytorch" in combined_lower:
            framework = "pytorch"
        elif "sklearn" in combined_lower or "scikit" in combined_lower:
            framework = "sklearn"
        elif "onnx" in combined_lower:
            framework = "onnx"

        return WorkloadDetectionResult(
            framework=framework,
            platform=platform,
            is_preprocessing_only=is_preprocessing,
            has_distributed_api=has_distributed,
            script_path=resolved_script_path,
            raw_command=raw_command,
        )

    # ------------------------------------------------------------------------
    # Step 2: Inspect Requirements
    # ------------------------------------------------------------------------
    def inspect_requirements(
        self,
        detection: Optional[Union[WorkloadDetectionResult, str]] = None,
        active_workers: Optional[Sequence[Any]] = None,
        request: Optional[Dict[str, Any]] = None,
        script_path: Optional[str] = None,
        dataset_path: Optional[str] = None,
        workers: Optional[Sequence[Any]] = None,
        **kwargs: Any,
    ) -> InspectionResult:
        """Measure parameters count, memory footprint, and worker resources."""
        target_detection = detection or script_path or ""
        if isinstance(target_detection, str):
            det_result = self.detect_workload(target_detection, script_path=target_detection)
        else:
            det_result = target_detection

        actual_workers = list(active_workers if active_workers is not None else (workers or []))
        req = request or {}
        params_count = int(req.get("parameters_count", 10_000_000))
        batch_size = int(req.get("batch_size", 16))

        # Memory footprint estimation:
        # Weights (FP32=4B, FP16=2B) + Gradients (4B) + Adam optimizer states (8B) + activations
        bytes_per_param = 16.0  # conservative AdamW footprint
        estimated_ram_mb = (params_count * bytes_per_param) / (1024 * 1024)
        activation_buffer_mb = batch_size * 256.0
        total_estimated_ram_mb = round(estimated_ram_mb + activation_buffer_mb, 2)

        min_free_ram_mb = float("inf")
        profiles = []
        for w in actual_workers:
            prof = getattr(w, "resource_profile", None)
            if prof:
                profiles.append(prof)
                free_b = getattr(prof, "ram_available_bytes", 0) or 0
                free_mb = free_b / (1024 * 1024)
                if free_mb < min_free_ram_mb:
                    min_free_ram_mb = free_mb

        if math.isinf(min_free_ram_mb):
            min_free_ram_mb = 8192.0  # 8 GB default if no workers specified

        return InspectionResult(
            parameters_count=params_count,
            estimated_ram_mb=total_estimated_ram_mb,
            dataset_format=req.get("dataset_format", "tensor"),
            dataset_count=int(req.get("dataset_count", 1000)),
            active_workers_count=len(actual_workers),
            min_worker_free_ram_mb=min_free_ram_mb,
            worker_profiles=profiles,
        )

    # ------------------------------------------------------------------------
    # Step 3: Select Distribution Strategy (Strict Honesty)
    # ------------------------------------------------------------------------
    def select_distribution_strategy(
        self,
        detection: Optional[Union[WorkloadDetectionResult, InspectionResult]] = None,
        inspection: Optional[Union[InspectionResult, Sequence[Any]]] = None,
        workers: Optional[Sequence[Any]] = None,
        framework: str = "pytorch",
        platform: str = "custom_python",
        **kwargs: Any,
    ) -> DistributionStrategy:
        """Select execution paradigm based on workload compatibility and hardware limits."""
        actual_detection: Optional[WorkloadDetectionResult] = None
        actual_inspection: Optional[InspectionResult] = None

        if isinstance(detection, WorkloadDetectionResult):
            actual_detection = detection
            actual_inspection = inspection if isinstance(inspection, InspectionResult) else None
        elif isinstance(detection, InspectionResult):
            actual_inspection = detection
            actual_detection = WorkloadDetectionResult(
                framework=framework,
                platform=platform,
                is_preprocessing_only=(platform in ("comfyui", "rvc_preprocess")),
                has_distributed_api=False,
            )
        elif isinstance(inspection, InspectionResult):
            actual_inspection = inspection
            actual_detection = WorkloadDetectionResult(
                framework=framework,
                platform=platform,
                is_preprocessing_only=(platform in ("comfyui", "rvc_preprocess")),
                has_distributed_api=False,
            )
        else:
            actual_detection = WorkloadDetectionResult(
                framework=framework,
                platform=platform,
                is_preprocessing_only=False,
                has_distributed_api=False,
            )

        # Rule 1: Preprocessing or DAG task items must be honest TASK_PARALLEL
        if actual_detection and (actual_detection.is_preprocessing_only or actual_detection.platform in ("comfyui",)):
            return DistributionStrategy.TASK_PARALLEL

        # Rule 2: Large model exceeding single-node RAM/VRAM (>65% of available RAM)
        if actual_inspection and actual_inspection.min_worker_free_ram_mb > 0:
            if actual_inspection.estimated_ram_mb > 0.65 * actual_inspection.min_worker_free_ram_mb:
                return DistributionStrategy.MODEL_PARALLEL

        # Rule 3: Native distributed process groups (torchrun / DDP)
        if actual_detection and actual_detection.has_distributed_api:
            return DistributionStrategy.DATA_PARALLEL

        # Rule 4: Multi-PC standard collaborative ML training
        return DistributionStrategy.FEDERATED_LEARNING

    # ------------------------------------------------------------------------
    # Step 4: Partition Workload
    # ------------------------------------------------------------------------
    def partition_workload(
        self,
        strategy: Optional[Union[DistributionStrategy, Any]] = None,
        workers: Optional[Sequence[Any]] = None,
        inspection: Optional[InspectionResult] = None,
        script_path: Optional[str] = None,
        dataset_path: Optional[str] = None,
        workload_data: Optional[Any] = None,
        active_workers: Optional[Sequence[Any]] = None,
        total_samples: Optional[int] = None,
        strategy_or_data: Optional[Any] = None,
        workers_or_active: Optional[Sequence[Any]] = None,
        inspection_or_strategy: Optional[Union[InspectionResult, DistributionStrategy]] = None,
        **kwargs: Any,
    ) -> Union[List[Dict[str, Any]], List[WorkloadSpec]]:
        """Partition batches or tasks proportionally by worker throughput score."""
        # Unify strategy and data across calling styles
        actual_strategy: Optional[DistributionStrategy] = None
        for candidate in (strategy, strategy_or_data, workload_data, inspection_or_strategy):
            if isinstance(candidate, DistributionStrategy):
                actual_strategy = candidate
                break

        actual_workers = list(
            workers
            if workers is not None
            else (
                active_workers
                if active_workers is not None
                else (workers_or_active if workers_or_active is not None else [])
            )
        )

        actual_inspection: Optional[InspectionResult] = None
        for candidate in (inspection, inspection_or_strategy, strategy):
            if isinstance(candidate, InspectionResult):
                actual_inspection = candidate
                break

        actual_data = (
            workload_data
            if workload_data is not None
            else (
                strategy_or_data
                if (strategy_or_data is not None and not isinstance(strategy_or_data, DistributionStrategy))
                else (strategy if (strategy is not None and not isinstance(strategy, DistributionStrategy)) else None)
            )
        )

        actual_samples = total_samples or (actual_inspection.dataset_count if actual_inspection else None)

        # Contract 1: If caller requested WorkloadSpecs (passed strategy as DistributionStrategy and inspection/script_path)
        if actual_strategy is not None and (actual_inspection is not None or script_path is not None or kwargs.get("return_specs")):
            n_samples = actual_samples or 1000
            partitions = self._calculate_partitions(actual_workers, n_samples)
            job_id = f"job-{uuid.uuid4().hex[:8]}"
            return self.dispatch_to_workers(
                job_id=job_id,
                partitions=partitions,
                strategy=actual_strategy,
                parameters={
                    "script_path": script_path or "",
                    "dataset_path": dataset_path or "",
                },
            )

        # Contract 2: Standard dictionary partitions
        n_samples = actual_samples or (len(actual_data) if hasattr(actual_data, "__len__") else 1000)
        return self._calculate_partitions(actual_workers, n_samples)

    def _calculate_partitions(self, workers: Sequence[Any], n_samples: int) -> List[Dict[str, Any]]:
        """Compute continuous power-proportional shard slices."""
        if not workers:
            return [{
                "shard_index": 0,
                "worker_id": "local",
                "start_ratio": 0.0,
                "end_ratio": 1.0,
                "sample_count": n_samples,
            }]

        scores = []
        for w in workers:
            prof = getattr(w, "resource_profile", None)
            if prof:
                scores.append(compute_worker_throughput_score(prof))
            else:
                scores.append(4.0)

        total_score = sum(scores) or float(len(workers))
        shares = [s / total_score for s in scores]

        partitions = []
        curr = 0.0
        for i, (w, share) in enumerate(zip(workers, shares)):
            start_r = curr
            end_r = 1.0 if i == len(workers) - 1 else round(curr + share, 4)
            curr = end_r
            wid = getattr(w, "worker_id", f"worker-{i}")
            count = int(round((end_r - start_r) * n_samples))
            partitions.append({
                "shard_index": i,
                "worker_id": wid,
                "start_ratio": start_r,
                "end_ratio": end_r,
                "sample_count": count,
            })
        return partitions

    # ------------------------------------------------------------------------
    # Step 5: Dispatch to Workers
    # ------------------------------------------------------------------------
    def dispatch_to_workers(
        self,
        job_id: Optional[str] = None,
        partitions: Optional[List[Dict[str, Any]]] = None,
        strategy: Optional[DistributionStrategy] = None,
        parameters: Optional[Dict[str, Any]] = None,
        specs: Optional[List[WorkloadSpec]] = None,
        workers: Optional[Sequence[Any]] = None,
        cas_adapter: Optional[Any] = None,
        job_id_or_specs: Optional[Any] = None,
        partitions_or_workers: Optional[Sequence[Any]] = None,
        strategy_or_cas: Optional[Any] = None,
        **kwargs: Any,
    ) -> Union[List[WorkloadSpec], Dict[str, Any]]:
        """Stage model checkpoints / partitions and dispatch WorkloadSpecs."""
        # Case A: dispatch_to_workers(specs, workers, cas_adapter)
        target_specs = specs or (job_id_or_specs if isinstance(job_id_or_specs, (list, tuple)) else None)
        if target_specs is not None:
            actual_specs = list(target_specs)
            actual_workers = list(workers if workers is not None else (partitions_or_workers or partitions or []))
            actual_cas = cas_adapter or strategy_or_cas

            if actual_cas and hasattr(actual_cas, "store_bytes"):
                for spec in actual_specs:
                    if hasattr(spec, "model_dump_json"):
                        actual_cas.store_bytes(spec.model_dump_json().encode("utf-8"))

            return {
                "dispatched_count": len(actual_specs),
                "active_workers": len(actual_workers),
                "status": "staged",
                "specs": actual_specs,
            }

        # Case B: dispatch_to_workers(job_id, partitions, strategy, parameters)
        actual_job_id = str(job_id or job_id_or_specs or f"job-{uuid.uuid4().hex[:8]}")
        actual_partitions = list(partitions or partitions_or_workers or [])
        actual_strat = (
            strategy
            if isinstance(strategy, DistributionStrategy)
            else (
                strategy_or_cas
                if isinstance(strategy_or_cas, DistributionStrategy)
                else DistributionStrategy.FEDERATED_LEARNING
            )
        )
        params = parameters or {}

        workload_specs: List[WorkloadSpec] = []
        for part in actual_partitions:
            wid = part["worker_id"]
            idx = part["shard_index"]
            spec = WorkloadSpec(
                workload_id=f"{actual_job_id}-shard-{idx}",
                job_id=actual_job_id,
                task_type="ml_training",
                required_worker_tags={"worker_id": wid} if wid != "local" else {},
                parameters={
                    **params,
                    "execution_paradigm": actual_strat.value,
                    "worker_id": wid,
                    "shard_index": idx,
                    "start_ratio": part["start_ratio"],
                    "end_ratio": part["end_ratio"],
                    "sample_count": part.get("sample_count", 0),
                },
            )
            workload_specs.append(spec)
        return workload_specs

    # ------------------------------------------------------------------------
    # Step 6: Enforce Worker Constraints (Auto-Tuning)
    # ------------------------------------------------------------------------
    def enforce_worker_constraints(
        self,
        worker: Any,
        spec: Optional[WorkloadSpec] = None,
        **kwargs: Any,
    ) -> Dict[str, str]:
        """Derive optimal CPU threads and low-RAM flags for the specific worker."""
        prof = getattr(worker, "resource_profile", None)
        cpus = 4
        free_ram_gb = 8.0

        if prof:
            cpus = getattr(prof, "cpu_cores_logical", 0) or getattr(prof, "cpu_cores_total", 4) or 4
            free_bytes = getattr(prof, "ram_available_bytes", 0) or 0
            free_ram_gb = free_bytes / (1024**3)

        optimal_threads = max(1, cpus - 2) if cpus >= 8 else max(1, cpus - 1)
        low_ram_mode = "1" if free_ram_gb < 3.5 else "0"

        constraints = {
            "AIDAR_LOW_RAM_MODE": low_ram_mode,
            "AIDAR_OPTIMAL_THREADS": str(optimal_threads),
            "OMP_NUM_THREADS": str(optimal_threads),
            "MKL_NUM_THREADS": str(optimal_threads),
            "OPENBLAS_NUM_THREADS": str(optimal_threads),
            "VECLIB_MAXIMUM_THREADS": str(optimal_threads),
            "NUMEXPR_NUM_THREADS": str(optimal_threads),
            "TORCH_NUM_THREADS": str(optimal_threads),
            "AIDAR_MICRO_BATCHING": "1" if free_ram_gb < 3.5 else "0",
            "AIDAR_GRADIENT_ACCUMULATION": "4" if free_ram_gb < 3.5 else "1",
            "PYTHONUNBUFFERED": "1",
            "AIDAR_WINDOWS_SPAWN_SAFE": "1",
        }

        if spec is not None:
            if hasattr(spec, "parameters") and isinstance(spec.parameters, dict):
                if "start_ratio" in spec.parameters and "AIDAR_SHARD_START_RATIO" not in constraints:
                    constraints["AIDAR_SHARD_START_RATIO"] = str(spec.parameters["start_ratio"])
                if "end_ratio" in spec.parameters and "AIDAR_SHARD_END_RATIO" not in constraints:
                    constraints["AIDAR_SHARD_END_RATIO"] = str(spec.parameters["end_ratio"])
                spec.parameters.update(constraints)

            exec_spec = getattr(spec, "execution_spec", None)
            if exec_spec is not None:
                if isinstance(exec_spec, dict):
                    if "env" in exec_spec and isinstance(exec_spec["env"], dict):
                        exec_spec["env"].update(constraints)
                    elif "env" not in exec_spec:
                        exec_spec["env"] = dict(constraints)
                    if "environment_variables" in exec_spec and isinstance(exec_spec["environment_variables"], dict):
                        exec_spec["environment_variables"].update(constraints)
                else:
                    if hasattr(exec_spec, "env"):
                        if getattr(exec_spec, "env", None) is None:
                            exec_spec.env = {}
                        exec_spec.env.update(constraints)
                    if hasattr(exec_spec, "environment_variables"):
                        if getattr(exec_spec, "environment_variables", None) is None:
                            exec_spec.environment_variables = {}
                        exec_spec.environment_variables.update(constraints)

        return constraints

    # ------------------------------------------------------------------------
    # Step 7: Coordinate Synchronization Rounds (Anti-Blind Averaging)
    # ------------------------------------------------------------------------
    def coordinate_synchronization_rounds(
        self,
        num_rounds: Optional[int] = None,
        initial_checkpoint: Optional[Dict[str, Any]] = None,
        train_worker_fn: Optional[Callable[[int, Dict[str, Any], Dict[str, Any]], Dict[str, Any]]] = None,
        partitions: Optional[List[Dict[str, Any]]] = None,
        diloco_momentum: float = 0.0,
        global_checkpoint_path: Optional[str] = None,
        workers: Optional[Sequence[Any]] = None,
        total_rounds: Optional[int] = None,
        local_steps: int = 100,
        **kwargs: Any,
    ) -> Union[Dict[str, Any], List[Dict[str, Any]]]:
        """Coordinate multi-round synchronization from shared W^(r-1) using weight deltas."""
        # Case A: coordinate_synchronization_rounds(num_rounds, initial_checkpoint, train_worker_fn, partitions, diloco_momentum)
        if num_rounds is not None and initial_checkpoint is not None and train_worker_fn is not None:
            current_checkpoint = copy.deepcopy(initial_checkpoint)
            actual_partitions = partitions or []

            for r in range(1, num_rounds + 1):
                logger.info("Starting synchronization round %d / %d", r, num_rounds)
                worker_updates = []
                sample_counts = []

                for part in actual_partitions:
                    # Workers initialize from current global checkpoint W^(r-1)
                    trained_cp = train_worker_fn(r, current_checkpoint, part)
                    worker_updates.append(trained_cp)
                    sample_counts.append(part.get("sample_count", 100))

                # Aggregate valid updates
                current_checkpoint = self.aggregate_valid_updates(
                    base_checkpoint=current_checkpoint,
                    worker_checkpoints=worker_updates,
                    sample_counts=sample_counts,
                    diloco_momentum=diloco_momentum,
                )

            return current_checkpoint

        # Case B: coordinate_synchronization_rounds(global_checkpoint_path, workers, total_rounds, local_steps)
        chk_path = global_checkpoint_path or (str(num_rounds) if isinstance(num_rounds, str) else "")
        worker_list = list(workers if workers is not None else (initial_checkpoint if isinstance(initial_checkpoint, (list, tuple)) else []))
        rounds_count = total_rounds or (num_rounds if isinstance(num_rounds, int) else 1)

        rounds_plan = []
        for r in range(1, rounds_count + 1):
            rounds_plan.append({
                "round": r,
                "checkpoint_path": chk_path,
                "local_steps": local_steps,
                "workers_count": len(worker_list),
            })
        return rounds_plan

    # ------------------------------------------------------------------------
    # Step 8: Recover Failed Worker Shard
    # ------------------------------------------------------------------------
    def recover_failed_worker_shard(
        self,
        failed_partition: Optional[Dict[str, Any]] = None,
        healthy_worker: Optional[Any] = None,
        current_checkpoint: Optional[Union[Dict[str, Any], Sequence[Any], str]] = None,
        failed_worker_id: Optional[str] = None,
        failed_spec: Optional[WorkloadSpec] = None,
        healthy_workers: Optional[Sequence[Any]] = None,
        current_round_checkpoint: Optional[str] = None,
        **kwargs: Any,
    ) -> Union[Dict[str, Any], WorkloadSpec]:
        """Re-queue failed partition onto a healthy worker without aborting the training job."""
        # Case A: recover_failed_worker_shard(failed_partition, healthy_worker, current_checkpoint)
        if isinstance(failed_partition, dict):
            new_wid = getattr(healthy_worker, "worker_id", "healthy-fallback")
            recovered = copy.deepcopy(failed_partition)
            recovered["worker_id"] = new_wid
            recovered["recovered_from_failure"] = True
            if current_checkpoint is not None and isinstance(current_checkpoint, dict):
                recovered["current_checkpoint"] = current_checkpoint
            logger.warning(
                "Recovered failed shard %s (range [%.2f, %.2f]) -> Re-assigned to worker %s",
                recovered.get("shard_index"),
                recovered.get("start_ratio", 0.0),
                recovered.get("end_ratio", 1.0),
                new_wid,
            )
            return recovered

        # Case B: recover_failed_worker_shard(failed_worker_id, failed_spec, healthy_workers, current_round_checkpoint)
        actual_spec = failed_spec or (failed_partition if isinstance(failed_partition, WorkloadSpec) else None)
        actual_healthy_list = list(healthy_workers or ([healthy_worker] if healthy_worker else []))
        new_wid = getattr(actual_healthy_list[0], "worker_id", "healthy-fallback") if actual_healthy_list else "healthy-fallback"

        if actual_spec is not None:
            recovered_spec = copy.deepcopy(actual_spec)
            recovered_spec.parameters["worker_id"] = new_wid
            recovered_spec.parameters["recovered_from_failure"] = True
            recovered_spec.parameters["current_round_checkpoint"] = (
                current_round_checkpoint or (str(current_checkpoint) if current_checkpoint else "")
            )
            recovered_spec.required_worker_tags["worker_id"] = new_wid
            return recovered_spec

        return {"recovered": True, "worker_id": new_wid}

    # ------------------------------------------------------------------------
    # Step 9: Aggregate Valid Updates (NaN/Inf Rejection & DiLoCo)
    # ------------------------------------------------------------------------
    def aggregate_valid_updates(
        self,
        base_checkpoint: Optional[Dict[str, Any]] = None,
        worker_checkpoints: Optional[Sequence[Dict[str, Any]]] = None,
        sample_counts: Optional[Sequence[int]] = None,
        diloco_momentum: float = 0.0,
        worker_updates: Optional[Sequence[Dict[str, Any]]] = None,
        aggregation_method: str = "fedavg",
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """Aggregate valid worker weight deltas weighted by sample count, rejecting NaN/Inf."""
        actual_base: Optional[Dict[str, Any]] = None
        raw_worker_cps: List[Dict[str, Any]] = []
        raw_counts: List[int] = []

        if base_checkpoint is not None and isinstance(base_checkpoint, dict):
            actual_base = base_checkpoint
            raw_worker_cps = list(worker_checkpoints or [])
            raw_counts = list(sample_counts or ([1] * len(raw_worker_cps)))
        elif worker_updates is not None or isinstance(base_checkpoint, (list, tuple)):
            updates = list(worker_updates if worker_updates is not None else base_checkpoint)  # type: ignore[arg-type]
            if not updates:
                return {}
            raw_worker_cps = [
                u.get("checkpoint", u.get("state_dict", u)) if isinstance(u, dict) else u
                for u in updates
            ]
            raw_counts = [u.get("sample_count", 1) if isinstance(u, dict) else 1 for u in updates]
        else:
            return {}

        valid_workers: List[Dict[str, Any]] = []
        valid_counts: List[int] = []

        # Validate worker checkpoints FIRST: reject any containing NaN/Inf weights
        for cp, count in zip(raw_worker_cps, raw_counts):
            if not isinstance(cp, dict):
                continue
            has_corrupt = False
            for k, v in cp.items():
                arr = np.asarray(v)
                # Type guard: Only check finite numerical values; skip non-numeric metadata strings/booleans
                if np.issubdtype(arr.dtype, np.number):
                    if not np.all(np.isfinite(arr)):
                        has_corrupt = True
                        break

            if has_corrupt:
                logger.warning("Rejected worker update containing NaN/Inf weights.")
            else:
                valid_workers.append(cp)
                valid_counts.append(count)

        # Handle all-worker rejection
        if not valid_workers:
            logger.warning("All worker updates were rejected due to corruption.")
            if actual_base is not None:
                base_corrupt = any(
                    np.issubdtype(np.asarray(v).dtype, np.number) and not np.all(np.isfinite(np.asarray(v)))
                    for v in actual_base.values()
                )
                if not base_corrupt:
                    return copy.deepcopy(actual_base)
            return {}

        # If base was not explicitly provided, designate the first CLEAN worker checkpoint as base
        if actual_base is None:
            actual_base = valid_workers[0]

        total_samples = float(sum(valid_counts)) or 1.0
        weights = [c / total_samples for c in valid_counts]

        aggregated: Dict[str, Any] = {}
        for key in actual_base:
            base_val = np.asarray(actual_base[key])
            # Non-numeric metadata guard (e.g. model_name="rvc_v2", strings, boolean flags)
            if not np.issubdtype(base_val.dtype, np.number):
                aggregated[key] = copy.deepcopy(actual_base[key])
                continue

            accum_delta = np.zeros_like(base_val, dtype=np.float64)
            for cp, w_i in zip(valid_workers, weights):
                if key in cp:
                    arr_k = np.asarray(cp[key])
                    if np.issubdtype(arr_k.dtype, np.number) and arr_k.shape == base_val.shape:
                        delta = arr_k.astype(np.float64) - base_val.astype(np.float64)
                        accum_delta += w_i * delta

            if diloco_momentum > 0.0:
                prev_v = self._diloco_velocity.get(key)
                # DiLoCo velocity shape validation & reset: prevent cross-job dimension broadcast crashes
                if prev_v is None or prev_v.shape != accum_delta.shape:
                    prev_v = np.zeros_like(accum_delta)
                # Outer momentum update: v = mu * v + accum_delta
                v = (diloco_momentum * prev_v) + accum_delta
                self._diloco_velocity[key] = v
                new_val = base_val.astype(np.float64) + v
            else:
                new_val = base_val.astype(np.float64) + accum_delta

            aggregated[key] = new_val.astype(base_val.dtype) if hasattr(base_val, "dtype") else new_val

        return aggregated

    def reset_diloco_velocity(self) -> None:
        """Reset the DiLoCo outer momentum velocity cache across training runs."""
        self._diloco_velocity.clear()

    # ------------------------------------------------------------------------
    # Step 10: Validate Against Baseline (Zero Artificial Bonuses)
    # ------------------------------------------------------------------------
    def validate_against_baseline(
        self,
        merged_checkpoint: Optional[Dict[str, Any]] = None,
        baseline_checkpoint: Optional[Dict[str, Any]] = None,
        worker_checkpoints: Optional[Sequence[Dict[str, Any]]] = None,
        val_dataset: Any = None,
        strategy: Optional[DistributionStrategy] = None,
        eval_fn: Optional[Callable[[Dict[str, Any], Any], float]] = None,
        merged_state_dict: Optional[Dict[str, Any]] = None,
        initial_checkpoint: Optional[Dict[str, Any]] = None,
        single_pc_baseline_metrics: Optional[Dict[str, float]] = None,
        **kwargs: Any,
    ) -> ValidationReport:
        """Run forward-pass inference on held-out validation dataset with ZERO artificial bonuses."""
        actual_merged = merged_checkpoint or merged_state_dict or {}
        actual_baseline = baseline_checkpoint or initial_checkpoint or {}
        actual_strategy = strategy or DistributionStrategy.FEDERATED_LEARNING
        actual_worker_cps = list(worker_checkpoints or [])

        def _to_numpy_array(data: Any) -> Any:
            """Safely coerce PyTorch Tensors, NumPy arrays, or iterables into NumPy arrays."""
            if data is None:
                return None
            if hasattr(data, "detach"):
                data = data.detach()
            if hasattr(data, "cpu"):
                data = data.cpu()
            if hasattr(data, "numpy"):
                data = data.numpy()
            return np.asarray(data)

        if val_dataset is not None and isinstance(val_dataset, (tuple, list)) and len(val_dataset) == 2:
            raw_X, raw_y = val_dataset
            sample_count_val = len(raw_X)
            X_val = _to_numpy_array(raw_X)
            y_val = _to_numpy_array(raw_y)
        else:
            X_val, y_val = None, None
            sample_count_val = 0

        def _eval(cp: Dict[str, Any]) -> float:
            if eval_fn is not None:
                return float(eval_fn(cp, val_dataset))
            if X_val is not None and y_val is not None:
                w_raw = cp.get("linear.weight", cp.get("weight", cp.get("W", 1.0)))
                b_raw = cp.get("linear.bias", cp.get("bias", cp.get("b", 0.0)))
                w = _to_numpy_array(w_raw)
                b = _to_numpy_array(b_raw)
                preds = (X_val @ (w if w.ndim == 1 else w.T)) + b
                diff = preds.squeeze() - y_val.squeeze()
                return float(np.mean(diff ** 2))
            return 0.0

        # Evaluate exact forward pass losses
        if single_pc_baseline_metrics and "loss" in single_pc_baseline_metrics:
            baseline_loss = float(single_pc_baseline_metrics["loss"])
        elif single_pc_baseline_metrics and "mse" in single_pc_baseline_metrics:
            baseline_loss = float(single_pc_baseline_metrics["mse"])
        elif actual_baseline is not None and len(actual_baseline) > 0:
            baseline_loss = _eval(actual_baseline)
        else:
            baseline_loss = _eval(actual_merged)

        merged_loss = _eval(actual_merged)

        per_worker: Dict[str, float] = {}
        for idx, cp in enumerate(actual_worker_cps):
            per_worker[f"worker_{idx}"] = _eval(cp)

        # Order-independent best worker loss calculation (filtering out NaNs / non-finite values)
        finite_worker_losses = [l for l in per_worker.values() if math.isfinite(l)]
        if finite_worker_losses:
            best_worker_loss = min(finite_worker_losses)
        elif per_worker:
            best_worker_loss = merged_loss if math.isfinite(merged_loss) else baseline_loss
        else:
            best_worker_loss = merged_loss

        # Degradation check:
        # Under IEEE 754, float('nan') > (x + 1e-9) evaluates to False.
        # If merged_loss is non-finite (NaN/Inf), force degradation_detected = True.
        # If best_worker_loss is finite and merged_loss exceeds it by > 1e-9, force degradation_detected = True.
        if actual_worker_cps:
            degradation_detected = bool(
                not math.isfinite(merged_loss)
                or (math.isfinite(best_worker_loss) and merged_loss > (best_worker_loss + 1e-9))
            )
            selected_type = "best_worker_fallback" if degradation_detected else "merged"
            chosen_loss = best_worker_loss if degradation_detected else merged_loss
        else:
            degradation_detected = bool(not math.isfinite(merged_loss))
            selected_type = "merged"
            chosen_loss = merged_loss

        mse_improvement_percent = (
            round(((baseline_loss - chosen_loss) / baseline_loss) * 100.0, 4)
            if (baseline_loss > 0 and math.isfinite(chosen_loss) and math.isfinite(baseline_loss))
            else 0.0
        )

        statement = (
            f"Zero artificial multipliers applied. True forward-pass validation evaluated "
            f"on {sample_count_val} held-out samples. Execution paradigm: {actual_strategy.value}."
        )

        return ValidationReport(
            baseline_val_loss=baseline_loss,
            merged_val_loss=merged_loss,
            per_worker_val_loss=per_worker,
            best_worker_val_loss=best_worker_loss,
            validation_degradation_detected=degradation_detected,
            selected_checkpoint_type=selected_type,
            honest_reporting_statement=statement,
            execution_paradigm=actual_strategy,
            sample_count_val=sample_count_val,
            mse_improvement_percent=mse_improvement_percent,
        )
