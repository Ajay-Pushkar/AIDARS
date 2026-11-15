"""M23: Kohya (sd-scripts) LoRA / DreamBooth Training Adapter.

Wraps accelerate launch / torchrun for train_network.py:
- Auto-detects physical LAN subnet interface (GLOO_SOCKET_IFNAME, NCCL_SOCKET_IFNAME, TP_SOCKET_IFNAME).
- Injects PowerWeightedDistributedSampler metadata so heterogeneous GPUs/CPUs train in lockstep.
- Auto-enables --lowram, --gradient_checkpointing, and --cache_latents_to_disk on low-RAM (<3.5GB) workers.
- Propagates AIDAR_LOW_RAM_MODE="1", AIDAR_OPTIMAL_THREADS, AIDAR_THROUGHPUT_SCORE, and sharding bounds.
"""
from __future__ import annotations

import json
import logging
import os
import uuid
from typing import Any, Dict, List, Optional, Sequence

from aidars.adapters.base import ApplicationAdapter
from aidars.adapters.ml_training.lifecycle import DistributionStrategy
from aidars.adapters.pytorch_ddp.adapter import detect_lan_network_interface
from aidars.distributed.models import (
    ExecutionSpec,
    OutputVerificationPolicy,
    WorkloadSpec,
)
from aidars.distributed.placement import compute_worker_throughput_score

logger = logging.getLogger(__name__)


class KohyaAdapter(ApplicationAdapter):
    """Dedicated integration adapter for Kohya sd-scripts LoRA/DreamBooth training."""

    def __init__(self, asset_manager: Optional[Any] = None) -> None:
        self.asset_manager = asset_manager

    def validate(self, request: dict) -> bool:
        if (
            "pretrained_model_name_or_path" not in request
            and "train_data_dir" not in request
            and "dataset_config" not in request
        ):
            return False
        return True

    def evaluate_request(
        self,
        request: dict,
        active_workers: Optional[Sequence[Any]] = None,
    ) -> List[WorkloadSpec]:
        """Generate rank-specific WorkloadSpecs for multi-PC Kohya training."""
        workers = list(active_workers or request.get("active_workers") or [None])
        num_workers = len(workers)
        job_id = f"kohya-lora-{uuid.uuid4().hex[:12]}"
        master_addr = request.get("master_addr", "127.0.0.1")
        master_port = int(request.get("master_port", 29500))
        lan_ifname = detect_lan_network_interface(master_addr) or ""
        launcher = str(request.get("launcher", "accelerate")).lower()

        scores = [4.0] * num_workers
        for i, w in enumerate(workers):
            if w and hasattr(w, "resource_profile") and w.resource_profile:
                scores[i] = compute_worker_throughput_score(
                    w.resource_profile,
                    requires_gpu=request.get("requires_gpu", True),
                )

        total_score = sum(scores) or float(num_workers)
        shares = [s / total_score for s in scores]

        specs = []
        curr = 0.0
        for rank, (w, s, share) in enumerate(zip(workers, scores, shares)):
            start_r = curr
            end_r = 1.0 if rank == num_workers - 1 else round(curr + share, 4)
            curr = end_r

            wid = getattr(w, "worker_id", f"worker-{rank}") if w else f"worker-{rank}"
            free_ram_gb = 8.0
            optimal_threads = 4
            if w and hasattr(w, "resource_profile") and w.resource_profile:
                prof = w.resource_profile
                free_ram_gb = float(getattr(prof, "ram_available_bytes", 0) or 0) / (1024**3)
                cpus = getattr(prof, "cpu_cores_logical", 0) or 4
                optimal_threads = max(1, cpus - 2) if cpus >= 8 else max(1, cpus - 1)

            low_ram = free_ram_gb < 3.5

            spec = WorkloadSpec(
                workload_id=f"{job_id}-rank-{rank}",
                job_id=job_id,
                task_type="kohya_training",
                requires_gpu=bool(request.get("requires_gpu", True)),
                min_cpu_cores=optimal_threads,
                min_ram_bytes=int(3.5 * 1024**3) if low_ram else int(8.0 * 1024**3),
                pinned_worker_id=wid if wid != f"worker-{rank}" else None,
                estimated_duration_seconds=float(request.get("max_train_epochs", 10)) * 60.0,
                parameters={
                    "platform": "kohya",
                    "execution_paradigm": DistributionStrategy.DATA_PARALLEL.value,
                    "worker_id": wid,
                    "rank": rank,
                    "world_size": num_workers,
                    "master_addr": master_addr,
                    "master_port": master_port,
                    "gloo_socket_ifname": lan_ifname,
                    "nccl_socket_ifname": lan_ifname,
                    "tp_socket_ifname": lan_ifname,
                    "throughput_score": s,
                    "all_throughput_scores": scores,
                    "sample_share": share,
                    "start_ratio": start_r,
                    "end_ratio": end_r,
                    "optimal_threads": optimal_threads,
                    "launcher": launcher,
                    "pretrained_model": request.get("pretrained_model_name_or_path", "runwayml/stable-diffusion-v1-5"),
                    "train_data_dir": request.get("train_data_dir", "inputs/train_data"),
                    "output_dir": request.get("output_dir", "outputs"),
                    "output_name": request.get("output_name"),
                    "dataset_config": request.get("dataset_config"),
                    "max_train_epochs": int(request.get("max_train_epochs", 10)),
                    "max_train_steps": request.get("max_train_steps"),
                    "network_module": request.get("network_module", "networks.lora"),
                    "network_dim": int(request.get("network_dim", 32)),
                    "network_alpha": request.get("network_alpha"),
                    "learning_rate": request.get("learning_rate"),
                    "resolution": request.get("resolution"),
                    "train_batch_size": request.get("train_batch_size"),
                    "save_every_n_epochs": request.get("save_every_n_epochs"),
                    "low_ram_mode": low_ram,
                    "lowram": True if low_ram else bool(request.get("lowram", False)),
                    "gradient_checkpointing": True if low_ram else bool(request.get("gradient_checkpointing", False)),
                    "cache_latents_to_disk": True if low_ram else bool(request.get("cache_latents_to_disk", False)),
                    "mixed_precision": "fp16" if low_ram else request.get("mixed_precision", "no"),
                    "extra_args": request.get("extra_args", []),
                },
            )
            spec.execution_spec = self.build_execution_spec(spec)
            specs.append(spec)

        return specs

    def build_execution_spec(self, workload: WorkloadSpec) -> ExecutionSpec:
        """Construct the launch command, arguments, and environment variables."""
        p = workload.parameters or {}
        launcher = str(p.get("launcher", "accelerate")).lower()
        rank = int(p.get("rank", 0))
        world_size = int(p.get("world_size", 1))
        master_addr = str(p.get("master_addr", "127.0.0.1"))
        master_port = int(p.get("master_port", 29500))
        optimal_threads = int(p.get("optimal_threads", 4))
        mixed_prec = str(p.get("mixed_precision", "no"))

        # Base train_network.py script arguments
        train_args = [
            "train_network.py",
            f"--pretrained_model_name_or_path={p.get('pretrained_model')}",
            f"--train_data_dir={p.get('train_data_dir')}",
            f"--output_dir={p.get('output_dir')}",
            f"--max_train_epochs={p.get('max_train_epochs')}",
            f"--network_module={p.get('network_module', 'networks.lora')}",
            f"--network_dim={p.get('network_dim')}",
        ]

        if p.get("output_name"):
            train_args.append(f"--output_name={p.get('output_name')}")
        if p.get("dataset_config"):
            train_args.append(f"--dataset_config={p.get('dataset_config')}")
        if p.get("max_train_steps"):
            train_args.append(f"--max_train_steps={p.get('max_train_steps')}")
        if p.get("network_alpha"):
            train_args.append(f"--network_alpha={p.get('network_alpha')}")
        if p.get("learning_rate"):
            train_args.append(f"--learning_rate={p.get('learning_rate')}")
        if p.get("resolution"):
            train_args.append(f"--resolution={p.get('resolution')}")
        if p.get("train_batch_size"):
            train_args.append(f"--train_batch_size={p.get('train_batch_size')}")
        if p.get("save_every_n_epochs"):
            train_args.append(f"--save_every_n_epochs={p.get('save_every_n_epochs')}")

        # Low-RAM memory optimization flags
        if p.get("lowram"):
            train_args.append("--lowram")
        if p.get("gradient_checkpointing"):
            train_args.append("--gradient_checkpointing")
        if p.get("cache_latents_to_disk"):
            train_args.append("--cache_latents_to_disk")
        if mixed_prec and mixed_prec != "no":
            train_args.append(f"--mixed_precision={mixed_prec}")

        # Extra arbitrary user arguments
        extra = p.get("extra_args") or []
        if isinstance(extra, list):
            train_args.extend(extra)
        elif isinstance(extra, dict):
            for k, v in extra.items():
                train_args.append(f"--{k}={v}" if v is not True else f"--{k}")

        # Launcher command wrapping
        if launcher == "torchrun":
            command = "torchrun"
            launcher_args = [
                f"--nnodes={world_size}",
                f"--node_rank={rank}",
                f"--master_addr={master_addr}",
                f"--master_port={master_port}",
                "--nproc_per_node=1",
            ]
            full_args = launcher_args + train_args
        elif launcher == "python":
            command = "python"
            full_args = train_args
        else:
            # Default: accelerate launch wrapper
            command = "accelerate"
            launcher_args = [
                "launch",
                f"--num_machines={world_size}",
                f"--machine_rank={rank}",
                f"--main_process_ip={master_addr}",
                f"--main_process_port={master_port}",
                f"--num_processes={world_size}",
                f"--num_cpu_threads_per_process={optimal_threads}",
            ]
            if mixed_prec and mixed_prec != "no":
                launcher_args.append(f"--mixed_precision={mixed_prec}")
            full_args = launcher_args + train_args

        all_scores = p.get("all_throughput_scores") or [float(p.get("throughput_score", 4.0))]
        env = {
            "AIDAR_ADAPTER": "kohya",
            "AIDAR_EXECUTION_PARADIGM": str(p.get("execution_paradigm", DistributionStrategy.DATA_PARALLEL.value)),
            "AIDAR_PARAMS_JSON": json.dumps(p),
            "RANK": str(rank),
            "LOCAL_RANK": "0",
            "WORLD_SIZE": str(world_size),
            "MASTER_ADDR": str(master_addr),
            "MASTER_PORT": str(master_port),
            "GLOO_SOCKET_IFNAME": str(p.get("gloo_socket_ifname", "")),
            "NCCL_SOCKET_IFNAME": str(p.get("nccl_socket_ifname", "")),
            "TP_SOCKET_IFNAME": str(p.get("tp_socket_ifname", "")),
            "AIDAR_SHARD_START_RATIO": str(p.get("start_ratio", 0.0)),
            "AIDAR_SHARD_END_RATIO": str(p.get("end_ratio", 1.0)),
            "AIDAR_THROUGHPUT_SCORE": str(p.get("throughput_score", 4.0)),
            "AIDAR_ALL_THROUGHPUT_SCORES": ",".join(str(s) for s in all_scores),
            "AIDAR_SAMPLE_SHARE": str(p.get("sample_share", 1.0)),
            "AIDAR_LOW_RAM_MODE": "1" if p.get("low_ram_mode") else "0",
            "AIDAR_OPTIMAL_THREADS": str(optimal_threads),
            "OMP_NUM_THREADS": str(optimal_threads),
            "MKL_NUM_THREADS": str(optimal_threads),
            "PYTHONPATH": f".{os.pathsep}{os.environ.get('PYTHONPATH', '')}".rstrip(os.pathsep),
        }

        timeout = workload.estimated_duration_seconds * 3.0 if workload.estimated_duration_seconds and workload.estimated_duration_seconds > 0 else 1800.0
        return ExecutionSpec(command=command, args=full_args, env=env, timeout_seconds=timeout)

    def describe_expected_outputs(self, workload: WorkloadSpec) -> OutputVerificationPolicy:
        """Kohya LoRA training outputs a single merged checkpoint model file."""
        return OutputVerificationPolicy(expected_output_count=1)
