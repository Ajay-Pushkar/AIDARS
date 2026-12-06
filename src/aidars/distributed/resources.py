"""Hardware resource profiling for distributed workers.

Collects CPU, RAM, GPU, and VRAM metrics to build the WorkerResourceProfile.
"""

import math
import os
import socket
import time
from typing import Optional, Set

import psutil

from aidars.distributed.models import WorkerResourceProfile

# Try to import pynvml for NVIDIA GPU profiling. If unavailable, GPUs are marked unavailable.
try:
    import pynvml
    _HAS_PYNVML = True
except ImportError:
    _HAS_PYNVML = False


class WorkerResourceMonitor:
    """Collects hardware metrics from the local machine."""

    def __init__(self, worker_id: str, endpoint_url: str, ip_address: str) -> None:
        self.worker_id = worker_id
        self.endpoint_url = endpoint_url
        self.ip_address = ip_address
        self._gpu_initialized = False

        if _HAS_PYNVML:
            try:
                pynvml.nvmlInit()
                self._gpu_initialized = True
            except Exception:
                self._gpu_initialized = False

    def get_profile(
        self, active_workload_count: int = 0, local_cached_hashes: Optional[Set[str]] = None
    ) -> WorkerResourceProfile:
        """Capture a real-time snapshot of the worker's hardware resources."""
        cpu_cores_logical = max(1, int(psutil.cpu_count(logical=True) or os.cpu_count() or 4))
        cpu_cores_physical = max(1, int(psutil.cpu_count(logical=False) or max(1, cpu_cores_logical // 2)))
        cpu_cores = cpu_cores_logical
        cpu_util = psutil.cpu_percent(interval=None)

        try:
            freq = psutil.cpu_freq()
        except Exception:
            freq = None
        raw_freq = getattr(freq, "current", None)
        cpu_freq_mhz = 3000.0
        if raw_freq is not None:
            try:
                freq_val = float(raw_freq)
                if math.isfinite(freq_val) and freq_val >= 100.0:
                    cpu_freq_mhz = freq_val
            except (TypeError, ValueError):
                pass

        mem = psutil.virtual_memory()
        ram_total = mem.total
        ram_avail = mem.available

        gpu_available = False
        gpu_name = None
        gpu_vendor = None
        gpu_compute_capability = None
        gpu_driver_version = None
        vram_total = 0
        vram_avail = 0

        if self._gpu_initialized:
            try:
                # Just query the first GPU for now
                handle = pynvml.nvmlDeviceGetHandleByIndex(0)
                gpu_name = pynvml.nvmlDeviceGetName(handle)
                if isinstance(gpu_name, bytes):
                    gpu_name = gpu_name.decode("utf-8")
                gpu_vendor = "NVIDIA"
                try:
                    major, minor = pynvml.nvmlDeviceGetCudaComputeCapability(handle)
                    gpu_compute_capability = f"{major}.{minor}"
                except Exception:
                    # NVML/driver versions differ; unknown remains unknown.
                    pass
                try:
                    gpu_driver_version = pynvml.nvmlSystemGetDriverVersion()
                    if isinstance(gpu_driver_version, bytes):
                        gpu_driver_version = gpu_driver_version.decode("utf-8")
                except Exception:
                    pass
                
                info = pynvml.nvmlDeviceGetMemoryInfo(handle)
                vram_total = info.total
                vram_avail = info.free
                gpu_available = True
            except Exception:
                # Fallback if GPU querying fails
                pass

        return WorkerResourceProfile(
            worker_id=self.worker_id,
            endpoint_url=self.endpoint_url,
            ip_address=self.ip_address,
            cpu_cores_total=cpu_cores,
            cpu_cores_logical=cpu_cores_logical,
            cpu_cores_physical=cpu_cores_physical,
            cpu_freq_mhz=cpu_freq_mhz,
            cpu_utilization_percent=cpu_util,
            ram_total_bytes=ram_total,
            ram_available_bytes=ram_avail,
            gpu_available=gpu_available,
            gpu_device_name=gpu_name,
            gpu_vendor=gpu_vendor,
            gpu_model=gpu_name,
            gpu_compute_capability=gpu_compute_capability,
            gpu_driver_version=gpu_driver_version,
            vram_total_bytes=vram_total,
            vram_available_bytes=vram_avail,
            active_workload_count=active_workload_count,
            local_cached_hashes=local_cached_hashes or set(),
            timestamp_utc=time.time(),
        )

    def shutdown(self) -> None:
        """Clean up resources."""
        if self._gpu_initialized:
            try:
                pynvml.nvmlShutdown()
            except Exception:
                pass
