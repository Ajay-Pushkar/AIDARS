"""Comprehensive unit tests for R2–R4 Distributed Hardening (Fixes #1–#12)."""
from __future__ import annotations

import asyncio
import glob as py_glob
import hashlib
import json
import math
import os
import shutil
import stat
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Dict, List, Optional, Tuple
from unittest import mock
from urllib.parse import unquote

import httpx
import psutil
import pytest

from aidars.cache.lock import ProcessLock
from aidars.distributed.artifact import ArtifactLifecycleState, ArtifactRegistry
from aidars.distributed.attempt import AttemptRegistry, AttemptStatus
from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.distributed.coordinator import CoordinatorService
from aidars.distributed.execution import ExecutionManager
from aidars.distributed.job_registry import CompletionPolicy, JobRegistry
from aidars.distributed.models import (
    ExecutionGroup,
    ExecutionShape,
    ExecutionSpec,
    ExecutionState,
    ExecutionStatus,
    FailureCategory,
    PlacementDecision,
    RuntimeExecutionContext,
    TransferResult,
    WorkerInfo,
    WorkerCapabilities,
    WorkerResourceProfile,
    WorkerStatus,
    WorkloadExecutionResult,
    WorkloadSpec,
)
from aidars.distributed.placement import PlacementEngine, compute_worker_throughput_score
from aidars.distributed.registry import WorkerRegistry
from aidars.distributed.resources import WorkerResourceMonitor
from aidars.distributed.runtime import (
    GenericSubprocessRuntime,
    RuntimeAdapter,
    _resolve_ffmpeg_executable,
    resolve_executable_path,
)
from aidars.distributed.singleflight import SingleFlight
from aidars.distributed.worker import DistributedWorker
from aidars.distributed.workload import WorkloadOrchestrator
from aidars.distributed.workload_registry import WorkloadRegistry, WorkloadState


# ============================================================================
# Shared Helpers (zero hardcoded pc-a/pc-b worker IDs)
# ============================================================================

def _make_profile(
    worker_id: str,
    *,
    cpu_cores: int = 8,
    cpu_freq_mhz: float = 3000.0,
    ram_total_gb: float = 16.0,
    ram_avail_gb: float = 12.0,
    gpu_available: bool = False,
    vram_total_gb: float = 0.0,
    vram_avail_gb: float = 0.0,
    status: WorkerStatus = WorkerStatus.ACTIVE,
    can_execute_workloads: bool = True,
    active_workload_count: int = 0,
    local_cached_hashes: Optional[set[str]] = None,
) -> WorkerResourceProfile:
    return WorkerResourceProfile(
        worker_id=worker_id,
        endpoint_url=f"http://{worker_id}:8000",
        ip_address="127.0.0.1",
        cpu_cores_total=cpu_cores,
        cpu_cores_logical=cpu_cores,
        cpu_cores_physical=max(1, cpu_cores // 2),
        cpu_freq_mhz=cpu_freq_mhz,
        cpu_utilization_percent=5.0,
        ram_total_bytes=int(ram_total_gb * (1024 ** 3)),
        ram_available_bytes=int(ram_avail_gb * (1024 ** 3)),
        gpu_available=gpu_available,
        gpu_device_name="SimGPU" if gpu_available else None,
        vram_total_bytes=int(vram_total_gb * (1024 ** 3)),
        vram_available_bytes=int(vram_avail_gb * (1024 ** 3)),
        status=status,
        can_execute_workloads=can_execute_workloads,
        active_workload_count=active_workload_count,
        local_cached_hashes=local_cached_hashes or set(),
        timestamp_utc=time.time(),
    )


def _make_worker_info(
    worker_id: str,
    *,
    cpu_cores: int = 8,
    ram_gb: float = 16.0,
    gpu_available: bool = False,
    vram_gb: float = 0.0,
    status: WorkerStatus = WorkerStatus.ACTIVE,
    can_execute_workloads: bool = True,
    inventory_hashes: Optional[set[str]] = None,
    capabilities: Optional[list[str]] = None,
) -> WorkerInfo:
    profile = _make_profile(
        worker_id,
        cpu_cores=cpu_cores,
        ram_total_gb=ram_gb,
        ram_avail_gb=ram_gb,
        gpu_available=gpu_available,
        vram_total_gb=vram_gb,
        vram_avail_gb=vram_gb,
        status=status,
        can_execute_workloads=can_execute_workloads,
        local_cached_hashes=inventory_hashes,
    )
    return WorkerInfo(
        worker_id=worker_id,
        endpoint_url=f"http://{worker_id}:8000",
        ip_address="127.0.0.1",
        port=8000,
        hostname=worker_id,
        status=status,
        capacity_bytes=100 * (1024 ** 3),
        used_bytes=0,
        capabilities=WorkerCapabilities(extra={"capabilities": capabilities or []}),
        inventory_hashes=inventory_hashes or set(),
        last_heartbeat_utc=time.time(),
        resource_profile=profile,
        can_execute_workloads=can_execute_workloads,
    )


def _make_orchestrator(
    workers: List[WorkerInfo],
    mock_handler=None,
    max_attempts: int = 3,
    execution_poll_interval_seconds: float = 0.05,
):
    registry = WorkerRegistry()
    for w in workers:
        registry.register_worker(w)
    workload_registry = WorkloadRegistry()
    attempt_registry = AttemptRegistry()
    job_registry = JobRegistry(workload_registry)
    artifact_registry = ArtifactRegistry()
    orchestrator = WorkloadOrchestrator(
        registry=registry,
        workload_registry=workload_registry,
        attempt_registry=attempt_registry,
        job_registry=job_registry,
        artifact_registry=artifact_registry,
        max_attempts=max_attempts,
        execution_poll_interval_seconds=execution_poll_interval_seconds,
    )
    if mock_handler is not None:
        orchestrator.http_client = httpx.AsyncClient(transport=httpx.MockTransport(mock_handler))
    return orchestrator, registry, workload_registry, job_registry, attempt_registry, artifact_registry


# ============================================================================
# Fix #1 — CPU & GPU Telemetry Hardening
# ============================================================================

def test_fix1_resource_monitor_reports_cpu_freq_and_gpu_capability(monkeypatch):
    import aidars.distributed.resources as resources

    fake_nvml = SimpleNamespace(
        nvmlInit=lambda: None,
        nvmlDeviceGetHandleByIndex=lambda idx: "gpu0",
        nvmlDeviceGetName=lambda h: b"Test GPU",
        nvmlDeviceGetCudaComputeCapability=lambda h: (8, 9),
        nvmlSystemGetDriverVersion=lambda: b"550.54",
        nvmlDeviceGetMemoryInfo=lambda h: SimpleNamespace(total=12 * 1024**3, free=10 * 1024**3),
    )
    monkeypatch.setattr(resources, "_HAS_PYNVML", True)
    monkeypatch.setattr(resources, "pynvml", fake_nvml, raising=False)
    monkeypatch.setattr(
        resources.psutil,
        "cpu_count",
        lambda logical=True: 16 if logical else 8,
    )
    monkeypatch.setattr(resources.psutil, "cpu_percent", lambda interval=None: 15.0)
    monkeypatch.setattr(resources.psutil, "cpu_freq", lambda: SimpleNamespace(current=4250.0))
    monkeypatch.setattr(
        resources.psutil,
        "virtual_memory",
        lambda: SimpleNamespace(total=32 * 1024**3, available=24 * 1024**3),
    )

    profile = WorkerResourceMonitor("node-01", "http://node-01:8000", "127.0.0.1").get_profile()
    assert profile.cpu_cores_logical == 16
    assert profile.cpu_cores_physical == 8
    assert profile.cpu_freq_mhz == 4250.0
    assert profile.has_gpu is True
    assert profile.gpu_compute_capability == "8.9"
    assert profile.gpu_driver_version == "550.54"


@pytest.mark.parametrize(
    "cpu_freq_fn",
    [
        lambda: (_ for _ in ()).throw(RuntimeError("freq unsupported")),
        lambda: None,
        lambda: SimpleNamespace(current=0.0),
        lambda: SimpleNamespace(current=50.0),  # below ge=100.0
        lambda: SimpleNamespace(current=float("nan")),
        lambda: SimpleNamespace(current=float("inf")),
    ],
)
def test_fix1_resource_monitor_cpu_freq_fallbacks_to_3000(monkeypatch, cpu_freq_fn):
    import aidars.distributed.resources as resources

    monkeypatch.setattr(resources, "_HAS_PYNVML", False)
    monkeypatch.setattr(resources.psutil, "cpu_count", lambda logical=True: 8 if logical else 4)
    monkeypatch.setattr(resources.psutil, "cpu_percent", lambda interval=None: 5.0)
    monkeypatch.setattr(resources.psutil, "cpu_freq", cpu_freq_fn)
    monkeypatch.setattr(
        resources.psutil,
        "virtual_memory",
        lambda: SimpleNamespace(total=16 * 1024**3, available=12 * 1024**3),
    )

    profile = WorkerResourceMonitor("node-02", "http://node-02:8000", "127.0.0.1").get_profile()
    assert profile.cpu_freq_mhz == 3000.0


# ============================================================================
# Fix #2 — compute_worker_throughput_score & m_w Clamping
# ============================================================================

def test_fix2_compute_worker_throughput_score_formula_and_clamps():
    # Low-CPU, low-freq, low-RAM, no-GPU node
    low = _make_profile(
        "node-low",
        cpu_cores=2,        # < 8 -> render_threads = max(1, 2-1) = 1.0
        cpu_freq_mhz=500.0, # 500/3000=0.167 -> clamped to 0.6
        ram_avail_gb=2.0,   # < 3.0 -> ram_factor = 0.75
        gpu_available=False,
    )
    # 1.0 * 0.6 * 0.75 = 0.45 -> floored at 1.0
    assert compute_worker_throughput_score(low) == pytest.approx(1.0)

    # High-CPU, high-freq, high-RAM, GPU node
    high = _make_profile(
        "node-high",
        cpu_cores=16,        # >= 8 -> render_threads = 14.0
        cpu_freq_mhz=6000.0, # 6000/3000=2.0 -> clamped to 1.8
        ram_avail_gb=32.0,   # 1.0 + min(0.25, 0.64) = 1.25
        gpu_available=True,
        vram_avail_gb=8.0,   # gpu_bonus = 8.0 + 8*1.5 = 20.0
    )
    expected = (14.0 * 1.8 * 1.25) + (8.0 + 8.0 * 1.5)
    assert compute_worker_throughput_score(high) == pytest.approx(expected)


def test_fix2_compute_worker_throughput_score_fallback_cpus_uses_gb():
    duck = SimpleNamespace(
        cpu_cores_logical=0,
        cpu_cores_total=0,
        ram_total_bytes=16 * (1024 ** 3),
        ram_available_bytes=16 * (1024 ** 3),
        cpu_freq_mhz=3000.0,
        vram_available_bytes=0,
        has_gpu=False,
        gpu_available=False,
    )
    # 16 GB * 0.85 = 13.6 -> round = 14 (>= 8 -> render_threads = 12)
    # ram_factor = 1.0 + min(0.25, 16 * 0.02) = 1.25 -> 12 * 1.0 * 1.25 = 15.0
    assert compute_worker_throughput_score(duck) == pytest.approx(15.0)


def test_fix2_placement_engine_clamps_m_w_between_0_and_2():
    engine = PlacementEngine()
    p = _make_profile("node-ram", ram_total_gb=128.0, ram_avail_gb=128.0)
    spec = WorkloadSpec(
        workload_id="w-mw",
        task_type="custom",
        min_cpu_cores=1,
        min_ram_bytes=1024,  # 128 GB / 1024 B >> 2.0
    )
    decision = engine.evaluate(spec, [p])
    assert decision is not None
    assert 0.0 <= decision.score_breakdown["memory"] <= 2.0
    assert decision.score_breakdown["memory"] == pytest.approx(2.0)


# ============================================================================
# Fix #3 — Sandbox Permissions & cleanup_sandbox
# ============================================================================

def test_fix3_cleanup_sandbox_removes_nested_readonly_tree(tmp_path: Path):
    cas = LocalCASAdapter(cas_dir=str(tmp_path / "cas"))
    mgr = ExecutionManager(cas, str(tmp_path / "workloads"))

    sandbox = tmp_path / "workloads" / "ro-sandbox"
    nested = sandbox / "sub" / "deep"
    nested.mkdir(parents=True)
    ro_file = nested / "locked.txt"
    ro_file.write_text("immutable", encoding="utf-8")
    os.chmod(ro_file, stat.S_IREAD)
    if os.name != "nt":
        os.chmod(nested, stat.S_IRUSR | stat.S_IXUSR)

    mgr.cleanup_sandbox(str(sandbox))
    assert not sandbox.exists()


@pytest.mark.asyncio
async def test_fix3_execute_workload_staging_permissions_and_cleanup(tmp_path: Path):
    cas = LocalCASAdapter(cas_dir=str(tmp_path / "cas"))
    payload = b"hello-asset"
    src = tmp_path / "asset.bin"
    src.write_bytes(payload)
    h = cas.store_file(str(src))

    observed_modes: list[int] = []

    class InspectingRuntime(RuntimeAdapter):
        async def execute(self, spec: WorkloadSpec, workdir: str) -> Tuple[bool, Optional[str], Optional[str]]:
            staged = Path(workdir) / "inputs" / h
            observed_modes.append(os.stat(staged).st_mode)
            return True, "ok", None

        async def checkpoint(self) -> None:
            pass

        async def cancel(self) -> None:
            pass

    mgr = ExecutionManager(cas, str(tmp_path / "workloads"))
    spec = WorkloadSpec(workload_id="w-perm", task_type="test", input_asset_hashes={h})
    res = await mgr.execute_workload(spec, "node-a", InspectingRuntime())
    assert res.success is True
    assert len(observed_modes) == 1
    if os.name == "nt":
        assert observed_modes[0] & stat.S_IWRITE
    else:
        assert stat.S_IMODE(observed_modes[0]) == 0o444
    assert not (tmp_path / "workloads" / "w-perm").exists()


# ============================================================================
# Fix #4 — Process-Tree Kill on Cancel, Timeout & CancelledError
# ============================================================================

def _spawn_tree_script(pid_file: Path) -> str:
    return (
        "import subprocess, sys, time, pathlib; "
        f"pf = pathlib.Path({repr(str(pid_file))}); "
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
        "pf.write_text(str(child.pid), encoding='utf-8'); "
        "time.sleep(60)"
    )


async def _wait_for_pid_file(pid_file: Path, timeout: float = 5.0) -> int:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pid_file.exists():
            txt = pid_file.read_text(encoding="utf-8").strip()
            if txt.isdigit():
                return int(txt)
        await asyncio.sleep(0.05)
    raise AssertionError(f"Grandchild PID file {pid_file} was not written in time")


async def _wait_pid_dead(pid: int, timeout: float = 3.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if not psutil.pid_exists(pid):
            return True
        await asyncio.sleep(0.05)
    return not psutil.pid_exists(pid)


@pytest.mark.asyncio
async def test_fix4_cancel_kills_process_tree_and_single_taskkill(tmp_path: Path, monkeypatch):
    pid_file = tmp_path / "grandchild.pid"
    runtime = GenericSubprocessRuntime()
    spec = WorkloadSpec(
        workload_id="w-tree-cancel",
        task_type="test",
        execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", _spawn_tree_script(pid_file)]),
    )

    taskkill_calls = 0
    real_run = subprocess.run

    def counting_run(cmd, *args, **kwargs):
        nonlocal taskkill_calls
        if isinstance(cmd, (list, tuple)) and cmd and str(cmd[0]).lower() == "taskkill":
            taskkill_calls += 1
        return real_run(cmd, *args, **kwargs)

    if os.name == "nt":
        monkeypatch.setattr(subprocess, "run", counting_run)

    run_task = asyncio.create_task(runtime.execute(spec, str(tmp_path)))
    try:
        grandchild_pid = await _wait_for_pid_file(pid_file)
        assert psutil.pid_exists(grandchild_pid)

        await runtime.cancel()
        success, _, _ = await run_task
        assert success is False
        assert await _wait_pid_dead(grandchild_pid)
        if os.name == "nt":
            assert taskkill_calls == 1
    finally:
        if not run_task.done():
            run_task.cancel()
            await asyncio.gather(run_task, return_exceptions=True)


@pytest.mark.asyncio
async def test_fix4_timeout_kills_process_tree(tmp_path: Path):
    cas = LocalCASAdapter(cas_dir=str(tmp_path / "cas"))
    mgr = ExecutionManager(cas, str(tmp_path / "workloads"))
    pid_file = tmp_path / "timeout_gc.pid"
    spec = WorkloadSpec(
        workload_id="w-tree-timeout",
        task_type="test",
        execution_spec=ExecutionSpec(
            executable=sys.executable,
            args=["-c", _spawn_tree_script(pid_file)],
            timeout_seconds=0.35,
        ),
    )

    runtime = GenericSubprocessRuntime()
    exec_task = asyncio.create_task(mgr.execute_workload(spec, "node-a", runtime))
    grandchild_pid = await _wait_for_pid_file(pid_file)
    assert psutil.pid_exists(grandchild_pid)

    result = await exec_task
    assert result.success is False
    assert result.failure_category == FailureCategory.EXECUTION_TIMEOUT
    assert await _wait_pid_dead(grandchild_pid)


@pytest.mark.asyncio
async def test_fix4_direct_cancelled_error_cleans_process_tree(tmp_path: Path):
    pid_file = tmp_path / "cancel_err_gc.pid"
    runtime = GenericSubprocessRuntime()
    spec = WorkloadSpec(
        workload_id="w-tree-cancelled-err",
        task_type="test",
        execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", _spawn_tree_script(pid_file)]),
    )

    run_task = asyncio.create_task(runtime.execute(spec, str(tmp_path)))
    grandchild_pid = await _wait_for_pid_file(pid_file)
    assert psutil.pid_exists(grandchild_pid)

    run_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run_task

    assert await _wait_pid_dead(grandchild_pid)


# ============================================================================
# Fix #5 — resolve_executable_path & _execute() Routing
# ============================================================================

def test_fix5_resolve_executable_path_discovery_chain(tmp_path: Path, monkeypatch):
    # 1. Python resolution -> sys.executable for bare names, preserves explicit existing path
    assert resolve_executable_path("python") == sys.executable
    assert resolve_executable_path("python3") == sys.executable
    assert resolve_executable_path("python.exe") == sys.executable

    explicit_py = tmp_path / "python.exe"
    explicit_py.write_text("", encoding="utf-8")
    assert resolve_executable_path(str(explicit_py)) == str(explicit_py)

    # 2. AIDAR_BLENDER_EXECUTABLE env override
    fake_blender = tmp_path / "blender.exe"
    fake_blender.write_text("", encoding="utf-8")
    monkeypatch.setenv("AIDAR_BLENDER_EXECUTABLE", str(fake_blender))
    assert resolve_executable_path("blender") == str(fake_blender)
    monkeypatch.delenv("AIDAR_BLENDER_EXECUTABLE", raising=False)

    # 3. AIDAR_FFMPEG_EXECUTABLE env override
    fake_ffmpeg = tmp_path / "ffmpeg.exe"
    fake_ffmpeg.write_text("", encoding="utf-8")
    monkeypatch.setenv("AIDAR_FFMPEG_EXECUTABLE", str(fake_ffmpeg))
    assert resolve_executable_path("ffmpeg") == str(fake_ffmpeg)
    monkeypatch.delenv("AIDAR_FFMPEG_EXECUTABLE", raising=False)

    # 4. shutil.which fallback
    monkeypatch.setattr(shutil, "which", lambda exe: str(fake_blender) if "blender" in exe else None)
    assert resolve_executable_path("blender") == str(fake_blender)

    # 5. Empty LOCALAPPDATA does not generate relative WinGet glob in _resolve_ffmpeg_executable
    monkeypatch.setattr(shutil, "which", lambda exe: None)
    monkeypatch.setenv("LOCALAPPDATA", "")
    seen_patterns: list[str] = []
    monkeypatch.setattr(py_glob, "glob", lambda p, recursive=False: seen_patterns.append(p) or [])
    _resolve_ffmpeg_executable("ffmpeg")
    assert all(not p.startswith("Microsoft") for p in seen_patterns)

    # 6. Mocked Program Files / WinGet glob for blender
    if os.name == "nt":
        winget_blender = str(tmp_path / "WinGet" / "blender.exe")
        monkeypatch.setenv("LOCALAPPDATA", str(tmp_path))

        def fake_glob(pattern, recursive=False):
            if "WinGet" in pattern:
                return [winget_blender]
            return []

        monkeypatch.setattr(py_glob, "glob", fake_glob)
        monkeypatch.setattr(os.path, "exists", lambda p: False)
        assert resolve_executable_path("blender") == winget_blender


@pytest.mark.asyncio
async def test_fix5_execute_routes_through_resolve_executable_path(tmp_path: Path, monkeypatch):
    import aidars.distributed.runtime as runtime_mod

    seen: list[str] = []
    real_resolver = runtime_mod.resolve_executable_path

    def spy_resolver(exe: str) -> str:
        seen.append(exe)
        return real_resolver(exe)

    monkeypatch.setattr(runtime_mod, "resolve_executable_path", spy_resolver)

    rt = GenericSubprocessRuntime()
    spec = WorkloadSpec(
        workload_id="w-res-route",
        task_type="test",
        execution_spec=ExecutionSpec(
            executable="python3",
            args=["-c", "import sys; print('ARG_OK')"],
        ),
    )
    ok, out, _ = await rt.execute(spec, str(tmp_path))
    assert ok is True
    assert "ARG_OK" in (out or "")
    assert "python3" in seen


# ============================================================================
# Fix #6 — INVALID_INPUT, .blend/.py Staging Aliases, exit_code + error_message
# ============================================================================

@pytest.mark.asyncio
async def test_fix6_unsafe_workload_id_returns_invalid_input(tmp_path: Path):
    cas = LocalCASAdapter(cas_dir=str(tmp_path / "cas"))
    mgr = ExecutionManager(cas, str(tmp_path / "workloads"))
    spec = WorkloadSpec(workload_id="../escape", task_type="test")
    res = await mgr.execute_workload(spec, "node-a", GenericSubprocessRuntime())
    assert res.success is False
    assert res.failure_category == FailureCategory.INVALID_INPUT


@pytest.mark.asyncio
@pytest.mark.parametrize("force_copy_fallback", [False, True])
async def test_fix6_blend_and_py_aliases_staged_under_both_link_and_copy(
    tmp_path: Path, monkeypatch, force_copy_fallback: bool
):
    cas = LocalCASAdapter(cas_dir=str(tmp_path / f"cas_{force_copy_fallback}"))
    blend_src = tmp_path / "scene.blend"
    blend_src.write_bytes(b"BLENDER_FAKE_SCENE")
    scene_hash = cas.store_file(str(blend_src))

    py_src = tmp_path / "remap.py"
    py_src.write_text("print('remap')", encoding="utf-8")
    script_hash = cas.store_file(str(py_src))

    if force_copy_fallback:
        monkeypatch.setattr(os, "link", lambda s, d: (_ for _ in ()).throw(OSError("cross-device")))

    observed_files: set[str] = set()

    class CheckInputsRuntime(RuntimeAdapter):
        async def execute(self, spec: WorkloadSpec, workdir: str) -> Tuple[bool, Optional[str], Optional[str]]:
            inputs_dir = Path(workdir) / "inputs"
            observed_files.update(p.name for p in inputs_dir.iterdir())
            return True, "ok", None

        async def checkpoint(self) -> None:
            pass

        async def cancel(self) -> None:
            pass

    mgr = ExecutionManager(cas, str(tmp_path / f"workloads_{force_copy_fallback}"))
    spec = WorkloadSpec(
        workload_id="w-aliases",
        task_type="blender",
        input_asset_hashes={scene_hash, script_hash},
        parameters={
            "scene_file_hash": scene_hash.upper(),  # also verify normalized comparison
            "remap_script_hash": script_hash,
        },
    )
    res = await mgr.execute_workload(spec, "node-a", CheckInputsRuntime())
    assert res.success is True
    assert scene_hash in observed_files
    assert f"{scene_hash}.blend" in observed_files
    assert script_hash in observed_files
    assert f"{script_hash}.py" in observed_files


@pytest.mark.asyncio
async def test_fix6_nonzero_exit_populates_exit_code_and_1500_stderr_1000_stdout(tmp_path: Path):
    cas = LocalCASAdapter(cas_dir=str(tmp_path / "cas"))
    mgr = ExecutionManager(cas, str(tmp_path / "workloads"))

    script = (
        "import sys; "
        "sys.stdout.write('OUT_HEAD_' + ('A' * 1500) + '_OUT_TAIL'); "
        "sys.stderr.write('ERR_HEAD_' + ('B' * 2000) + '_ERR_TAIL'); "
        "sys.exit(42)"
    )
    spec = WorkloadSpec(
        workload_id="w-exit42",
        task_type="test",
        execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", script]),
    )
    res = await mgr.execute_workload(spec, "node-a", GenericSubprocessRuntime())
    assert res.success is False
    assert res.exit_code == 42
    assert res.error_message is not None
    assert "exit_code=42" in res.error_message
    assert "_ERR_TAIL" in res.error_message
    assert "ERR_HEAD_" not in res.error_message
    assert "_OUT_TAIL" in res.error_message
    assert "OUT_HEAD_" not in res.error_message


# ============================================================================
# Fix #7 — ProcessLock Non-Blocking Windows Lock
# ============================================================================

def test_fix7_process_lock_default_timeout_and_nonblocking_contention(tmp_path: Path):
    lock_path = tmp_path / "quota.lock"
    assert ProcessLock(lock_path).timeout_seconds == 60.0

    ready_file = tmp_path / "locked.flag"
    release_file = tmp_path / "release.flag"
    holder_script = tmp_path / "holder.py"
    holder_script.write_text(
        "import pathlib, time\n"
        "from aidars.cache.lock import ProcessLock\n"
        f"lp = pathlib.Path({repr(str(lock_path))})\n"
        f"rf = pathlib.Path({repr(str(ready_file))})\n"
        f"rel = pathlib.Path({repr(str(release_file))})\n"
        "with ProcessLock(lp, timeout_seconds=5.0):\n"
        "    rf.write_text('1', encoding='utf-8')\n"
        "    deadline = time.time() + 10.0\n"
        "    while not rel.exists() and time.time() < deadline:\n"
        "        time.sleep(0.05)\n",
        encoding="utf-8",
    )
    env = os.environ.copy()
    env["PYTHONPATH"] = str(Path("src").resolve())
    holder = subprocess.Popen([sys.executable, str(holder_script)], env=env)
    try:
        deadline = time.time() + 5.0
        while not ready_file.exists() and time.time() < deadline:
            time.sleep(0.05)
        assert ready_file.exists()

        t0 = time.time()
        with pytest.raises(TimeoutError):
            with ProcessLock(lock_path, timeout_seconds=0.3):
                pass
        elapsed = time.time() - t0
        assert elapsed < 2.0  # proves LK_NBLCK did not block 10s

        release_file.write_text("go", encoding="utf-8")
        holder.wait(timeout=5.0)

        with ProcessLock(lock_path, timeout_seconds=1.0):
            pass
    finally:
        release_file.write_text("go", encoding="utf-8")
        holder.wait(timeout=5.0)


# ============================================================================
# Fix #8 — Busy-Worker Health Protection & drain_worker
# ============================================================================

@pytest.mark.asyncio
async def test_fix8_health_loop_does_not_drain_worker_with_running_attempts():
    coord = CoordinatorService(eviction_interval_seconds=0.02)
    w = _make_worker_info("node-busy")
    coord.registry.register_worker(w)

    spec = WorkloadSpec(workload_id="w-busy-1", task_type="blender")
    coord.workload_registry.add_workload(spec)
    att = coord.attempt_registry.create_attempt("w-busy-1", worker_id="node-busy")
    coord.attempt_registry.mark_assigned(att.attempt_id, "node-busy")
    coord.attempt_registry.mark_running(att.attempt_id)

    # Seed M7 memory with OVERLOADED / high failure rate
    coord.m7_memory.ingest_worker_metrics(
        "node-busy", cpu_ratio=0.02, ram_ratio=0.02, latency=50.0, failed=True
    )
    assert coord.m7_memory.workers["node-busy"].failure_rate_ema.value > 0.5

    await coord.start()
    try:
        await asyncio.sleep(0.08)
        assert coord.registry.get_worker("node-busy").status == WorkerStatus.ACTIVE
    finally:
        await coord.stop()


@pytest.mark.asyncio
async def test_fix8_drain_worker_preserves_executing_unless_offline():
    checkpointed: list[str] = []

    async def handler(request: httpx.Request):
        checkpointed.append(str(request.url))
        return httpx.Response(200, json={"status": "ok"})

    w = _make_worker_info("node-drain", status=WorkerStatus.DRAINING)
    orchestrator, registry, workload_registry, _, _, _ = _make_orchestrator([w], mock_handler=handler)

    dec = PlacementDecision(
        workload_id="w-placed",
        selected_worker_id="node-drain",
        placement_score=1.0,
        score_breakdown={"compute": 1.0},
        missing_assets_on_worker=set(),
        execution_tier="lan",
    )
    workload_registry.add_workload(WorkloadSpec(workload_id="w-placed", task_type="test"))
    workload_registry.set_placement("w-placed", dec)
    workload_registry.update_state("w-placed", WorkloadState.PLACED)

    dec_exec = dec.model_copy(update={"workload_id": "w-exec"})
    workload_registry.add_workload(WorkloadSpec(workload_id="w-exec", task_type="test"))
    workload_registry.set_placement("w-exec", dec_exec)
    workload_registry.update_state("w-exec", WorkloadState.EXECUTING)

    # While DRAINING (not OFFLINE): only PLACED is checkpointed, EXECUTING is preserved
    await orchestrator.drain_worker("node-drain")
    assert any("w-placed" in u for u in checkpointed)
    assert not any("w-exec" in u for u in checkpointed)

    # When OFFLINE: EXECUTING is drained too
    checkpointed.clear()
    registry.set_worker_status("node-drain", WorkerStatus.OFFLINE)
    await orchestrator.drain_worker("node-drain")
    assert any("w-exec" in u for u in checkpointed)
    await orchestrator.stop_queue()


# ============================================================================
# Fix #9 — Speculative Straggler Work-Stealing
# ============================================================================

@pytest.mark.asyncio
async def test_fix9_speculative_steal_wins_and_primary_cannot_overwrite_completed():
    primary_gate = asyncio.Event()
    cancel_urls: list[str] = []
    winning_hash = "b" * 64

    async def handler(request: httpx.Request):
        url = str(request.url)
        host = request.url.host
        if request.method == "POST" and url.endswith("/api/v1/executions"):
            payload = json.loads(request.content.decode())
            attempt_id = payload["attempt_id"]
            wid = payload["spec"]["workload_id"]
            if wid == "chunk-1":
                res = WorkloadExecutionResult(
                    workload_id=wid, worker_id=host, success=True,
                    output_asset_hashes={"c" * 64}, execution_duration_seconds=0.01,
                )
                return httpx.Response(200, json=ExecutionStatus(
                    attempt_id=attempt_id, workload_id=wid, state=ExecutionState.SUCCEEDED, result=res
                ).model_dump(mode="json"))
            return httpx.Response(200, json=ExecutionStatus(
                attempt_id=attempt_id, workload_id=wid, state=ExecutionState.RUNNING,
            ).model_dump(mode="json"))

        if request.method == "POST" and url.endswith("/cancel"):
            cancel_urls.append(url)
            primary_gate.set()
            return httpx.Response(200, json={"cancelled": True})

        if request.method == "GET" and "/api/v1/executions/" in url:
            attempt_id = unquote(url.rsplit("/", 1)[-1])
            if host == "node-fast":
                # Speculative clone on node-fast finishes quickly
                res = WorkloadExecutionResult(
                    workload_id="chunk-0", worker_id="node-fast", success=True,
                    output_asset_hashes={winning_hash}, execution_duration_seconds=0.02,
                )
                return httpx.Response(200, json=ExecutionStatus(
                    attempt_id=attempt_id, workload_id="chunk-0", state=ExecutionState.SUCCEEDED, result=res
                ).model_dump(mode="json"))
            # Primary on node-slow blocks until cancelled, then returns 404 (WorkerExecutionRecordLost)
            await primary_gate.wait()
            return httpx.Response(404, json={"detail": "lost"})

        if request.method == "DELETE":
            return httpx.Response(200, json={"acked": True})
        return httpx.Response(404)

    workers = [
        _make_worker_info("node-slow", cpu_cores=16, ram_gb=16.0),
        _make_worker_info("node-fast", cpu_cores=8, ram_gb=16.0),
    ]
    orchestrator, _, workload_registry, _, attempt_registry, _ = _make_orchestrator(
        workers, mock_handler=handler, execution_poll_interval_seconds=0.05
    )

    specs = [
        WorkloadSpec(workload_id="chunk-0", job_id="job-spec-1", task_type="blender"),
        WorkloadSpec(workload_id="chunk-1", job_id="job-spec-1", task_type="blender"),
    ]
    await orchestrator.submit_job(specs, execution_shape=ExecutionShape.TASK_SPLIT, worker_count=2)

    # Wait for both chunks to reach COMPLETED
    for _ in range(100):
        r0 = workload_registry.get_workload("chunk-0")
        r1 = workload_registry.get_workload("chunk-1")
        if r0.state == WorkloadState.COMPLETED and r1.state == WorkloadState.COMPLETED:
            break
        await asyncio.sleep(0.02)

    await asyncio.sleep(0.1)  # allow primary 404 handler to settle
    r0 = workload_registry.get_workload("chunk-0")
    assert r0.state == WorkloadState.COMPLETED
    assert r0.execution_result is not None
    assert r0.execution_result.output_asset_hashes == {winning_hash}

    attempts = attempt_registry.list_attempts_for_workload("chunk-0")
    succeeded = [a for a in attempts if a.status == AttemptStatus.SUCCEEDED]
    failed = [a for a in attempts if a.status == AttemptStatus.FAILED]
    assert len(succeeded) == 1
    assert succeeded[0].worker_id != failed[0].worker_id
    assert failed[0].failure_reason == "Superseded by speculative completion"
    assert len(cancel_urls) >= 1

    await orchestrator.stop_queue()


@pytest.mark.asyncio
async def test_fix9_primary_completes_first_cancels_speculative_without_overwrite():
    spec_gate = asyncio.Event()
    primary_gate = asyncio.Event()
    cancel_urls: list[str] = []
    primary_hash = "d" * 64

    async def handler(request: httpx.Request):
        url = str(request.url)
        host = request.url.host
        if request.method == "POST" and url.endswith("/api/v1/executions"):
            payload = json.loads(request.content.decode())
            attempt_id = payload["attempt_id"]
            wid = payload["spec"]["workload_id"]
            if wid == "chunk-1":
                res = WorkloadExecutionResult(
                    workload_id=wid, worker_id=host, success=True,
                    output_asset_hashes={"e" * 64}, execution_duration_seconds=0.01,
                )
                return httpx.Response(200, json=ExecutionStatus(
                    attempt_id=attempt_id, workload_id=wid, state=ExecutionState.SUCCEEDED, result=res
                ).model_dump(mode="json"))
            if "#2" in attempt_id:
                # Speculative clone started -> allow primary to finish first
                primary_gate.set()
            return httpx.Response(200, json=ExecutionStatus(
                attempt_id=attempt_id, workload_id=wid, state=ExecutionState.RUNNING,
            ).model_dump(mode="json"))

        if request.method == "POST" and url.endswith("/cancel"):
            cancel_urls.append(url)
            spec_gate.set()
            return httpx.Response(200, json={"cancelled": True})

        if request.method == "GET" and "/api/v1/executions/" in url:
            attempt_id = unquote(url.rsplit("/", 1)[-1])
            if "#1" in attempt_id:
                await primary_gate.wait()
                res = WorkloadExecutionResult(
                    workload_id="chunk-0", worker_id=host, success=True,
                    output_asset_hashes={primary_hash}, execution_duration_seconds=0.02,
                )
                return httpx.Response(200, json=ExecutionStatus(
                    attempt_id=attempt_id, workload_id="chunk-0", state=ExecutionState.SUCCEEDED, result=res
                ).model_dump(mode="json"))
            await spec_gate.wait()
            return httpx.Response(200, json=ExecutionStatus(
                attempt_id=attempt_id, workload_id="chunk-0", state=ExecutionState.CANCELLED,
            ).model_dump(mode="json"))

        if request.method == "DELETE":
            return httpx.Response(200, json={"acked": True})
        return httpx.Response(404)

    workers = [
        _make_worker_info("node-p1", cpu_cores=8, ram_gb=16.0),
        _make_worker_info("node-p2", cpu_cores=8, ram_gb=16.0),
    ]
    orchestrator, _, workload_registry, _, attempt_registry, _ = _make_orchestrator(
        workers, mock_handler=handler, execution_poll_interval_seconds=0.05
    )

    specs = [
        WorkloadSpec(workload_id="chunk-0", job_id="job-spec-2", task_type="blender"),
        WorkloadSpec(workload_id="chunk-1", job_id="job-spec-2", task_type="blender"),
    ]
    await orchestrator.submit_job(specs, execution_shape=ExecutionShape.TASK_SPLIT, worker_count=2)

    for _ in range(100):
        attempts = attempt_registry.list_attempts_for_workload("chunk-0")
        if len(attempts) == 2 and all(a.status in (AttemptStatus.SUCCEEDED, AttemptStatus.FAILED) for a in attempts):
            break
        await asyncio.sleep(0.02)

    r0 = workload_registry.get_workload("chunk-0")
    assert r0.state == WorkloadState.COMPLETED
    assert r0.execution_result.output_asset_hashes == {primary_hash}
    attempts = attempt_registry.list_attempts_for_workload("chunk-0")
    assert len(attempts) == 2
    a1, a2 = attempts[0], attempts[1]
    assert a1.status == AttemptStatus.SUCCEEDED
    assert a2.status == AttemptStatus.FAILED
    assert a2.failure_reason == "Superseded by primary completion"
    assert len(cancel_urls) >= 1

    await orchestrator.stop_queue()


@pytest.mark.asyncio
async def test_fix9_speculative_steal_guards_and_single_clone():
    workers = [
        _make_worker_info("node-exec", cpu_cores=8, ram_gb=16.0, gpu_available=True, vram_gb=8.0),
        _make_worker_info("node-cas-only", cpu_cores=8, ram_gb=16.0, can_execute_workloads=False),
        _make_worker_info("node-nogpu", cpu_cores=8, ram_gb=16.0, gpu_available=False),
        _make_worker_info("node-idle-1", cpu_cores=8, ram_gb=16.0, gpu_available=True, vram_gb=8.0),
        _make_worker_info("node-idle-2", cpu_cores=8, ram_gb=16.0, gpu_available=True, vram_gb=8.0),
        _make_worker_info("node-outsider", cpu_cores=8, ram_gb=16.0, gpu_available=True, vram_gb=8.0),
    ]
    # Keep speculative attempt pending via slow GET handler
    hold = asyncio.Event()

    async def handler(request: httpx.Request):
        if request.method == "POST" and str(request.url).endswith("/api/v1/executions"):
            payload = json.loads(request.content.decode())
            return httpx.Response(200, json=ExecutionStatus(
                attempt_id=payload["attempt_id"],
                workload_id=payload["spec"]["workload_id"],
                state=ExecutionState.RUNNING,
            ).model_dump(mode="json"))
        await hold.wait()
        return httpx.Response(200, json={})

    orchestrator, _, workload_registry, job_registry, attempt_registry, _ = _make_orchestrator(
        workers, mock_handler=handler, execution_poll_interval_seconds=0.05
    )

    try:
        # Setup a TASK_SPLIT job with GPU requirement and selected_worker_ids excluding node-outsider
        spec_exec = WorkloadSpec(workload_id="g-exec", job_id="job-guards", task_type="blender", requires_gpu=True)
        spec_ready = WorkloadSpec(workload_id="g-ready", job_id="job-guards", task_type="blender", requires_gpu=True)
        workload_registry.add_workload(spec_exec)
        workload_registry.add_workload(spec_ready)
        workload_registry.update_state("g-exec", WorkloadState.EXECUTING)
        workload_registry.update_state("g-ready", WorkloadState.SUBMITTED)
        job_registry.create_job(
            "job-guards",
            {"g-exec", "g-ready"},
            execution_shape=ExecutionShape.TASK_SPLIT,
            selected_worker_ids=["node-exec", "node-cas-only", "node-nogpu", "node-idle-1", "node-idle-2"],
        )
        att = attempt_registry.create_attempt("g-exec", worker_id="node-exec")
        attempt_registry.mark_assigned(att.attempt_id, "node-exec")
        attempt_registry.mark_running(att.attempt_id)

        # (e) Unstarted ready SUBMITTED chunk remains -> no steal
        await orchestrator._maybe_speculative_steal_straggler("node-idle-1", "job-guards")
        assert "g-exec" not in orchestrator._speculative_cloned_ids

        # Complete g-ready so no unstarted chunks remain
        workload_registry.update_state("g-ready", WorkloadState.COMPLETED)

        # (a) CAS-only node -> no steal
        await orchestrator._maybe_speculative_steal_straggler("node-cas-only", "job-guards")
        assert "g-exec" not in orchestrator._speculative_cloned_ids

        # (c) Worker outside job.selected_worker_ids -> no steal
        await orchestrator._maybe_speculative_steal_straggler("node-outsider", "job-guards")
        assert "g-exec" not in orchestrator._speculative_cloned_ids

        # (d) PlacementEngine rejects node-nogpu (missing GPU) -> no steal
        await orchestrator._maybe_speculative_steal_straggler("node-nogpu", "job-guards")
        assert "g-exec" not in orchestrator._speculative_cloned_ids

        # (b) DISTRIBUTED_NATIVE / execution_group -> no steal
        att_group = attempt_registry.create_attempt(
            "g-exec",
            worker_id="node-exec",
            execution_group=ExecutionGroup(
                execution_id="eg-1",
                worker_ids=["node-exec", "node-idle-2"],
                required_worker_count=2,
            ),
        )
        attempt_registry.mark_assigned(att_group.attempt_id, "node-exec")
        attempt_registry.mark_running(att_group.attempt_id)
        await orchestrator._maybe_speculative_steal_straggler("node-idle-1", "job-guards")
        assert "g-exec" not in orchestrator._speculative_cloned_ids
        attempt_registry.mark_failed(att_group.attempt_id, FailureCategory.EXECUTION_FAILURE, "cleanup", None)

        # (f) Two idle workers racing simultaneously clone straggler at most once
        await asyncio.gather(
            orchestrator._maybe_speculative_steal_straggler("node-idle-1", "job-guards"),
            orchestrator._maybe_speculative_steal_straggler("node-idle-2", "job-guards"),
        )
        await asyncio.sleep(0.05)
        assert "g-exec" in orchestrator._speculative_cloned_ids
        running_clones = [
            a for a in attempt_registry.list_attempts_for_workload("g-exec")
            if a.status in (AttemptStatus.ASSIGNED, AttemptStatus.RUNNING)
        ]
        # Original attempt + at most 1 speculative clone = 2
        assert len(running_clones) == 2
    finally:
        hold.set()
        await orchestrator.stop_queue()


# ============================================================================
# Fix #10 — Artifact Retention Window Anchored to Completion Time
# ============================================================================

@pytest.mark.asyncio
async def test_fix10_artifact_retention_default_and_completion_anchor():
    assert CoordinatorService().artifact_retention_seconds == 3600.0

    coord = CoordinatorService(
        artifact_gc_interval_seconds=0.02,
        artifact_retention_seconds=3600.0,
    )
    coord.workload_registry.add_workload(WorkloadSpec(workload_id="w-long", job_id="job-long", task_type="blender"))
    job = coord.job_registry.create_job("job-long", {"w-long"}, CompletionPolicy.ALL_REQUIRED)
    # Job was created 3 hours ago, but completed JUST NOW
    job.created_at = time.time() - 10800.0
    coord.workload_registry.update_state("w-long", WorkloadState.COMPLETED)

    coord.artifact_registry.record_artifacts(
        producer_workload_id="w-long",
        producer_job_id="job-long",
        content_hashes={"f" * 64},
    )
    art = coord.artifact_registry.get_artifact(f"w-long:{'f'*64}")
    assert art is not None

    await coord.start()
    try:
        await asyncio.sleep(0.08)
        art = coord.artifact_registry.get_artifact(f"w-long:{'f'*64}")
        assert art.lifecycle_state == ArtifactLifecycleState.AVAILABLE
    finally:
        await coord.stop()


# ============================================================================
# Fix #11 — AttemptRegistry group membership, sync_assets asset-{h}, SingleFlight
# ============================================================================

def test_fix11_attempt_registry_list_running_includes_group_members():
    reg = AttemptRegistry()
    group = ExecutionGroup(
        execution_id="exec-1",
        worker_ids=["node-leader", "node-follower"],
        required_worker_count=2,
    )
    a = reg.create_attempt("w-grp", worker_id="node-leader", execution_group=group)
    reg.mark_assigned(a.attempt_id, "node-leader")
    assert len(reg.list_running_attempts_for_worker("node-leader")) == 1
    assert len(reg.list_running_attempts_for_worker("node-follower")) == 1

    reg.mark_running(a.attempt_id)
    assert len(reg.list_running_attempts_for_worker("node-follower")) == 1


@pytest.mark.asyncio
async def test_fix11_sync_assets_coalesces_per_asset_hash_across_concurrent_calls(tmp_path: Path):
    cas = LocalCASAdapter(cas_dir=str(tmp_path / "cas"))
    worker = DistributedWorker(worker_id="node-sync", cas_adapter=cas, coordinator_url="http://coord:8000")

    payload_bytes = b"asset-bytes"
    shared_hash = hashlib.sha256(payload_bytes).hexdigest()
    download_calls = 0

    class FakeClient:
        async def locate_assets(self, missing_hashes, requester_worker_id, requester_ip, coordinator_url):
            return SimpleNamespace(
                locations={
                    h: [SimpleNamespace(worker_id="node-src", endpoint_url="http://node-src:8000")]
                    for h in missing_hashes
                },
                unresolved_hashes=[],
            )

        async def download_missing_assets(self, targets, cas_adapter):
            nonlocal download_calls
            download_calls += 1
            await asyncio.sleep(0.05)
            out = {}
            for h in targets:
                p = tmp_path / f"{h}.bin"
                p.write_bytes(payload_bytes)
                stored = cas_adapter.store_file(str(p))
                out[h] = TransferResult(
                    sha256=stored,
                    success=True,
                    bytes_transferred=11,
                    total_bytes=11,
                    verified_sha256=stored,
                    source_worker_id="node-src",
                    source_endpoint_url="http://node-src:8000",
                    duration_seconds=0.05,
                )
            return out

    worker.client = FakeClient()

    # Pass generators to also verify required_hashes generator materialization
    res1, res2 = await asyncio.gather(
        worker.sync_assets(h for h in [shared_hash]),
        worker.sync_assets(h for h in [shared_hash]),
    )
    assert download_calls == 1
    assert res1[shared_hash].success is True
    assert res2[shared_hash].success is True


@pytest.mark.asyncio
async def test_fix11_singleflight_leader_cancellation_and_exception_cleanup():
    sf = SingleFlight()
    started = asyncio.Event()
    gate = asyncio.Event()

    async def slow_op():
        started.set()
        await gate.wait()
        return "ok"

    leader = asyncio.create_task(sf.run("key-cancel", slow_op))
    await started.wait()
    follower = asyncio.create_task(sf.run("key-cancel", slow_op))
    await asyncio.sleep(0.01)

    leader.cancel()
    with pytest.raises(asyncio.CancelledError):
        await leader
    with pytest.raises(asyncio.CancelledError):
        await follower

    assert "key-cancel" not in sf._flights

    # Subsequent call on same key must succeed without deadlocking
    gate.set()
    assert await sf.run("key-cancel", slow_op) == "ok"

    # Exception with 0 followers cleans up cleanly
    async def failing_op():
        raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        await sf.run("key-err", failing_op)
    assert "key-err" not in sf._flights


# ============================================================================
# Fix #12 — Poll Interval & Shared httpx.AsyncClient Pool
# ============================================================================

@pytest.mark.asyncio
async def test_fix12_poll_interval_and_shared_http_client_lifecycle():
    registry = WorkerRegistry()
    workload_registry = WorkloadRegistry()
    orchestrator = WorkloadOrchestrator(registry=registry, workload_registry=workload_registry)

    assert orchestrator.execution_poll_interval_seconds == 0.2
    c1 = orchestrator._get_http_client()
    c2 = orchestrator._get_http_client()
    assert c1 is c2
    assert not c1.is_closed

    await orchestrator.stop_queue()
    assert c1.is_closed
    assert orchestrator._shared_http_client is None
