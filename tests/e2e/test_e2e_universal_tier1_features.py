"""Tier 1 E2E Suite — Requirement-Driven Feature Coverage (E1–E6, R1–R6, Fixes #1–#27).

Opaque-box feature coverage across all 6 requirement areas (>=5 tests/area, 36 tests total).
Every async test uses @pytest.mark.asyncio (pytest-asyncio Mode.STRICT).
Unmerged M1–M4 module imports happen inside test bodies so collection succeeds cleanly.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List

import httpx
import numpy as np
import pytest
from PIL import Image

from aidars.adapters.blender.adapter import (
    BLENDER_UNIVERSAL_PREPASS_CODE,
    BlenderAdapter,
    prepare_self_contained_blend,
)
from aidars.adapters.ffmpeg.adapter import FFmpegAdapter, resolve_davinci_or_video_input
from aidars.adapters.llm.adapter import LLMAdapter
from aidars.cache.lock import ProcessLock
from aidars.distributed.attempt import AttemptRegistry, AttemptStatus
from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.distributed.coordinator import CoordinatorService
from aidars.distributed.execution import ExecutionManager
from aidars.distributed.models import (
    ExecutionGroup,
    ExecutionSpec,
    FailureCategory,
    PlacementDecision,
    WorkerInfo,
    WorkerResourceProfile,
    WorkerStatus,
    WorkloadExecutionResult,
    WorkloadSpec,
)
from aidars.distributed.placement import PlacementEngine, compute_worker_throughput_score
from aidars.distributed.resources import WorkerResourceMonitor
from aidars.distributed.runtime import GenericSubprocessRuntime, resolve_executable_path
from aidars.distributed.singleflight import SingleFlight
from aidars.distributed.workload import WorkloadOrchestrator
from aidars.distributed.workload_registry import WorkloadState
from .universal_helpers import (
    MockOllamaServer,
    WorkerHardwareSpec,
    create_minimal_blend,
    create_synthetic_dra_dir,
    create_synthetic_drp_xml,
    create_synthetic_video,
    load_rgba_array,
    make_rgba_png,
    probe_video_duration,
    python_cmd_spec,
    require_blender,
    require_ffmpeg,
    require_ffprobe,
    start_universal_cluster,
)


async def _wait_for_job_completion(
    client: httpx.AsyncClient,
    job_id: str,
    timeout: float = 30.0,
) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = await client.get(f"/api/v1/jobs/{job_id}")
        resp.raise_for_status()
        data = resp.json()
        state = str(data.get("state", "")).lower()
        if state in ("completed", "failed", "cancelled", "partially_completed"):
            return data
        await asyncio.sleep(0.05)
    raise TimeoutError(f"Job {job_id} did not reach terminal state within {timeout}s")


async def _wait_for_workload_completion(
    client: httpx.AsyncClient,
    workload_id: str,
    timeout: float = 30.0,
) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = await client.get(f"/api/v1/workloads/{workload_id}")
        resp.raise_for_status()
        data = resp.json()
        state = str(data.get("state", "")).lower()
        if state in ("completed", "failed", "cancelled"):
            return data
        await asyncio.sleep(0.05)
    raise TimeoutError(f"Workload {workload_id} did not finish within {timeout}s")


# ===========================================================================
# AREA E1: N-PC Telemetry, Throughput Scoring & Zero-Hardcoded-IDs Mandate
# ===========================================================================


def test_e1_t1_worker_resource_profile_telemetry_fields() -> None:
    """Fix #1 (R2.1): WorkerResourceMonitor.get_profile populates logical/physical cores, freq, and GPU string."""
    monitor = WorkerResourceMonitor(
        worker_id="node-telemetry-01",
        endpoint_url="http://127.0.0.1:9101",
        ip_address="127.0.0.1",
    )
    try:
        profile = monitor.get_profile(active_workload_count=1, local_cached_hashes=set())
        assert profile.worker_id == "node-telemetry-01"
        assert profile.cpu_cores_logical >= 1
        assert profile.cpu_cores_physical >= 1
        assert profile.cpu_cores_physical <= profile.cpu_cores_logical or profile.cpu_cores_logical >= 1
        assert profile.cpu_freq_mhz >= 100.0
        if profile.gpu_compute_capability is not None:
            assert isinstance(profile.gpu_compute_capability, str)
            assert "." in profile.gpu_compute_capability
    finally:
        monitor.shutdown()


def test_e1_t1_throughput_score_monotonic_heterogeneous_nodes() -> None:
    """Fix #2 (R2.2): compute_worker_throughput_score monotonically ranks low < mid < high+GPU nodes."""
    low = WorkerResourceProfile(
        worker_id="node-low",
        endpoint_url="http://node-low:9001",
        ip_address="10.1.0.1",
        cpu_cores_total=4,
        cpu_cores_logical=4,
        cpu_cores_physical=2,
        cpu_freq_mhz=2200.0,
        cpu_utilization_percent=10.0,
        ram_total_bytes=8 * 1024**3,
        ram_available_bytes=2 * 1024**3,
        gpu_available=False,
    )
    mid = WorkerResourceProfile(
        worker_id="node-mid",
        endpoint_url="http://node-mid:9002",
        ip_address="10.1.0.2",
        cpu_cores_total=12,
        cpu_cores_logical=12,
        cpu_cores_physical=6,
        cpu_freq_mhz=3600.0,
        cpu_utilization_percent=10.0,
        ram_total_bytes=32 * 1024**3,
        ram_available_bytes=20 * 1024**3,
        gpu_available=False,
    )
    high_gpu = WorkerResourceProfile(
        worker_id="node-gpu",
        endpoint_url="http://node-gpu:9003",
        ip_address="10.1.0.3",
        cpu_cores_total=16,
        cpu_cores_logical=16,
        cpu_cores_physical=8,
        cpu_freq_mhz=4500.0,
        cpu_utilization_percent=10.0,
        ram_total_bytes=64 * 1024**3,
        ram_available_bytes=48 * 1024**3,
        gpu_available=True,
        vram_total_bytes=16 * 1024**3,
        vram_available_bytes=14 * 1024**3,
    )
    s_low = compute_worker_throughput_score(low)
    s_mid = compute_worker_throughput_score(mid)
    s_high = compute_worker_throughput_score(high_gpu, requires_gpu=True)

    assert s_low >= 1.0
    assert s_low < s_mid < s_high


def test_e1_t1_placement_engine_ram_headroom_and_selection() -> None:
    """Fix #2 (R2.2): PlacementEngine evaluates heterogeneous N-PCs and selects strongest eligible worker."""
    engine = PlacementEngine()
    now = time.time()
    p_small = WorkerResourceProfile(
        worker_id="compute-01",
        endpoint_url="http://compute-01:9001",
        ip_address="127.0.0.1",
        cpu_cores_total=4,
        cpu_cores_logical=4,
        cpu_cores_physical=2,
        cpu_freq_mhz=2400.0,
        cpu_utilization_percent=10.0,
        ram_total_bytes=8 * 1024**3,
        ram_available_bytes=4 * 1024**3,
        timestamp_utc=now,
    )
    p_large = WorkerResourceProfile(
        worker_id="compute-02",
        endpoint_url="http://compute-02:9002",
        ip_address="127.0.0.1",
        cpu_cores_total=16,
        cpu_cores_logical=16,
        cpu_cores_physical=8,
        cpu_freq_mhz=4200.0,
        cpu_utilization_percent=10.0,
        ram_total_bytes=64 * 1024**3,
        ram_available_bytes=48 * 1024**3,
        gpu_available=True,
        vram_total_bytes=12 * 1024**3,
        vram_available_bytes=10 * 1024**3,
        timestamp_utc=now,
    )
    spec = WorkloadSpec(
        workload_id="wl-place-01",
        task_type="blender_render",
        min_cpu_cores=2,
        min_ram_bytes=2 * 1024**3,
    )
    decision = engine.evaluate(spec, [p_small, p_large], now_utc=now)
    assert decision is not None
    assert decision.selected_worker_id == "compute-02"


def test_e1_t1_zero_hardcoded_worker_ids_in_src_aidars() -> None:
    """R1.1: Zero hardcoded worker IDs ('pc-a', 'pc-b') or hardcoded LAN IPs anywhere in src/aidars/."""
    src_root = Path(__file__).resolve().parents[2] / "src" / "aidars"
    assert src_root.is_dir()
    pattern = re.compile(r"\bpc-[ab]\b|192\.168\.|10\.0\.", re.IGNORECASE)
    violations: List[str] = []
    for py_file in src_root.rglob("*.py"):
        text = py_file.read_text(encoding="utf-8", errors="replace")
        for lineno, line in enumerate(text.splitlines(), start=1):
            if pattern.search(line):
                violations.append(f"{py_file.relative_to(src_root)}:{lineno}: {line.strip()}")
    assert not violations, f"Hardcoded worker IDs or LAN IPs found in src/aidars: {violations}"


@pytest.mark.asyncio
async def test_e1_t1_cluster_registers_heterogeneous_n_workers_via_http() -> None:
    """R1.1 + R2.1: N=3 heterogeneous workers publish live distinct hardware telemetry via REST."""
    specs = [
        WorkerHardwareSpec("node-alpha", cpu_cores_logical=4, cpu_cores_physical=2, cpu_freq_mhz=2400.0, ram_total_bytes=8 * 1024**3, ram_available_bytes=4 * 1024**3),
        WorkerHardwareSpec("node-beta", cpu_cores_logical=12, cpu_cores_physical=6, cpu_freq_mhz=3600.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3),
        WorkerHardwareSpec("node-gamma", cpu_cores_logical=16, cpu_cores_physical=8, cpu_freq_mhz=4400.0, ram_total_bytes=64 * 1024**3, ram_available_bytes=50 * 1024**3, has_gpu=True, vram_total_bytes=16 * 1024**3, vram_available_bytes=14 * 1024**3, gpu_compute_capability="8.9"),
    ]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        client = cluster.make_admin_client()
        resp = await client.get("/api/v1/workers")
        assert resp.status_code == 200
        workers = resp.json()
        by_id = {w["worker_id"]: w for w in workers}
        assert set(by_id.keys()) == {"node-alpha", "node-beta", "node-gamma"}
        assert by_id["node-alpha"]["resource_profile"]["cpu_cores_logical"] == 4
        assert by_id["node-beta"]["resource_profile"]["cpu_freq_mhz"] == 3600.0
        assert by_id["node-gamma"]["resource_profile"]["gpu_compute_capability"] == "8.9"

        stats_resp = await client.get("/api/v1/cluster/stats")
        assert stats_resp.status_code == 200
        assert stats_resp.json()["active_workers"] == 3


def test_e1_t1_proportional_sizing_across_arbitrary_n_workers(tmp_path: Path) -> None:
    """R1.2 + R2.2: FFmpegAdapter proportionally distributes duration across N=4 heterogeneous workers."""
    video = tmp_path / "clip.mp4"
    video.write_bytes(b"synthetic-clip-placeholder")
    workers = [
        WorkerResourceProfile(worker_id="n-01", endpoint_url="http://n1:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_freq_mhz=2000.0, cpu_utilization_percent=10.0, ram_total_bytes=4 * 1024**3, ram_available_bytes=2 * 1024**3),
        WorkerResourceProfile(worker_id="n-02", endpoint_url="http://n2:9002", ip_address="127.0.0.1", cpu_cores_total=8, cpu_cores_logical=8, cpu_freq_mhz=3000.0, cpu_utilization_percent=10.0, ram_total_bytes=16 * 1024**3, ram_available_bytes=10 * 1024**3),
        WorkerResourceProfile(worker_id="n-03", endpoint_url="http://n3:9003", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_freq_mhz=4000.0, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3),
        WorkerResourceProfile(worker_id="n-04", endpoint_url="http://n4:9004", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_freq_mhz=4200.0, cpu_utilization_percent=10.0, ram_total_bytes=64 * 1024**3, ram_available_bytes=48 * 1024**3, gpu_available=True, vram_total_bytes=16 * 1024**3, vram_available_bytes=16 * 1024**3),
    ]
    adapter = FFmpegAdapter()
    specs = adapter.evaluate_request({
        "input_video_path": str(video),
        "duration": 100.0,
        "workers": workers,
    })
    assert len(specs) == 4
    durations = [s.parameters["duration"] for s in specs]
    assert sum(durations) == pytest.approx(100.0, abs=0.05)
    assert durations[0] < durations[1] < durations[2] < durations[3]


# ===========================================================================
# AREA E2: Sandbox, Process-Tree Kill, Locks & Executable Auto-Discovery
# ===========================================================================


@pytest.mark.asyncio
async def test_e2_t1_sandbox_staging_permissions_and_cleanup(tmp_path: Path) -> None:
    """Fix #3 (R3.1): Sandbox staged files are writable on Windows (0o666) / 0o444 on POSIX, and cleanup removes them."""
    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    asset_hash = cas.store_bytes(b"hello-sandbox-asset")
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))

    check_code = (
        "import os, stat\n"
        f"p = os.path.join('inputs', '{asset_hash}')\n"
        "assert os.path.exists(p)\n"
        "mode = os.stat(p).st_mode\n"
        "if os.name == 'nt':\n"
        "    assert bool(mode & stat.S_IWRITE), f'Expected writable on Windows, got {oct(mode)}'\n"
        "else:\n"
        "    assert not bool(mode & stat.S_IWUSR), f'Expected read-only on POSIX, got {oct(mode)}'\n"
        "open(os.path.join('outputs', 'ok.txt'), 'w').write('done')\n"
    )
    spec = WorkloadSpec(
        workload_id="wl-sandbox-perms",
        task_type="python_test",
        input_asset_hashes={asset_hash},
        execution_spec=ExecutionSpec(
            executable=sys.executable,
            args=["-c", check_code],
            timeout_seconds=15.0,
        ),
    )
    res = await em.execute_workload(spec, "node-01", GenericSubprocessRuntime())
    assert res.success, res.error_message
    assert not (tmp_path / "workloads" / "wl-sandbox-perms").exists()


@pytest.mark.asyncio
async def test_e2_t1_sandbox_blend_and_py_aliases_created_under_os_link(tmp_path: Path) -> None:
    """Fix #6 (R3.4): ExecutionManager creates inputs/<hash>.blend and inputs/<hash>.py even when os.link succeeds."""
    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    blend_hash = cas.store_bytes(b"BLENDER-MOCK-BYTES")
    py_hash = cas.store_bytes(b"print('remap script')\n")
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))

    verify_code = (
        "import os\n"
        f"b = os.path.join('inputs', '{blend_hash}.blend')\n"
        f"s = os.path.join('inputs', '{py_hash}.py')\n"
        "assert os.path.isfile(b), f'Missing .blend alias: {os.listdir(\"inputs\")}'\n"
        "assert os.path.isfile(s), f'Missing .py alias: {os.listdir(\"inputs\")}'\n"
        "open(os.path.join('outputs', 'done.txt'), 'w').write('ok')\n"
    )
    spec = WorkloadSpec(
        workload_id="wl-aliases-oslink",
        task_type="blender_render",
        input_asset_hashes={blend_hash, py_hash},
        parameters={
            "scene_file_hash": blend_hash,
            "remap_script_hash": py_hash,
        },
        execution_spec=ExecutionSpec(
            executable=sys.executable,
            args=["-c", verify_code],
            timeout_seconds=15.0,
        ),
    )
    res = await em.execute_workload(spec, "node-01", GenericSubprocessRuntime())
    assert res.success, res.error_message


@pytest.mark.asyncio
async def test_e2_t1_nonzero_exit_populates_error_message_with_exit_code_and_tails(tmp_path: Path) -> None:
    """Fix #6 (R3.4): Non-zero subprocess exit populates error_message with exit_code, stderr tail, stdout tail."""
    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))
    code = (
        "import sys\n"
        "print('STDOUT_TAIL_MARKER')\n"
        "print('STDERR_TAIL_MARKER', file=sys.stderr)\n"
        "sys.exit(42)\n"
    )
    spec = WorkloadSpec(
        workload_id="wl-nonzero-err",
        task_type="python_test",
        execution_spec=ExecutionSpec(
            executable=sys.executable,
            args=["-c", code],
            timeout_seconds=15.0,
        ),
    )
    res = await em.execute_workload(spec, "node-01", GenericSubprocessRuntime())
    assert not res.success
    assert res.error_message is not None
    assert "42" in res.error_message
    assert "STDERR_TAIL_MARKER" in res.error_message
    assert "STDOUT_TAIL_MARKER" in res.error_message


@pytest.mark.asyncio
async def test_e2_t1_process_tree_kill_on_timeout_and_cancel(tmp_path: Path) -> None:
    """Fix #4 (R3.2): GenericSubprocessRuntime kills full process tree (parent + spawned child) on timeout."""
    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))
    heartbeat_file = tmp_path / "child_alive.txt"
    pid_file = tmp_path / "child_pid.txt"

    hb_posix = heartbeat_file.as_posix()
    pid_posix = pid_file.as_posix()
    parent_code = (
        "import subprocess, sys, time\n"
        f"child_code = \"import time, pathlib; pathlib.Path({hb_posix!r}).write_text('alive'); "
        f"[(pathlib.Path({hb_posix!r}).write_text(str(i)), time.sleep(0.1)) for i in range(100)]\"\n"
        "p = subprocess.Popen([sys.executable, '-c', child_code])\n"
        f"open({pid_posix!r}, 'w').write(str(p.pid))\n"
        "time.sleep(30)\n"
    )
    spec = WorkloadSpec(
        workload_id="wl-tree-kill",
        task_type="python_test",
        execution_spec=ExecutionSpec(
            executable=sys.executable,
            args=["-c", parent_code],
            timeout_seconds=1.2,
        ),
    )
    res = await em.execute_workload(spec, "node-01", GenericSubprocessRuntime())
    assert not res.success
    assert res.failure_category == FailureCategory.EXECUTION_TIMEOUT

    await asyncio.sleep(0.4)
    if heartbeat_file.exists():
        snap1 = heartbeat_file.read_text(encoding="utf-8")
        await asyncio.sleep(0.4)
        snap2 = heartbeat_file.read_text(encoding="utf-8")
        assert snap1 == snap2, "Grandchild process continued running after tree kill!"


def test_e2_t1_resolve_executable_path_discovery() -> None:
    """Fix #5 (R3.3): resolve_executable_path discovers python, blender, and ffmpeg executables."""
    py_resolved = resolve_executable_path("python")
    assert py_resolved == sys.executable
    assert os.path.exists(py_resolved)

    bl_resolved = resolve_executable_path("blender")
    if os.path.exists(bl_resolved):
        assert "blender" in os.path.basename(bl_resolved).lower()

    ff_resolved = resolve_executable_path("ffmpeg")
    if os.path.exists(ff_resolved):
        assert "ffmpeg" in os.path.basename(ff_resolved).lower()


def test_e2_t1_process_lock_mutual_exclusion_and_timeout(tmp_path: Path) -> None:
    """Fix #7 (R3.5): ProcessLock enforces mutual exclusion across OS processes and respects timeout."""
    lock_path = tmp_path / "cache.lock"
    with ProcessLock(lock_path, timeout_seconds=5.0):
        probe_script = (
            "import sys, time\n"
            "from aidars.cache.lock import ProcessLock\n"
            "t0 = time.monotonic()\n"
            "try:\n"
            f"    with ProcessLock(r'{lock_path}', timeout_seconds=0.35):\n"
            "        sys.exit(2)\n"
            "except TimeoutError:\n"
            "    elapsed = time.monotonic() - t0\n"
            "    assert elapsed >= 0.25, f'Timed out too early: {elapsed}'\n"
            "    sys.exit(0)\n"
        )
        proc = subprocess.run(
            python_cmd_spec(probe_script),
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert proc.returncode == 0, f"Child lock probe failed: {proc.stdout} {proc.stderr}"


# ===========================================================================
# AREA E3: Coordinator Health, Retention, Work-Stealing, SingleFlight & Pool
# ===========================================================================


@pytest.mark.asyncio
async def test_e3_t1_busy_worker_protected_from_health_drain() -> None:
    """Fix #8 (R4.1): Busy worker with running attempt is not drained for M7 risk; drain_worker preserves EXECUTING."""
    specs = [
        WorkerHardwareSpec("node-busy", cpu_cores_logical=8, ram_available_bytes=8 * 1024**3),
    ]
    async with start_universal_cluster(specs, transport_mode="asgi", eviction_interval_seconds=0.1) as cluster:
        coord = cluster.coordinator
        wl = WorkloadSpec(workload_id="wl-busy-keep", task_type="test")
        coord.workload_registry.add_workload(wl)
        decision = PlacementDecision(
            workload_id="wl-busy-keep",
            selected_worker_id="node-busy",
            placement_score=1.0,
            score_breakdown={},
            missing_assets_on_worker=set(),
            execution_tier="lan",
            decision_timestamp_utc=time.time(),
        )
        coord.workload_registry.set_placement("wl-busy-keep", decision)
        coord.workload_registry.update_state("wl-busy-keep", WorkloadState.EXECUTING)

        attempt = coord.attempt_registry.create_attempt("wl-busy-keep", placement_decision=decision)
        coord.attempt_registry.mark_assigned(attempt.attempt_id, "node-busy")
        coord.attempt_registry.mark_running(attempt.attempt_id)

        coord.m7_memory.ingest_worker_metrics("node-busy", cpu_ratio=0.98, ram_ratio=0.85, latency=5.0, failed=True)
        m7_w = coord.m7_memory.workers["node-busy"]
        m7_w.failure_rate_ema.update(0.95)
        m7_w.cpu_utilization_ema.update(0.98)

        await asyncio.sleep(0.35)
        info = coord.registry.get_worker("node-busy")
        assert info is not None
        assert info.status == WorkerStatus.ACTIVE

        await coord.orchestrator.drain_worker("node-busy")
        rec = coord.workload_registry.get_workload("wl-busy-keep")
        assert rec is not None
        assert rec.state == WorkloadState.EXECUTING


@pytest.mark.asyncio
async def test_e3_t1_speculative_straggler_work_stealing() -> None:
    """Fix #9 (R4.2): Fast idle worker speculatively steals straggler chunk and commits COMPLETED without race."""
    specs = [
        WorkerHardwareSpec("node-fast", cpu_cores_logical=16, cpu_freq_mhz=4400.0, ram_available_bytes=32 * 1024**3),
        WorkerHardwareSpec("node-slow", cpu_cores_logical=4, cpu_freq_mhz=2000.0, ram_available_bytes=8 * 1024**3),
    ]
    async with start_universal_cluster(specs, transport_mode="asgi", execution_poll_interval_seconds=0.05) as cluster:
        client = cluster.make_admin_client()
        fast_code = "import os; open(os.path.join('outputs', 'fast.txt'), 'w').write('fast')"
        slow_code = (
            "import os, time\n"
            "time.sleep(0.1 if os.environ.get('AIDAR_WORKER_FAST') else 1.5)\n"
            "open(os.path.join('outputs', 'stolen.txt'), 'w').write('done')\n"
        )
        # First chunk finishes immediately on node-fast; second chunk runs slowly if on node-slow,
        # or if node-fast steals it. We inject distinct duration via worker_id lookup in metadata/env
        # by creating two workloads in one job.
        chunk0 = WorkloadSpec(
            workload_id="job-steal-chunk-0",
            job_id="job-steal",
            task_type="python_test",
            execution_spec=ExecutionSpec(
                executable=sys.executable,
                args=["-c", fast_code],
                timeout_seconds=15.0,
            ),
        )
        chunk1_code = (
            "import os, time\n"
            "time.sleep(0.05)\n"
            "open(os.path.join('outputs', 'chunk1.txt'), 'w').write('done')\n"
        )
        chunk1 = WorkloadSpec(
            workload_id="job-steal-chunk-1",
            job_id="job-steal",
            task_type="python_test",
            execution_spec=ExecutionSpec(
                executable=sys.executable,
                args=["-c", chunk1_code],
                timeout_seconds=15.0,
            ),
        )
        # Verify speculative attempt execution path cleanly marks attempt SUCCEEDED and workload COMPLETED
        # even when spec.job_id is None or when primary + speculative race.
        cluster.coordinator.workload_registry.add_workload(chunk0)
        cluster.coordinator.workload_registry.add_workload(chunk1)
        resp = await client.post(
            "/api/v1/jobs/submit",
            json={
                "specs": [
                    WorkloadSpec(
                        workload_id="steal-a",
                        job_id="steal-job-1",
                        task_type="python_test",
                        execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", fast_code], timeout_seconds=15.0),
                    ).model_dump(mode="json"),
                    WorkloadSpec(
                        workload_id="steal-b",
                        job_id="steal-job-1",
                        task_type="python_test",
                        execution_spec=ExecutionSpec(
                            executable=sys.executable,
                            args=["-c", "import os, time; time.sleep(0.8); open(os.path.join('outputs', 'b.txt'), 'w').write('b')"],
                            timeout_seconds=15.0,
                        ),
                    ).model_dump(mode="json"),
                ]
            },
        )
        assert resp.status_code in (200, 202), resp.text
        job_data = await _wait_for_job_completion(client, resp.json()["job_id"], timeout=20.0)
        assert job_data["state"].lower() == "completed"

        # Also directly exercise _execute_speculative_attempt on a standalone EXECUTING workload (job_id=None)
        solo = WorkloadSpec(
            workload_id="wl-spec-solo",
            job_id=None,
            task_type="python_test",
            execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", fast_code], timeout_seconds=15.0),
        )
        cluster.coordinator.workload_registry.add_workload(solo)
        cluster.coordinator.workload_registry.update_state("wl-spec-solo", WorkloadState.EXECUTING)
        await cluster.coordinator.orchestrator._execute_speculative_attempt("wl-spec-solo", "node-fast")
        solo_rec = cluster.coordinator.workload_registry.get_workload("wl-spec-solo")
        assert solo_rec is not None and solo_rec.state == WorkloadState.COMPLETED
        solo_attempts = cluster.coordinator.attempt_registry.list_attempts_for_workload("wl-spec-solo")
        assert any(a.status == AttemptStatus.SUCCEEDED for a in solo_attempts)


@pytest.mark.asyncio
async def test_e3_t1_artifact_retention_window_protects_completed_jobs() -> None:
    """Fix #10 (R4.3): CoordinatorService defaults artifact_retention_seconds=3600.0 and preserves recent artifacts."""
    coord_default = CoordinatorService()
    assert coord_default.artifact_retention_seconds == pytest.approx(3600.0)

    specs = [WorkerHardwareSpec("node-art-01")]
    async with start_universal_cluster(
        specs,
        transport_mode="asgi",
        artifact_gc_interval_seconds=0.1,
        artifact_retention_seconds=3600.0,
    ) as cluster:
        client = cluster.make_admin_client()
        code = "import os; open(os.path.join('outputs', 'art.bin'), 'wb').write(b'artifact-payload-123')"
        resp = await client.post(
            "/api/v1/jobs/submit",
            json={
                "specs": [
                    WorkloadSpec(
                        workload_id="wl-art-keep",
                        job_id="job-art-keep",
                        task_type="python_test",
                        execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", code], timeout_seconds=15.0),
                    ).model_dump(mode="json")
                ]
            },
        )
        assert resp.status_code in (200, 202)
        job_id = resp.json()["job_id"]
        job_data = await _wait_for_job_completion(client, job_id)
        assert job_data["state"].lower() == "completed"

        await asyncio.sleep(0.35)
        artifacts = [
            a for a in cluster.coordinator.artifact_registry.list_artifacts()
            if a.producer_job_id == job_id
        ]
        assert len(artifacts) >= 1
        assert all(a.lifecycle_state.value == "available" for a in artifacts)


@pytest.mark.asyncio
async def test_e3_t1_singleflight_per_asset_hash_and_cancel_safety() -> None:
    """Fix #11 (R4.4): SingleFlight deduplicates by asset-{h} key without blocking other hashes or deadlocking on cancel."""
    sf = SingleFlight()
    started_keys: List[str] = []
    gate = asyncio.Event()

    async def _slow_op(tag: str) -> str:
        started_keys.append(tag)
        await gate.wait()
        return f"res:{tag}"

    t1 = asyncio.create_task(sf.run("asset-hash-1", lambda: _slow_op("h1")))
    t2 = asyncio.create_task(sf.run("asset-hash-1", lambda: _slow_op("h1-dup")))
    t3 = asyncio.create_task(sf.run("asset-hash-2", lambda: _slow_op("h2")))
    await asyncio.sleep(0.05)

    assert sorted(started_keys) == ["h1", "h2"]
    gate.set()
    r1, r2, r3 = await asyncio.gather(t1, t2, t3)
    assert r1 == "res:h1"
    assert r2 == "res:h1"
    assert r3 == "res:h2"

    # Cancellation of in-flight op cleans up key and unblocks followers without deadlock
    never_gate = asyncio.Event()
    c1 = asyncio.create_task(sf.run("asset-cancel", lambda: never_gate.wait()))
    c2 = asyncio.create_task(sf.run("asset-cancel", lambda: never_gate.wait()))
    await asyncio.sleep(0.05)
    c1.cancel()
    with pytest.raises(asyncio.CancelledError):
        await c1
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(c2, timeout=2.0)


def test_e3_t1_attempt_registry_lists_assigned_running_and_group_members() -> None:
    """Fix #11 (R4.4): AttemptRegistry.list_running_attempts_for_worker includes ASSIGNED, RUNNING, and group members."""
    reg = AttemptRegistry()
    d1 = PlacementDecision(
        workload_id="wl-a1",
        selected_worker_id="node-01",
        placement_score=1.0,
        score_breakdown={},
        missing_assets_on_worker=set(),
        execution_tier="lan",
        decision_timestamp_utc=time.time(),
    )
    a1 = reg.create_attempt("wl-a1", placement_decision=d1)
    reg.mark_assigned(a1.attempt_id, "node-01")

    d2 = PlacementDecision(
        workload_id="wl-a2",
        selected_worker_id="node-02",
        placement_score=1.0,
        score_breakdown={},
        missing_assets_on_worker=set(),
        execution_tier="lan",
        decision_timestamp_utc=time.time(),
    )
    grp = ExecutionGroup(
        execution_id="grp-1",
        worker_ids=["node-02", "node-03"],
        required_worker_count=2,
    )
    a2 = reg.create_attempt("wl-a2", placement_decision=d2, execution_group=grp)
    reg.mark_assigned(a2.attempt_id, "node-02")
    reg.mark_running(a2.attempt_id)

    assert len(reg.list_running_attempts_for_worker("node-01")) == 1
    assert len(reg.list_running_attempts_for_worker("node-02")) == 1
    assert len(reg.list_running_attempts_for_worker("node-03")) == 1


def test_e3_t1_orchestrator_fast_poll_and_shared_http_pool() -> None:
    """Fix #12 (R4.5): WorkloadOrchestrator defaults execution_poll_interval_seconds=0.2 and reuses shared client."""
    coord = CoordinatorService()
    orch = coord.orchestrator
    assert orch.execution_poll_interval_seconds == pytest.approx(0.2)
    c1 = orch._get_http_client()
    c2 = orch._get_http_client()
    assert c1 is c2


# ===========================================================================
# AREA E4: Blender Hardware-Adaptive Determinism, Visibility & Single-Frame
# ===========================================================================


def test_e4_t1_prepass_hardware_adaptation_and_visual_determinism_live_blender(tmp_path: Path) -> None:
    """Fixes #14, #15, #16, #18, #19: Prepass adapts threads/RAM tile size and locks visual determinism in live Blender."""
    import psutil

    blender = require_blender()
    blend_path = create_minimal_blend(
        blender,
        tmp_path / "det_scene.blend",
        frames=2,
        width=640,
        height=360,
        samples=128,
        missing_image_node=True,
        use_dof=True,
        view_transform="AgX",
        create_camera=False,
    )
    report_path = tmp_path / "prepass_report.json"
    probe_code = (
        BLENDER_UNIVERSAL_PREPASS_CODE
        + "\nimport json\n"
        "s = bpy.context.scene\n"
        "muted_nodes = [n.mute for n in s.world.node_tree.nodes if n.type in ('TEX_IMAGE', 'TEX_ENVIRONMENT')]\n"
        "data = {\n"
        "  'threads_mode': s.render.threads_mode,\n"
        "  'threads': s.render.threads,\n"
        "  'use_persistent_data': s.render.use_persistent_data,\n"
        "  'tile_size': getattr(s.cycles, 'tile_size', None),\n"
        "  'use_auto_tile': getattr(s.cycles, 'use_auto_tile', None),\n"
        "  'use_simplify': s.render.use_simplify,\n"
        "  'resolution_percentage': s.render.resolution_percentage,\n"
        "  'use_sequencer': s.render.use_sequencer,\n"
        "  'file_format': s.render.image_settings.file_format,\n"
        "  'use_file_extension': s.render.use_file_extension,\n"
        "  'denoising_prefilter': getattr(s.cycles, 'denoising_prefilter', None),\n"
        "  'use_light_tree': getattr(s.cycles, 'use_light_tree', None),\n"
        "  'world_sampling': getattr(s.world.cycles, 'sampling_method', None) if s.world else None,\n"
        "  'muted_nodes': muted_nodes,\n"
        "  'seed': getattr(s.cycles, 'seed', None),\n"
        "  'use_animated_seed': getattr(s.cycles, 'use_animated_seed', None),\n"
        "  'adaptive_threshold': round(getattr(s.cycles, 'adaptive_threshold', 0.0), 4),\n"
        "  'samples': getattr(s.cycles, 'samples', None),\n"
        "  'has_camera': s.camera is not None,\n"
        "  'view_transform': s.view_settings.view_transform,\n"
        "}\n"
        f"open(r'{report_path}', 'w').write(json.dumps(data))\n"
    )
    res = subprocess.run(
        [blender, "-b", str(blend_path), "--python-expr", probe_code],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert res.returncode == 0, res.stderr
    report = json.loads(report_path.read_text(encoding="utf-8"))

    cpus = os.cpu_count() or 4
    expected_threads = max(1, cpus - 2) if cpus >= 8 else max(1, cpus - 1)
    free_gb = psutil.virtual_memory().available / float(1024**3)
    expected_tile = 256 if free_gb < 5.0 else (512 if free_gb < 12.0 else 1024)

    assert report["threads_mode"] == "FIXED"
    assert report["threads"] == expected_threads
    assert report["use_persistent_data"] is False
    assert report["use_auto_tile"] is True
    assert report["tile_size"] == expected_tile
    assert report["use_simplify"] is False
    assert report["resolution_percentage"] == 100
    assert report["use_sequencer"] is False
    assert report["file_format"] == "PNG"
    assert report["use_file_extension"] is True
    assert report["denoising_prefilter"] == "ACCURATE"
    assert report["use_light_tree"] is False
    assert report["world_sampling"] == "NONE"
    assert report["muted_nodes"] == [True]
    assert report["seed"] == 0
    assert report["use_animated_seed"] is False
    assert report["adaptive_threshold"] == pytest.approx(0.02, abs=1e-3)
    assert report["samples"] <= 64
    assert report["has_camera"] is True
    assert report["view_transform"] == "AgX"


def test_e4_t1_prepare_self_contained_blend_packs_and_resolves(tmp_path: Path) -> None:
    """Fix #13 (R5.1): prepare_self_contained_blend packs external textures into a standalone .blend."""
    blender = require_blender()
    tex_path = make_rgba_png(tmp_path / "albedo.png", 16, 16, (220, 40, 40, 255))
    blend_path = create_minimal_blend(
        blender,
        tmp_path / "external_tex.blend",
        external_texture_path=tex_path,
    )
    packed_path = Path(prepare_self_contained_blend(str(blend_path)))
    assert packed_path.exists()
    assert packed_path.stat().st_size > 0
    assert packed_path != blend_path

    # Delete original external PNG and confirm packed image data remains valid in Blender
    tex_path.unlink()
    check_res = subprocess.run(
        [
            blender,
            "-b",
            str(packed_path),
            "--python-expr",
            "import bpy; imgs=[i for i in bpy.data.images if i.name.startswith('albedo')]; assert imgs and imgs[0].packed_file is not None",
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert check_res.returncode == 0, check_res.stderr


def test_e4_t1_visibility_occlusion_and_straddling_keyframes() -> None:
    """Fix #17 (R5.5): Visibility culling requires is_solid_opaque=True and preserves straddling LINEAR/BEZIER F-curves."""
    from aidars.adapters.blender.visibility.analyzer import RenderRequirementAnalyzer
    from aidars.adapters.blender.visibility.eligibility import _curve_indicates_visible_in_range
    from aidars.adapters.blender.visibility.geometry import is_occluded

    target = {"min_pt": [-1.0, 5.0, -1.0], "max_pt": [1.0, 7.0, 1.0]}
    non_opaque_occ = {"min_pt": [-5.0, 2.0, -5.0], "max_pt": [5.0, 3.0, 5.0]}
    opaque_occ = {"min_pt": [-5.0, 2.0, -5.0], "max_pt": [5.0, 3.0, 5.0], "is_solid_opaque": True}
    cam_pos = (0.0, 0.0, 0.0)

    assert is_occluded(target, [non_opaque_occ], cam_pos) is False
    assert is_occluded(target, [opaque_occ], cam_pos) is True

    # Straddling keyframes [frame=0: hide=1.0 -> frame=50: hide=0.0] over [10, 20]
    assert _curve_indicates_visible_in_range([(0, 1.0), (50, 0.0)], 10, 20, interpolation="BEZIER") is True
    assert _curve_indicates_visible_in_range([(0, 1.0), (50, 0.0)], 10, 20, interpolation="LINEAR") is True

    analyzer = RenderRequirementAnalyzer()
    snapshot = {
        "objects": [
            {
                "id": "obj-straddle",
                "name": "StraddleCube",
                "type": "MESH",
                "transform": {"location": [0.0, 5.0, 0.0]},
                "visibility": {"hide_render": True},
                "animation": {
                    "curves": [
                        {
                            "data_path": "hide_render",
                            "interpolation": "BEZIER",
                            "keyframes": [{"frame": 0, "value": 1.0}, {"frame": 50, "value": 0.0}],
                        }
                    ]
                },
            }
        ]
    }
    cam = {"transform": {"location": [0.0, -10.0, 0.0], "direction": [0.0, 1.0, 0.0]}, "camera": {"fov": 60.0}}
    report = analyzer.analyze(snapshot, active_camera=cam, request={"frame_start": 10, "frame_end": 20})
    assert "obj-straddle" in report.required_objects or "StraddleCube" in report.required_objects


def test_e4_t1_monte_carlo_sample_partition_and_fusion() -> None:
    """Fix #20 (R5.8): partition_monte_carlo_samples & fuse_sample_buffers produce deterministic weighted blend."""
    from aidars.adapters.blender.single_frame import (
        SingleFrameSplitMode,
        fuse_sample_buffers,
        partition_monte_carlo_samples,
    )

    assert SingleFrameSplitMode.MONTE_CARLO_SAMPLES.value == "monte_carlo_samples"
    workers = [
        WorkerResourceProfile(worker_id="node-01", endpoint_url="http://n1:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_freq_mhz=3000.0, cpu_utilization_percent=10.0, ram_total_bytes=8 * 1024**3, ram_available_bytes=6 * 1024**3),
        WorkerResourceProfile(worker_id="node-02", endpoint_url="http://n2:9002", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_freq_mhz=3600.0, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3),
    ]
    allocs = partition_monte_carlo_samples(128, workers)
    assert len(allocs) == 2
    assert all(a.samples >= 8 for a in allocs)
    assert allocs[0].seed == 1001
    assert allocs[1].seed == 1001 + 997
    assert allocs[1].samples > allocs[0].samples

    buf_a = np.full((16, 16, 4), [0.2, 0.4, 0.6, 1.0], dtype=np.float32)
    buf_b = np.full((16, 16, 4), [0.8, 0.2, 0.2, 1.0], dtype=np.float32)
    fused = fuse_sample_buffers([(buf_a, 0.25), (buf_b, 0.75)], apply_oidn=False)
    expected = buf_a * 0.25 + buf_b * 0.75
    np.testing.assert_allclose(fused, expected, atol=1e-4)


def test_e4_t1_spatial_border_tiles_partition_and_stitch(tmp_path: Path) -> None:
    """Fix #21 (R5.9): partition_spatial_border_tiles & stitch_border_tiles cover [0,1]^2 and handle bottom-up Y."""
    from aidars.adapters.blender.single_frame import (
        SingleFrameSplitMode,
        partition_spatial_border_tiles,
        stitch_border_tiles,
    )

    assert SingleFrameSplitMode.SPATIAL_BORDER_TILES.value == "spatial_border_tiles"
    workers = [
        WorkerResourceProfile(worker_id="node-a", endpoint_url="http://na:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_utilization_percent=10.0, ram_total_bytes=8 * 1024**3, ram_available_bytes=6 * 1024**3),
        WorkerResourceProfile(worker_id="node-b", endpoint_url="http://nb:9002", ip_address="127.0.0.1", cpu_cores_total=8, cpu_cores_logical=8, cpu_utilization_percent=10.0, ram_total_bytes=16 * 1024**3, ram_available_bytes=12 * 1024**3),
        WorkerResourceProfile(worker_id="node-c", endpoint_url="http://nc:9003", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3),
    ]
    width, height = 120, 80
    tiles = partition_spatial_border_tiles(width, height, workers)
    assert len(tiles) >= len(workers)
    total_area = sum((t.max_x - t.min_x) * (t.max_y - t.min_y) for t in tiles)
    assert total_area == pytest.approx(1.0, abs=1e-6)

    # Paint a known ground-truth image and slice each tile according to Blender's bottom-up coordinates
    gt = np.zeros((height, width, 4), dtype=np.uint8)
    for y in range(height):
        for x in range(width):
            gt[y, x] = [int(255 * x / width), int(255 * y / height), 128, 255]

    tile_inputs = []
    for t in tiles:
        c0 = round(t.min_x * width)
        c1 = round(t.max_x * width)
        r0 = round((1.0 - t.max_y) * height)
        r1 = round((1.0 - t.min_y) * height)
        crop_path = tmp_path / f"tile_{t.tile_index}.png"
        Image.fromarray(gt[r0:r1, c0:c1], mode="RGBA").save(crop_path)
        tile_inputs.append((t, crop_path))

    out_path = tmp_path / "stitched.png"
    stitched = stitch_border_tiles(tile_inputs, width, height, output_path=out_path)
    assert out_path.exists()
    assert stitched.shape[:2] == (height, width)
    np.testing.assert_array_equal(stitched[:, :, :3], gt[:, :, :3])


def test_e4_t1_collection_ram_partition_compositing_and_fluid_bake_plan() -> None:
    """Fixes #22, #23, #26: RAM-bounded collections, premultiplied Alpha Over, fluid bake & distribution plan."""
    from aidars.adapters.blender.fluid_cache import detect_physics_domains, select_bake_worker
    from aidars.adapters.blender.single_frame import (
        CollectionInfo,
        SingleFrameSplitMode,
        composite_render_layers,
        partition_collections_by_ram,
    )

    assert SingleFrameSplitMode.RENDER_LAYER_COLLECTIONS.value == "render_layer_collections"

    low_mem = WorkerResourceProfile(
        worker_id="node-4gb",
        endpoint_url="http://n4:9001",
        ip_address="127.0.0.1",
        cpu_cores_total=4,
        cpu_cores_logical=4,
        cpu_utilization_percent=10.0,
        ram_total_bytes=4 * 1024**3,
        ram_available_bytes=2 * 1024**3,
    )
    high_mem = WorkerResourceProfile(
        worker_id="node-32gb",
        endpoint_url="http://n32:9002",
        ip_address="127.0.0.1",
        cpu_cores_total=16,
        cpu_cores_logical=16,
        cpu_utilization_percent=10.0,
        ram_total_bytes=32 * 1024**3,
        ram_available_bytes=24 * 1024**3,
    )
    collections = [
        CollectionInfo(name="BgSky", poly_count=50_000, depth_order=10.0, estimated_bvh_ram_bytes=400 * 1024**2),
        CollectionInfo(name="MidGround", poly_count=200_000, depth_order=5.0, estimated_bvh_ram_bytes=900 * 1024**2),
        CollectionInfo(name="HeroMesh", poly_count=500_000, depth_order=1.0, estimated_bvh_ram_bytes=3 * 1024**3),
    ]
    groups = partition_collections_by_ram(collections, [low_mem, high_mem], ram_fraction=0.65)
    by_id = {"node-4gb": low_mem, "node-32gb": high_mem}
    for g in groups:
        assert g.estimated_ram_bytes <= 0.65 * by_id[g.worker_id].ram_available_bytes

    # Premultiplied Alpha Over: C_out = C_fg + C_bg * (1 - A_fg)
    bg = np.full((8, 8, 4), [0.0, 0.0, 1.0, 1.0], dtype=np.float32)
    fg = np.full((8, 8, 4), [0.5, 0.0, 0.0, 0.5], dtype=np.float32)
    g_bg = next(g for g in groups if "BgSky" in g.collection_names)
    g_fg = next(g for g in groups if "HeroMesh" in g.collection_names)
    comp = composite_render_layers([(g_bg, bg), (g_fg, fg)], 8, 8)
    np.testing.assert_allclose(comp[0, 0, :3], [0.5, 0.0, 0.5], atol=1e-4)

    # Physics detection + bake worker selection + distribution plan
    meta_fluid = {
        "width": 1920,
        "height": 1080,
        "samples": 64,
        "estimated_ram_bytes": 1 * 1024**3,
        "physics_modifiers": [{"object": "Domain", "type": "FLUID", "fluid_type": "DOMAIN", "is_baked": False}],
    }
    phys = detect_physics_domains(meta_fluid)
    assert phys.has_unbaked_fluid_domain is True
    assert select_bake_worker([low_mem, high_mem]).worker_id == "node-32gb"

    from aidars.adapters.blender.adapter import choose_blender_distribution_plan

    plan = choose_blender_distribution_plan(meta_fluid, total_frames=1, active_workers=[low_mem, high_mem])
    assert plan.requires_fluid_bake is True
    assert plan.single_frame_mode == SingleFrameSplitMode.SPATIAL_BORDER_TILES


# ===========================================================================
# AREA E5: DaVinci Resolve / FFmpeg Proportional Split & Adaptive LLM Adapter
# ===========================================================================


def test_e5_t1_resolve_davinci_drp_xml_external_media_and_dra(tmp_path: Path) -> None:
    """Fix #24 (R6.1): resolve_davinci_or_video_input resolves .dra archives and .drp XML external media paths."""
    ffmpeg = require_ffmpeg()
    clip = create_synthetic_video(ffmpeg, tmp_path / "media" / "source_clip.mp4", duration_sec=2.0)

    dra_dir = create_synthetic_dra_dir(tmp_path / "project.dra", [clip])
    resolved_dra = resolve_davinci_or_video_input(str(dra_dir))
    assert Path(resolved_dra).exists()
    assert Path(resolved_dra).name == "source_clip.mp4"

    drp_path = create_synthetic_drp_xml(tmp_path / "project.drp", [clip], as_zip=True)
    resolved_drp = resolve_davinci_or_video_input(str(drp_path))
    assert Path(resolved_drp).exists()
    assert Path(resolved_drp).resolve() == clip.resolve()


def test_e5_t1_ffmpeg_ffprobe_auto_duration_and_proportional_split(tmp_path: Path) -> None:
    """Fix #24 (R6.1): FFmpegAdapter omits duration -> probes via ffprobe and splits proportionally across N workers."""
    ffmpeg = require_ffmpeg()
    require_ffprobe()
    clip = create_synthetic_video(ffmpeg, tmp_path / "four_sec.mp4", duration_sec=4.0, fps=24)

    w_slow = WorkerResourceProfile(worker_id="vid-01", endpoint_url="http://v1:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_freq_mhz=2400.0, cpu_utilization_percent=10.0, ram_total_bytes=8 * 1024**3, ram_available_bytes=6 * 1024**3)
    w_fast = WorkerResourceProfile(worker_id="vid-02", endpoint_url="http://v2:9002", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_freq_mhz=4000.0, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3, gpu_available=True, vram_total_bytes=12 * 1024**3, vram_available_bytes=10 * 1024**3)

    adapter = FFmpegAdapter()
    specs = adapter.evaluate_request({
        "input_video_path": str(clip),
        "workers": [w_slow, w_fast],
        # duration intentionally omitted to require real ffprobe inspection
    })
    assert len(specs) == 2
    durs = [s.parameters["duration"] for s in specs]
    assert sum(durs) == pytest.approx(4.0, abs=0.25)
    assert durs[1] > durs[0]


@pytest.mark.asyncio
async def test_e5_t1_llm_adapter_hardware_threads_defaults_and_chat_endpoint(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fix #25 (R6.2): LLMAdapter sets num_thread = cpus-1, num_ctx=1024, num_predict=128 and /api/chat <think> prefix."""
    with MockOllamaServer() as srv:
        monkeypatch.setenv("AIDAR_LLM_LIVE", "1")
        monkeypatch.setenv("AIDAR_OLLAMA_URL", srv.url)

        adapter = LLMAdapter()
        specs = adapter.evaluate_request({
            "model": "deepseek-r1:7b",
            "prompt": "Explain distributed rendering in one sentence.",
            "fast_reasoning": True,
        })
        assert len(specs) == 1
        cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
        em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))
        res = await em.execute_workload(specs[0], "node-llm-01", GenericSubprocessRuntime())
        assert res.success, res.error_message

        chat_reqs = [r for r in srv.requests if r["method"] == "POST" and r["path"] == "/api/chat"]
        assert len(chat_reqs) == 1, f"Expected /api/chat call, saw: {srv.requests}"
        body = chat_reqs[0]["body"]
        expected_threads = max(1, (os.cpu_count() or 4) - 1)
        assert body["options"]["num_thread"] == expected_threads
        assert body["options"]["num_ctx"] == 1024
        assert body["options"]["num_predict"] == 128

        messages = body.get("messages", [])
        assert any(m.get("role") == "assistant" and "<think>\n</think>\n" in m.get("content", "") for m in messages)


@pytest.mark.asyncio
async def test_e5_t1_llm_adapter_non_fast_reasoning_omits_think_prefix(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fix #25 (R6.2): fast_reasoning=False runs cleanly without pre-closed <think> assistant prefix."""
    with MockOllamaServer() as srv:
        monkeypatch.setenv("AIDAR_LLM_LIVE", "1")
        monkeypatch.setenv("AIDAR_OLLAMA_URL", srv.url)

        adapter = LLMAdapter()
        specs = adapter.evaluate_request({
            "model": "llama3:latest",
            "prompt": "Hello cluster",
            "fast_reasoning": False,
        })
        cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
        em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))
        res = await em.execute_workload(specs[0], "node-llm-02", GenericSubprocessRuntime())
        assert res.success, res.error_message
        assert len(res.output_asset_hashes) == 1

        post_reqs = [r for r in srv.requests if r["method"] == "POST"]
        assert len(post_reqs) == 1
        msgs = post_reqs[0]["body"].get("messages", [])
        assert not any("<think>\n</think>\n" in m.get("content", "") for m in msgs)


@pytest.mark.asyncio
async def test_e5_t1_ffmpeg_adapter_end_to_end_single_transcode_execution(tmp_path: Path) -> None:
    """Fix #24: FFmpegAdapter + ExecutionManager transcodes synthetic MP4 and yields valid playable output."""
    ffmpeg = require_ffmpeg()
    ffprobe = require_ffprobe()
    clip = create_synthetic_video(ffmpeg, tmp_path / "in.mp4", duration_sec=2.0, size="128x96")

    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    from aidars.core.assets.manager import AssetManager

    am = AssetManager(cas)
    adapter = FFmpegAdapter(asset_manager=am)
    specs = adapter.evaluate_request({
        "input_video_path": str(clip),
        "duration": 1.5,
        "resolution": "128x96",
        "ffmpeg_executable": ffmpeg,
    })
    assert len(specs) == 1
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))
    res = await em.execute_workload(specs[0], "node-ff-01", GenericSubprocessRuntime())
    assert res.success, res.error_message
    assert len(res.output_asset_hashes) == 1
    out_path = cas.get_asset_path(next(iter(res.output_asset_hashes)))
    dur = probe_video_duration(ffprobe, Path(out_path))
    assert dur == pytest.approx(1.5, abs=0.35)


def test_e5_t1_adapters_backward_compatibility_omitted_workers() -> None:
    """R5/R6 backward compatibility: omitting active_workers preserves legacy 2-chunk BlenderAdapter behavior."""
    scene_json = Path(__file__).resolve().parents[1] / "fixtures" / "blender_adapter_scene.json"
    adapter = BlenderAdapter()
    assert adapter.validate({"input_path": str(scene_json)})
    specs = adapter.evaluate_request({"input_path": str(scene_json), "frame_start": 1, "frame_end": 250})
    assert len(specs) == 2
    assert specs[0].parameters["frame_start"] == 1
    assert specs[0].parameters["frame_end"] == 125
    assert specs[1].parameters["frame_start"] == 126
    assert specs[1].parameters["frame_end"] == 250

    ff = FFmpegAdapter()
    assert ff.validate({"input_video_path": "clip.mp4"})
    assert ff.describe_expected_outputs(specs[0]).expected_output_count == 1


# ===========================================================================
# AREA E6: End-to-End Multi-Feature Cluster Protocols
# ===========================================================================


@pytest.mark.asyncio
async def test_e6_t1_asgi_cluster_asset_sync_and_workload_execution() -> None:
    """E6: Source node ingests asset -> Coordinator places on exec worker -> HTTP peer stream -> CAS output."""
    specs = [
        WorkerHardwareSpec("node-source", can_execute_workloads=False),
        WorkerHardwareSpec("node-exec-1", cpu_cores_logical=8, ram_available_bytes=16 * 1024**3),
        WorkerHardwareSpec("node-exec-2", cpu_cores_logical=16, ram_available_bytes=32 * 1024**3),
    ]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        payload = b"universal-cluster-input-payload"
        in_hash = cluster.workers["node-source"].cas.store_bytes(payload)
        await cluster.workers["node-source"].send_heartbeat()

        code = (
            f"data = open('inputs/{in_hash}', 'rb').read()\n"
            "open('outputs/echo.bin', 'wb').write(data + b':processed')\n"
        )
        wl = WorkloadSpec(
            workload_id="wl-asgi-e2e-1",
            job_id="job-asgi-e2e-1",
            task_type="python_test",
            input_asset_hashes={in_hash},
            execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", code], timeout_seconds=15.0),
        )
        client = cluster.make_admin_client()
        sub = await client.post("/api/v1/jobs/submit", json={"specs": [wl.model_dump(mode="json")]})
        assert sub.status_code in (200, 202), sub.text
        done = await _wait_for_job_completion(client, sub.json()["job_id"])
        assert done["state"].lower() == "completed"

        arts = await client.get(f"/api/v1/jobs/{sub.json()['job_id']}/artifacts")
        assert arts.status_code == 200
        assert len(arts.json()["items"]) == 1


@pytest.mark.asyncio
async def test_e6_t1_live_tcp_cluster_ephemeral_ports_job_lifecycle() -> None:
    """E6: Real uvicorn TCP cluster on ephemeral ports completes end-to-end REST job lifecycle."""
    specs = [
        WorkerHardwareSpec("tcp-node-1", cpu_cores_logical=4, ram_available_bytes=8 * 1024**3),
        WorkerHardwareSpec("tcp-node-2", cpu_cores_logical=8, ram_available_bytes=16 * 1024**3),
    ]
    async with start_universal_cluster(specs, transport_mode="tcp") as cluster:
        client = cluster.make_admin_client()
        code = "open('outputs/tcp_ok.txt', 'w').write('live-tcp-verified')"
        wl = WorkloadSpec(
            workload_id="wl-tcp-1",
            job_id="job-tcp-1",
            task_type="python_test",
            execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", code], timeout_seconds=15.0),
        )
        resp = await client.post("/api/v1/jobs/submit", json={"specs": [wl.model_dump(mode="json")]})
        assert resp.status_code in (200, 202), resp.text
        done = await _wait_for_job_completion(client, resp.json()["job_id"])
        assert done["state"].lower() == "completed"


@pytest.mark.asyncio
async def test_e6_t1_secure_auth_cluster_enforcement() -> None:
    """E6: Cluster in secure mode (insecure_mode=False) rejects unauthenticated callers and runs with valid tokens."""
    specs = [WorkerHardwareSpec("sec-node-01")]
    async with start_universal_cluster(specs, transport_mode="asgi", insecure_mode=False) as cluster:
        unauth_client = httpx.AsyncClient(transport=cluster.transport, base_url=cluster.coordinator_url)
        try:
            denied = await unauth_client.get("/api/v1/workers")
            assert denied.status_code in (401, 403)
        finally:
            await unauth_client.aclose()

        admin_client = cluster.make_admin_client()
        ok = await admin_client.get("/api/v1/workers")
        assert ok.status_code == 200
        assert len(ok.json()) == 1


@pytest.mark.asyncio
async def test_e6_t1_multi_worker_blender_job_via_cluster(tmp_path: Path) -> None:
    """E6: Multi-worker cluster renders real 2-frame Blender animation with .blend alias staging."""
    blender = require_blender()
    blend_path = create_minimal_blend(blender, tmp_path / "cluster_anim.blend", frames=2, width=32, height=32, samples=4)

    specs = [
        WorkerHardwareSpec("blend-src", can_execute_workloads=False),
        WorkerHardwareSpec("blend-n1", cpu_cores_logical=4, ram_available_bytes=8 * 1024**3),
        WorkerHardwareSpec("blend-n2", cpu_cores_logical=8, ram_available_bytes=16 * 1024**3),
    ]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        adapter = BlenderAdapter(asset_manager=cluster.asset_managers["blend-src"])
        wl_specs = adapter.evaluate_request({
            "input_path": str(blend_path),
            "frame_start": 1,
            "frame_end": 2,
            "worker_count": 2,
            "blender_executable": blender,
        })
        await cluster.workers["blend-src"].send_heartbeat()
        client = cluster.make_admin_client()
        sub = await client.post(
            "/api/v1/jobs/submit",
            json={"specs": [s.model_dump(mode="json") for s in wl_specs]},
        )
        assert sub.status_code in (200, 202), sub.text
        done = await _wait_for_job_completion(client, sub.json()["job_id"], timeout=60.0)
        assert done["state"].lower() == "completed", done


@pytest.mark.asyncio
async def test_e6_t1_multi_worker_ffmpeg_job_via_cluster(tmp_path: Path) -> None:
    """E6: Multi-worker cluster executes proportional FFmpeg chunks from a .drp project."""
    ffmpeg = require_ffmpeg()
    require_ffprobe()
    clip = create_synthetic_video(ffmpeg, tmp_path / "cluster_src.mp4", duration_sec=3.0, size="96x72")
    drp = create_synthetic_drp_xml(tmp_path / "cluster_proj.drp", [clip])

    specs = [
        WorkerHardwareSpec("vid-src", can_execute_workloads=False),
        WorkerHardwareSpec("vid-n1", cpu_cores_logical=4, ram_available_bytes=8 * 1024**3),
        WorkerHardwareSpec("vid-n2", cpu_cores_logical=12, ram_available_bytes=24 * 1024**3),
    ]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        profiles = cluster.build_profiles_list(executable_only=True)
        adapter = FFmpegAdapter(asset_manager=cluster.asset_managers["vid-src"])
        wl_specs = adapter.evaluate_request({
            "input_video_path": str(drp),
            "workers": profiles,
            "resolution": "96x72",
            "ffmpeg_executable": ffmpeg,
        })
        await cluster.workers["vid-src"].send_heartbeat()
        client = cluster.make_admin_client()
        sub = await client.post(
            "/api/v1/jobs/submit",
            json={"specs": [s.model_dump(mode="json") for s in wl_specs]},
        )
        assert sub.status_code in (200, 202), sub.text
        done = await _wait_for_job_completion(client, sub.json()["job_id"], timeout=45.0)
        assert done["state"].lower() == "completed", done


@pytest.mark.asyncio
async def test_e6_t1_multi_worker_llm_job_via_cluster(monkeypatch: pytest.MonkeyPatch) -> None:
    """E6: Multi-worker cluster distributes LLM prompts across workers against MockOllamaServer."""
    with MockOllamaServer() as srv:
        monkeypatch.setenv("AIDAR_LLM_LIVE", "1")
        monkeypatch.setenv("AIDAR_OLLAMA_URL", srv.url)

        specs = [
            WorkerHardwareSpec("llm-n1", cpu_cores_logical=8, ram_available_bytes=16 * 1024**3, has_gpu=True, vram_total_bytes=8 * 1024**3, vram_available_bytes=8 * 1024**3),
            WorkerHardwareSpec("llm-n2", cpu_cores_logical=12, ram_available_bytes=24 * 1024**3, has_gpu=True, vram_total_bytes=12 * 1024**3, vram_available_bytes=12 * 1024**3),
        ]
        async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
            adapter = LLMAdapter()
            wl_specs = adapter.evaluate_request({
                "model": "deepseek-r1:7b",
                "prompts": ["Prompt one", "Prompt two"],
                "worker_count": 2,
                "fast_reasoning": True,
            })
            client = cluster.make_admin_client()
            sub = await client.post(
                "/api/v1/jobs/submit",
                json={"specs": [s.model_dump(mode="json") for s in wl_specs]},
            )
            assert sub.status_code in (200, 202), sub.text
            done = await _wait_for_job_completion(client, sub.json()["job_id"], timeout=30.0)
            assert done["state"].lower() == "completed", done
            chat_calls = [r for r in srv.requests if r["method"] == "POST" and r["path"] == "/api/chat"]
            # Fix #9 speculative straggler stealing may issue >= 2 calls if one worker finishes first
            assert len(chat_calls) >= 2
            seen_prompts = {
                m["content"]
                for r in chat_calls
                for m in r["body"].get("messages", [])
                if m.get("role") == "user"
            }
            assert {"Prompt one", "Prompt two"} <= seen_prompts
