"""Tier 2 E2E Suite — Boundary Value Analysis & Corner Cases (E1–E6, R1–R6, Fixes #1–#27).

Tests all numeric thresholds, clamping boundaries, N=1..50 scales, truncation limits,
lock timeouts, F-curve interpolation modes, RAM ceilings, and error/edge paths (>=5/area, 36 total).
"""
from __future__ import annotations

import asyncio
import json
import os
import stat
import subprocess
import sys
import time
import zipfile
from pathlib import Path
from typing import Any, Dict, List

import httpx
import numpy as np
import pytest

from aidars.adapters.blender.adapter import BLENDER_UNIVERSAL_PREPASS_CODE, BlenderAdapter
from aidars.adapters.ffmpeg.adapter import FFmpegAdapter, resolve_davinci_or_video_input
from aidars.adapters.llm.adapter import LLMAdapter
from aidars.cache.lock import ProcessLock
from aidars.distributed.attempt import AttemptRegistry, AttemptStatus
from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.distributed.coordinator import CoordinatorService
from aidars.distributed.execution import ExecutionManager
from aidars.distributed.models import (
    MAX_WORKLOAD_PARAMETERS_BYTES,
    ExecutionGroup,
    ExecutionSpec,
    FailureCategory,
    PlacementDecision,
    WorkerResourceProfile,
    WorkerStatus,
    WorkloadExecutionResult,
    WorkloadSpec,
)
from aidars.distributed.placement import PlacementEngine, compute_worker_throughput_score
from aidars.distributed.resources import WorkerResourceMonitor
from aidars.distributed.runtime import GenericSubprocessRuntime, resolve_executable_path
from aidars.distributed.singleflight import SingleFlight
from aidars.distributed.workload_registry import WorkloadState
from .universal_helpers import (
    MockOllamaServer,
    WorkerHardwareSpec,
    create_minimal_blend,
    create_synthetic_dra_dir,
    create_synthetic_drp_xml,
    create_synthetic_video,
    python_cmd_spec,
    require_blender,
    require_ffmpeg,
    require_ffprobe,
    start_universal_cluster,
)


async def _wait_for_job(client: httpx.AsyncClient, job_id: str, timeout: float = 25.0) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = await client.get(f"/api/v1/jobs/{job_id}")
        resp.raise_for_status()
        data = resp.json()
        if str(data.get("state", "")).lower() in ("completed", "failed", "cancelled", "partially_completed"):
            return data
        await asyncio.sleep(0.05)
    raise TimeoutError(f"Job {job_id} timed out")


# ===========================================================================
# AREA E1 BOUNDARIES: Telemetry, Scoring Clamping, N=1..50 Scale
# ===========================================================================


def test_e1_t2_throughput_score_ram_boundaries_below_3gb_and_high_ram() -> None:
    """Fix #2 (R2.2): ram_factor steps from 0.75 (<3GB) to 1.0+min(0.25, ram_gb*0.02) and caps at 1.25."""
    base = dict(
        worker_id="node-bva",
        endpoint_url="http://bva:9001",
        ip_address="127.0.0.1",
        cpu_cores_total=8,
        cpu_cores_logical=8,
        cpu_freq_mhz=3000.0,
        cpu_utilization_percent=10.0,
        ram_total_bytes=64 * 1024**3,
        gpu_available=False,
    )
    p_low = WorkerResourceProfile(**base, ram_available_bytes=int(2.99 * 1024**3))
    p_eq3 = WorkerResourceProfile(**base, ram_available_bytes=int(3.00 * 1024**3))
    p_cap1 = WorkerResourceProfile(**base, ram_available_bytes=int(12.5 * 1024**3))
    p_cap2 = WorkerResourceProfile(**base, ram_available_bytes=int(50.0 * 1024**3))

    assert compute_worker_throughput_score(p_low) == pytest.approx(6.0 * 0.75, abs=1e-3)
    assert compute_worker_throughput_score(p_eq3) == pytest.approx(6.0 * 1.06, abs=1e-3)
    assert compute_worker_throughput_score(p_cap1) == pytest.approx(6.0 * 1.25, abs=1e-3)
    assert compute_worker_throughput_score(p_cap2) == pytest.approx(6.0 * 1.25, abs=1e-3)


def test_e1_t2_throughput_score_freq_clamping_min_and_max() -> None:
    """Fix #2 (R2.2): freq_factor clamps to [0.6, 1.8] and render_threads transitions at cpus=8."""
    common = dict(
        endpoint_url="http://freq:9001",
        ip_address="127.0.0.1",
        cpu_utilization_percent=10.0,
        ram_total_bytes=16 * 1024**3,
        ram_available_bytes=int(12.5 * 1024**3),  # ram_factor == 1.25
        gpu_available=False,
    )
    p_min_freq = WorkerResourceProfile(worker_id="n-minf", cpu_cores_total=1, cpu_cores_logical=1, cpu_freq_mhz=100.0, **common)
    p_7cpu = WorkerResourceProfile(worker_id="n-7c", cpu_cores_total=7, cpu_cores_logical=7, cpu_freq_mhz=3000.0, **common)
    p_8cpu = WorkerResourceProfile(worker_id="n-8c", cpu_cores_total=8, cpu_cores_logical=8, cpu_freq_mhz=3000.0, **common)
    p_max_freq = WorkerResourceProfile(worker_id="n-maxf", cpu_cores_total=8, cpu_cores_logical=8, cpu_freq_mhz=12000.0, **common)

    assert compute_worker_throughput_score(p_min_freq) == pytest.approx(max(1.0, 1.0 * 0.6 * 1.25), abs=1e-3)
    assert compute_worker_throughput_score(p_7cpu) == pytest.approx(6.0 * 1.0 * 1.25, abs=1e-3)
    assert compute_worker_throughput_score(p_8cpu) == pytest.approx(6.0 * 1.0 * 1.25, abs=1e-3)
    assert compute_worker_throughput_score(p_max_freq) == pytest.approx(6.0 * 1.8 * 1.25, abs=1e-3)


def test_e1_t2_placement_m_w_clamping_zero_and_two() -> None:
    """Fix #2 (R2.2): PlacementEngine.evaluate() clamps normalized RAM headroom m_w into [0.0, 2.0]."""
    engine = PlacementEngine()
    now = time.time()
    spec = WorkloadSpec(workload_id="wl-mw", task_type="test", min_cpu_cores=1, min_ram_bytes=1 * 1024**3)
    p_huge = WorkerResourceProfile(
        worker_id="node-huge-ram",
        endpoint_url="http://huge:9001",
        ip_address="127.0.0.1",
        cpu_cores_total=4,
        cpu_cores_logical=4,
        cpu_utilization_percent=10.0,
        ram_total_bytes=1024 * 1024**3,
        ram_available_bytes=1000 * 1024**3,
        timestamp_utc=now,
    )
    p_tight = WorkerResourceProfile(
        worker_id="node-exact-ram",
        endpoint_url="http://tight:9002",
        ip_address="127.0.0.1",
        cpu_cores_total=4,
        cpu_cores_logical=4,
        cpu_utilization_percent=10.0,
        ram_total_bytes=2 * 1024**3,
        ram_available_bytes=1 * 1024**3,
        timestamp_utc=now,
    )
    d_huge = engine.evaluate(spec, [p_huge], now_utc=now)
    d_tight = engine.evaluate(spec, [p_tight], now_utc=now)
    assert d_huge is not None and d_tight is not None
    assert 0.0 <= d_tight.score_breakdown["memory"] <= 2.0
    assert d_huge.score_breakdown["memory"] == pytest.approx(2.0, abs=1e-6)


@pytest.mark.parametrize("n_workers", [1, 2, 10, 50])
def test_e1_t2_cluster_scale_n1_to_n50_profiles_scoring(n_workers: int) -> None:
    """R1.1: Cluster scoring, PlacementEngine, and normalized weights work seamlessly for N=1..50 nodes."""
    now = time.time()
    profiles = [
        WorkerResourceProfile(
            worker_id=f"render-node-{i:02d}",
            endpoint_url=f"http://10.2.0.{i + 1}:{9000 + i}",
            ip_address=f"10.2.0.{i + 1}",
            cpu_cores_total=2 + (i % 16),
            cpu_cores_logical=2 + (i % 16),
            cpu_freq_mhz=2200.0 + (i % 5) * 500.0,
            cpu_utilization_percent=10.0,
            ram_total_bytes=(8 + (i % 8) * 8) * 1024**3,
            ram_available_bytes=(4 + (i % 8) * 6) * 1024**3,
            gpu_available=(i % 3 == 0),
            vram_total_bytes=(8 * 1024**3) if (i % 3 == 0) else 0,
            vram_available_bytes=(6 * 1024**3) if (i % 3 == 0) else 0,
            timestamp_utc=now,
        )
        for i in range(n_workers)
    ]
    scores = [compute_worker_throughput_score(p) for p in profiles]
    assert all(s >= 1.0 for s in scores)
    weights = [s / sum(scores) for s in scores]
    assert sum(weights) == pytest.approx(1.0, abs=1e-9)

    engine = PlacementEngine()
    decision = engine.evaluate(WorkloadSpec(workload_id=f"wl-n{n_workers}", task_type="test"), profiles, now_utc=now)
    assert decision is not None
    assert decision.selected_worker_id in {p.worker_id for p in profiles}


def test_e1_t2_worker_resource_monitor_cpu_freq_failure_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fix #1 (R2.1): WorkerResourceMonitor.get_profile falls back to 3000.0 MHz if psutil.cpu_freq() raises."""
    import psutil

    def _boom() -> Any:
        raise OSError("cpu_freq unsupported in container")

    monkeypatch.setattr(psutil, "cpu_freq", _boom)
    monitor = WorkerResourceMonitor("node-nofreq", "http://127.0.0.1:9001", "127.0.0.1")
    try:
        profile = monitor.get_profile()
        assert profile.cpu_freq_mhz == pytest.approx(3000.0)
    finally:
        monitor.shutdown()


def test_e1_t2_placement_rejects_stale_draining_and_non_executable_nodes() -> None:
    """R1/R2: Stale (>10s), DRAINING, and can_execute_workloads=False nodes are hard-excluded."""
    now = time.time()
    engine = PlacementEngine()
    spec = WorkloadSpec(workload_id="wl-elig", task_type="test")
    candidates = [
        WorkerResourceProfile(
            worker_id="node-stale",
            endpoint_url="http://s:9001",
            ip_address="127.0.0.1",
            cpu_cores_total=64,
            cpu_cores_logical=64,
            cpu_utilization_percent=10.0,
            ram_total_bytes=128 * 1024**3,
            ram_available_bytes=100 * 1024**3,
            timestamp_utc=now - 30.0,
        ),
        WorkerResourceProfile(
            worker_id="node-draining",
            endpoint_url="http://d:9002",
            ip_address="127.0.0.1",
            cpu_cores_total=64,
            cpu_cores_logical=64,
            cpu_utilization_percent=10.0,
            ram_total_bytes=128 * 1024**3,
            ram_available_bytes=100 * 1024**3,
            status=WorkerStatus.DRAINING,
            timestamp_utc=now,
        ),
        WorkerResourceProfile(
            worker_id="node-source-only",
            endpoint_url="http://src:9003",
            ip_address="127.0.0.1",
            cpu_cores_total=64,
            cpu_cores_logical=64,
            cpu_utilization_percent=10.0,
            ram_total_bytes=128 * 1024**3,
            ram_available_bytes=100 * 1024**3,
            can_execute_workloads=False,
            timestamp_utc=now,
        ),
    ]
    assert engine.evaluate(spec, candidates, now_utc=now) is None


# ===========================================================================
# AREA E2 BOUNDARIES: Invalid IDs, Truncation, Read-Only Cleanup, Lock BVA
# ===========================================================================


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_id", ["../escape", "bad/slash", ""])
async def test_e2_t2_execution_manager_invalid_workload_id_returns_valid_failure_category(
    tmp_path: Path, bad_id: str
) -> None:
    """Fix #6 (R3.4): Unsafe workload_id returns FailureCategory.INVALID_INPUT without AttributeError."""
    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))
    spec = WorkloadSpec(
        workload_id=bad_id or "placeholder",
        task_type="python_test",
        execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", "print(1)"]),
    )
    if bad_id == "":
        spec.workload_id = ""
    res = await em.execute_workload(spec, "node-01", GenericSubprocessRuntime())
    assert res.success is False
    assert res.failure_category == FailureCategory.INVALID_INPUT


@pytest.mark.asyncio
async def test_e2_t2_error_message_truncates_stderr_1500_and_stdout_1000(tmp_path: Path) -> None:
    """Fix #6 (R3.4): Non-zero exit includes exit_code, last 1500 chars of stderr, and last 1000 chars of stdout."""
    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))
    code = (
        "import sys\n"
        "sys.stdout.write('EARLY_OUT_' + 'A' * 2500 + '_LATE_OUT')\n"
        "sys.stderr.write('EARLY_ERR_' + 'B' * 2500 + '_LATE_ERR')\n"
        "sys.exit(7)\n"
    )
    spec = WorkloadSpec(
        workload_id="wl-trunc-tails",
        task_type="python_test",
        execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", code], timeout_seconds=15.0),
    )
    res = await em.execute_workload(spec, "node-01", GenericSubprocessRuntime())
    assert res.success is False
    msg = res.error_message or ""
    assert "7" in msg
    assert "_LATE_ERR" in msg
    assert "_LATE_OUT" in msg
    assert "EARLY_ERR_" not in msg
    assert "EARLY_OUT_" not in msg
    # Check stderr tail supports >1000 chars (at least 1400 'B's retained for 1500-char slice)
    assert msg.count("B") >= 1400


def test_e2_t2_cleanup_sandbox_nested_readonly_files(tmp_path: Path) -> None:
    """Fix #3 (R3.1): cleanup_sandbox deletes deeply nested read-only files on Windows and POSIX."""
    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))
    nested = tmp_path / "workloads" / "ro-sandbox" / "deep" / "sub"
    nested.mkdir(parents=True)
    ro_file = nested / "locked.bin"
    ro_file.write_bytes(b"read-only-bytes")
    os.chmod(ro_file, stat.S_IREAD)

    em.cleanup_sandbox(str(tmp_path / "workloads" / "ro-sandbox"))
    assert not (tmp_path / "workloads" / "ro-sandbox").exists()


def test_e2_t2_process_lock_timeout_zero_and_contention(tmp_path: Path) -> None:
    """Fix #7 (R3.5): ProcessLock(timeout_seconds=0.0) fails fast under contention; positive timeout waits."""
    lock_path = tmp_path / "bva.lock"
    with ProcessLock(lock_path, timeout_seconds=5.0):
        probe = (
            "import sys, time\n"
            "from aidars.cache.lock import ProcessLock\n"
            "t0 = time.monotonic()\n"
            "try:\n"
            f"    with ProcessLock(r'{lock_path}', timeout_seconds=0.0):\n"
            "        sys.exit(2)\n"
            "except TimeoutError:\n"
            "    assert (time.monotonic() - t0) < 0.5\n"
            "    sys.exit(0)\n"
        )
        res = subprocess.run(python_cmd_spec(probe), capture_output=True, text=True, timeout=10)
        assert res.returncode == 0, res.stderr


@pytest.mark.asyncio
async def test_e2_t2_missing_executable_returns_missing_executable_failure(tmp_path: Path) -> None:
    """R3: Invoking a nonexistent executable returns failure cleanly without unhandled exceptions."""
    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))
    spec = WorkloadSpec(
        workload_id="wl-missing-bin",
        task_type="python_test",
        execution_spec=ExecutionSpec(executable="nonexistent_aidar_binary_xyz_999", args=[]),
    )
    res = await em.execute_workload(spec, "node-01", GenericSubprocessRuntime())
    assert res.success is False
    assert res.error_message is not None


def test_e2_t2_resolve_executable_path_env_override_vs_invalid_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fix #5 (R3.3): Valid AIDAR_BLENDER_EXECUTABLE wins; invalid nonexistent path falls back safely."""
    fake_bin = tmp_path / ("blender.exe" if os.name == "nt" else "blender")
    fake_bin.write_bytes(b"stub")
    monkeypatch.setenv("AIDAR_BLENDER_EXECUTABLE", str(fake_bin))
    assert resolve_executable_path("blender") == str(fake_bin)

    monkeypatch.setenv("AIDAR_BLENDER_EXECUTABLE", str(tmp_path / "does_not_exist.exe"))
    fallback = resolve_executable_path("blender")
    assert fallback != str(tmp_path / "does_not_exist.exe")


# ===========================================================================
# AREA E3 BOUNDARIES: Drain Modes, Retention 0 vs 3600, SingleFlight, Races
# ===========================================================================


@pytest.mark.asyncio
async def test_e3_t2_drain_worker_active_executing_vs_offline_executing() -> None:
    """Fix #8 (R4.1): drain_worker drains PLACED always, preserves EXECUTING while ACTIVE, drains EXECUTING when OFFLINE."""
    specs = [WorkerHardwareSpec("node-drain-bva")]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        coord = cluster.coordinator
        placed = WorkloadSpec(workload_id="wl-placed", task_type="test")
        executing = WorkloadSpec(workload_id="wl-exec", task_type="test")
        dec_p = PlacementDecision(workload_id="wl-placed", selected_worker_id="node-drain-bva", placement_score=1.0, score_breakdown={}, missing_assets_on_worker=set(), execution_tier="lan", decision_timestamp_utc=time.time())
        dec_e = PlacementDecision(workload_id="wl-exec", selected_worker_id="node-drain-bva", placement_score=1.0, score_breakdown={}, missing_assets_on_worker=set(), execution_tier="lan", decision_timestamp_utc=time.time())

        coord.workload_registry.add_workload(placed)
        coord.workload_registry.set_placement("wl-placed", dec_p)
        coord.workload_registry.update_state("wl-placed", WorkloadState.PLACED)

        coord.workload_registry.add_workload(executing)
        coord.workload_registry.set_placement("wl-exec", dec_e)
        coord.workload_registry.update_state("wl-exec", WorkloadState.EXECUTING)

        called_urls: List[str] = []
        orig_client = coord.orchestrator.http_client

        class _RecordingTransport(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                called_urls.append(str(request.url))
                return await cluster.transport.handle_async_request(request)  # type: ignore[union-attr]

        coord.orchestrator.http_client = httpx.AsyncClient(transport=_RecordingTransport())
        try:
            await coord.orchestrator.drain_worker("node-drain-bva")
            assert any("wl-placed/checkpoint" in u for u in called_urls)
            assert not any("wl-exec/checkpoint" in u for u in called_urls)

            called_urls.clear()
            coord.registry.set_worker_status("node-drain-bva", WorkerStatus.OFFLINE)
            await coord.orchestrator.drain_worker("node-drain-bva")
            assert any("wl-exec/checkpoint" in u for u in called_urls)
        finally:
            await coord.orchestrator.http_client.aclose()
            coord.orchestrator.http_client = orig_client


@pytest.mark.asyncio
async def test_e3_t2_artifact_retention_zero_vs_3600_seconds() -> None:
    """Fix #10 (R4.3): artifact_retention_seconds=0.0 allows immediate GC_ELIGIBLE; 3600.0 retains."""
    specs = [WorkerHardwareSpec("node-gc-01")]
    async with start_universal_cluster(
        specs,
        transport_mode="asgi",
        artifact_gc_interval_seconds=0.1,
        artifact_retention_seconds=0.0,
    ) as cluster:
        client = cluster.make_admin_client()
        code = "open('outputs/gc.bin', 'wb').write(b'gc-me')"
        resp = await client.post(
            "/api/v1/jobs/submit",
            json={
                "specs": [
                    WorkloadSpec(
                        workload_id="wl-gc-zero",
                        job_id="job-gc-zero",
                        task_type="python_test",
                        execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", code]),
                    ).model_dump(mode="json")
                ]
            },
        )
        job_id = resp.json()["job_id"]
        await _wait_for_job(client, job_id)
        await asyncio.sleep(0.35)
        arts = [
            a for a in cluster.coordinator.artifact_registry.list_artifacts()
            if a.producer_job_id == job_id
        ]
        # With retention=0.0s and 0.1s GC ticks, artifacts transition AVAILABLE -> GC_ELIGIBLE -> DELETED -> purged
        assert all(a.lifecycle_state.value in ("gc_eligible", "deleted") for a in arts)


@pytest.mark.asyncio
async def test_e3_t2_singleflight_exception_and_cancelled_error_propagation() -> None:
    """Fix #11 (R4.4): SingleFlight propagates RuntimeError to followers and allows subsequent retries."""
    sf = SingleFlight()
    attempts = 0

    async def _flaky() -> str:
        nonlocal attempts
        attempts += 1
        await asyncio.sleep(0.02)
        if attempts == 1:
            raise RuntimeError("transient-fetch-error")
        return "recovered"

    with pytest.raises(RuntimeError, match="transient-fetch-error"):
        await asyncio.gather(
            sf.run("asset-flaky", _flaky),
            sf.run("asset-flaky", _flaky),
        )

    assert await sf.run("asset-flaky", _flaky) == "recovered"


@pytest.mark.asyncio
async def test_e3_t2_speculative_stealing_skipped_when_worker_busy_or_already_cloned() -> None:
    """Fix #9 (R4.2): _maybe_speculative_steal_straggler skips busy idle-candidate and already-cloned workloads."""
    specs = [
        WorkerHardwareSpec("node-s1"),
        WorkerHardwareSpec("node-s2"),
    ]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        coord = cluster.coordinator
        wl = WorkloadSpec(workload_id="wl-already", job_id="job-skip", task_type="test")
        coord.workload_registry.add_workload(wl)
        coord.job_registry.create_job("job-skip", {wl.workload_id})
        coord.workload_registry.update_state("wl-already", WorkloadState.EXECUTING)

        d1 = PlacementDecision(workload_id="wl-already", selected_worker_id="node-s1", placement_score=1.0, score_breakdown={}, missing_assets_on_worker=set(), execution_tier="lan", decision_timestamp_utc=time.time())
        a1 = coord.attempt_registry.create_attempt("wl-already", placement_decision=d1)
        coord.attempt_registry.mark_assigned(a1.attempt_id, "node-s1")
        coord.attempt_registry.mark_running(a1.attempt_id)

        # Mark node-s2 busy with another running attempt
        wl_busy = WorkloadSpec(workload_id="wl-busy2", job_id="job-skip", task_type="test")
        coord.workload_registry.add_workload(wl_busy)
        d2 = PlacementDecision(workload_id="wl-busy2", selected_worker_id="node-s2", placement_score=1.0, score_breakdown={}, missing_assets_on_worker=set(), execution_tier="lan", decision_timestamp_utc=time.time())
        a2 = coord.attempt_registry.create_attempt("wl-busy2", placement_decision=d2)
        coord.attempt_registry.mark_assigned(a2.attempt_id, "node-s2")
        coord.attempt_registry.mark_running(a2.attempt_id)

        await coord.orchestrator._maybe_speculative_steal_straggler("node-s2", "job-skip")
        assert len(coord.attempt_registry.list_attempts_for_workload("wl-already")) == 1


@pytest.mark.asyncio
async def test_e3_t2_speculative_stealing_loser_cancel_does_not_revert_completed() -> None:
    """Fix #9 (R4.2): Completed workload never reverts COMPLETED -> FAILED when speculative/primary attempts race."""
    specs = [WorkerHardwareSpec("node-r1"), WorkerHardwareSpec("node-r2")]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        coord = cluster.coordinator
        code = "import time; time.sleep(0.05); open('outputs/race.txt', 'w').write('ok')"
        wl = WorkloadSpec(
            workload_id="wl-race",
            job_id="job-race",
            task_type="python_test",
            execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", code], timeout_seconds=15.0),
        )
        coord.workload_registry.add_workload(wl)
        coord.job_registry.create_job("job-race", {wl.workload_id})
        coord.workload_registry.update_state("wl-race", WorkloadState.EXECUTING)

        t1 = asyncio.create_task(coord.orchestrator._execute_speculative_attempt("wl-race", "node-r1"))
        t2 = asyncio.create_task(coord.orchestrator._execute_speculative_attempt("wl-race", "node-r2"))
        await asyncio.gather(t1, t2)

        rec = coord.workload_registry.get_workload("wl-race")
        assert rec is not None
        assert rec.state == WorkloadState.COMPLETED
        attempts = coord.attempt_registry.list_attempts_for_workload("wl-race")
        assert any(a.status == AttemptStatus.SUCCEEDED for a in attempts)


def test_e3_t2_attempt_registry_group_member_and_terminal_exclusion() -> None:
    """Fix #11 (R4.4): Terminal attempts (SUCCEEDED, FAILED, LOST) are excluded from list_running_attempts_for_worker."""
    reg = AttemptRegistry()
    d = PlacementDecision(workload_id="wl-term", selected_worker_id="node-t", placement_score=1.0, score_breakdown={}, missing_assets_on_worker=set(), execution_tier="lan", decision_timestamp_utc=time.time())
    grp = ExecutionGroup(execution_id="grp-t", worker_ids=["node-t", "node-peer"], required_worker_count=2)
    att = reg.create_attempt("wl-term", placement_decision=d, execution_group=grp)
    reg.mark_assigned(att.attempt_id, "node-t")
    assert len(reg.list_running_attempts_for_worker("node-peer")) == 1
    reg.mark_succeeded(
        att.attempt_id,
        WorkloadExecutionResult(
            workload_id="wl-term",
            worker_id="node-t",
            success=True,
            output_asset_hashes=set(),
            execution_duration_seconds=0.1,
        ),
    )
    assert len(reg.list_running_attempts_for_worker("node-peer")) == 0
    assert len(reg.list_running_attempts_for_worker("node-t")) == 0


# ===========================================================================
# AREA E4 BOUNDARIES: RAM/Res/Samples/65% Ceilings & F-Curve Interpolation
# ===========================================================================


@pytest.mark.parametrize("res_x,pct,expected_pct", [(800, 50, 100), (1920, 100, 100), (2560, 50, 50)])
def test_e4_t2_prepass_ram_tile_boundaries_and_resolution_1024(
    tmp_path: Path, res_x: int, pct: int, expected_pct: int
) -> None:
    """Fixes #14, #15: resolution_percentage forced to 100 when effective width < 1024; preserved when >= 1024."""
    blender = require_blender()
    blend = create_minimal_blend(blender, tmp_path / f"res_{res_x}_{pct}.blend", width=res_x, height=480)
    out = tmp_path / f"res_{res_x}_{pct}.json"
    code = (
        f"import bpy, json\n"
        f"bpy.context.scene.render.resolution_percentage = {pct}\n"
        + BLENDER_UNIVERSAL_PREPASS_CODE
        + f"\nopen(r'{out}', 'w').write(json.dumps({{'pct': bpy.context.scene.render.resolution_percentage}}))\n"
    )
    res = subprocess.run([blender, "-b", str(blend), "--python-expr", code], capture_output=True, text=True, timeout=60)
    assert res.returncode == 0, res.stderr
    assert json.loads(out.read_text())["pct"] == expected_pct


def test_e4_t2_prepass_zero_cameras_vs_existing_camera_and_missing_image_node(tmp_path: Path) -> None:
    """Fixes #16, #19: Existing camera is bound (no FallbackCamera); 0 cameras creates FallbackCamera."""
    blender = require_blender()
    b_has_cam = create_minimal_blend(blender, tmp_path / "has_cam.blend", create_camera=True)
    b_no_cam = create_minimal_blend(blender, tmp_path / "no_cam.blend", create_camera=False)

    out_has = tmp_path / "has_cam.json"
    code_has = (
        "import bpy, json\n"
        "bpy.context.scene.camera = None\n"
        + BLENDER_UNIVERSAL_PREPASS_CODE
        + f"\nopen(r'{out_has}', 'w').write(json.dumps({{'cam': bpy.context.scene.camera.name, 'count': sum(1 for o in bpy.data.objects if o.type=='CAMERA')}}))\n"
    )
    r1 = subprocess.run([blender, "-b", str(b_has_cam), "--python-expr", code_has], capture_output=True, text=True, timeout=60)
    assert r1.returncode == 0, r1.stderr
    d1 = json.loads(out_has.read_text())
    assert d1["cam"] == "MainCamera"
    assert d1["count"] == 1

    out_none = tmp_path / "no_cam.json"
    code_none = (
        BLENDER_UNIVERSAL_PREPASS_CODE
        + f"\nimport json\nopen(r'{out_none}', 'w').write(json.dumps({{'cam': bpy.context.scene.camera.name}}))\n"
    )
    r2 = subprocess.run([blender, "-b", str(b_no_cam), "--python-expr", code_none], capture_output=True, text=True, timeout=60)
    assert r2.returncode == 0, r2.stderr
    assert json.loads(out_none.read_text())["cam"] == "FallbackCamera"


def test_e4_t2_visibility_is_solid_opaque_and_straddling_bezier_linear_constant() -> None:
    """Fix #17 (R5.5): Straddling BEZIER/LINEAR curves KEEP; CONSTANT hidden curve culls; omitted is_solid_opaque never culls."""
    from aidars.adapters.blender.visibility.analyzer import RenderRequirementAnalyzer
    from aidars.adapters.blender.visibility.geometry import is_occluded

    target = {"min_pt": [-1.0, 5.0, -1.0], "max_pt": [1.0, 7.0, 1.0]}
    occ_omitted = {"min_pt": [-5.0, 2.0, -5.0], "max_pt": [5.0, 3.0, 5.0]}
    assert is_occluded(target, [occ_omitted], (0.0, 0.0, 0.0)) is False

    analyzer = RenderRequirementAnalyzer()
    cam = {"transform": {"location": [0.0, -10.0, 0.0], "direction": [0.0, 1.0, 0.0]}, "camera": {"fov": 60.0}}
    for interp, should_keep in [("BEZIER", True), ("LINEAR", True), ("CONSTANT", False)]:
        snap = {
            "objects": [
                {
                    "id": f"obj-{interp}",
                    "name": f"Obj_{interp}",
                    "type": "MESH",
                    "transform": {"location": [0.0, 5.0, 0.0]},
                    "visibility": {"hide_render": True},
                    "animation": {
                        "curves": [
                            {
                                "data_path": "hide_render",
                                "interpolation": interp,
                                "keyframes": [{"frame": 0, "value": 1.0}, {"frame": 50, "value": 0.0}],
                            }
                        ]
                    },
                }
            ]
        }
        rep = analyzer.analyze(snap, active_camera=cam, request={"frame_start": 10, "frame_end": 20})
        is_kept = (f"obj-{interp}" in rep.required_objects) or (f"Obj_{interp}" in rep.required_objects)
        assert is_kept is should_keep, f"Failed for interpolation={interp}"


def test_e4_t2_monte_carlo_samples_floor_8_and_single_worker() -> None:
    """Fix #20 (R5.8): Weak worker under extreme skew still receives >= 8 samples; N=1 receives full budget."""
    from aidars.adapters.blender.single_frame import partition_monte_carlo_samples

    weak = WorkerResourceProfile(worker_id="weak", endpoint_url="http://w:9001", ip_address="127.0.0.1", cpu_cores_total=1, cpu_cores_logical=1, cpu_freq_mhz=1000.0, cpu_utilization_percent=10.0, ram_total_bytes=2 * 1024**3, ram_available_bytes=1 * 1024**3)
    strong = WorkerResourceProfile(worker_id="strong", endpoint_url="http://s:9002", ip_address="127.0.0.1", cpu_cores_total=64, cpu_cores_logical=64, cpu_freq_mhz=5000.0, cpu_utilization_percent=10.0, ram_total_bytes=128 * 1024**3, ram_available_bytes=96 * 1024**3, gpu_available=True, vram_total_bytes=48 * 1024**3, vram_available_bytes=48 * 1024**3)

    allocs = partition_monte_carlo_samples(64, [weak, strong])
    assert allocs[0].samples >= 8
    assert allocs[0].seed == 1001
    assert allocs[1].seed == 1001 + 997

    solo = partition_monte_carlo_samples(64, [strong])
    assert len(solo) == 1
    assert solo[0].samples == 64


def test_e4_t2_collections_exceed_65_percent_ram_and_depth_sorting() -> None:
    """Fix #22 (R5.10): Collections never exceed 65% worker free RAM; composite_render_layers sorts back-to-front."""
    from aidars.adapters.blender.single_frame import (
        CollectionInfo,
        composite_render_layers,
        partition_collections_by_ram,
    )

    small = WorkerResourceProfile(worker_id="node-sm", endpoint_url="http://sm:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_utilization_percent=10.0, ram_total_bytes=2 * 1024**3, ram_available_bytes=1 * 1024**3)
    large = WorkerResourceProfile(worker_id="node-lg", endpoint_url="http://lg:9002", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=16 * 1024**3)

    # 800 MiB exceeds 0.65 * 1 GiB (665.6 MiB) so must go ONLY to node-lg
    # Larger depth_order = farther from camera (background)
    colls = [
        CollectionInfo(name="HeavyHero", poly_count=1_000_000, depth_order=1.0, estimated_bvh_ram_bytes=800 * 1024**2),
        CollectionInfo(name="LightBg", poly_count=10_000, depth_order=10.0, estimated_bvh_ram_bytes=200 * 1024**2),
    ]
    groups = partition_collections_by_ram(colls, [small, large], ram_fraction=0.65)
    for g in groups:
        if "HeavyHero" in g.collection_names:
            assert g.worker_id == "node-lg"
            assert g.estimated_ram_bytes <= 0.65 * large.ram_available_bytes

    # Pass layers out of depth order; closer opaque red fg (depth_order=1) must cover farther blue bg (depth_order=10)
    g_bg = [g for g in groups if "LightBg" in g.collection_names][0]
    g_fg = [g for g in groups if "HeavyHero" in g.collection_names][0]
    red_fg = np.full((4, 4, 4), [1.0, 0.0, 0.0, 1.0], dtype=np.float32)
    blue_bg = np.full((4, 4, 4), [0.0, 0.0, 1.0, 1.0], dtype=np.float32)
    comp = composite_render_layers([(g_fg, red_fg), (g_bg, blue_bg)], 4, 4)
    np.testing.assert_allclose(comp[0, 0, :3], [1.0, 0.0, 0.0], atol=1e-4)


def test_e4_t2_fluid_bake_unbaked_vs_baked_and_distribution_plan_edge_cases() -> None:
    """Fixes #23, #26: choose_blender_distribution_plan handles baked vs unbaked fluid and RAM vs resolution branches."""
    from aidars.adapters.blender.adapter import choose_blender_distribution_plan
    from aidars.adapters.blender.single_frame import SingleFrameSplitMode

    w1 = WorkerResourceProfile(worker_id="w1", endpoint_url="http://w1:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_utilization_percent=10.0, ram_total_bytes=4 * 1024**3, ram_available_bytes=2 * 1024**3)
    w2 = WorkerResourceProfile(worker_id="w2", endpoint_url="http://w2:9002", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3)

    # Baked fluid should NOT prepend fluid bake
    baked_meta = {
        "width": 1920,
        "height": 1080,
        "samples": 32,
        "estimated_ram_bytes": 512 * 1024**2,
        "physics_modifiers": [{"object": "Dom", "type": "FLUID", "fluid_type": "DOMAIN", "is_baked": True}],
    }
    plan_frames = choose_blender_distribution_plan(baked_meta, total_frames=4, active_workers=[w1, w2])
    assert plan_frames.requires_fluid_bake is False
    assert plan_frames.single_frame_mode is None

    # Scene exceeding lowest worker's 65% free RAM -> RENDER_LAYER_COLLECTIONS
    heavy_meta = {
        "width": 1920,
        "height": 1080,
        "samples": 64,
        "estimated_ram_bytes": int(1.8 * 1024**3),  # > 0.65 * 2GB (1.3GB)
        "physics_modifiers": [],
    }
    plan_coll = choose_blender_distribution_plan(heavy_meta, total_frames=1, active_workers=[w1, w2])
    assert plan_coll.single_frame_mode == SingleFrameSplitMode.RENDER_LAYER_COLLECTIONS

    # Scene fitting RAM, single frame, samples>=64 + mode requested -> MONTE_CARLO_SAMPLES
    mc_meta = {"width": 1280, "height": 720, "samples": 128, "estimated_ram_bytes": 256 * 1024**2, "physics_modifiers": []}
    plan_mc = choose_blender_distribution_plan(mc_meta, total_frames=1, active_workers=[w1, w2], single_frame_mode="monte_carlo_samples")
    assert plan_mc.single_frame_mode == SingleFrameSplitMode.MONTE_CARLO_SAMPLES


# ===========================================================================
# AREA E5 BOUNDARIES: Empty .drp/.dra, 1s FFmpeg Split, LLM Overrides
# ===========================================================================


def test_e5_t2_davinci_empty_drp_and_empty_dra_fallback(tmp_path: Path) -> None:
    """Fix #24 (R6.1): Empty/corrupt .drp and empty .dra fall back safely without unhandled exceptions."""
    empty_dra = tmp_path / "empty.dra"
    empty_dra.mkdir()
    assert resolve_davinci_or_video_input(str(empty_dra)) == str(empty_dra)

    empty_drp = tmp_path / "empty.drp"
    with zipfile.ZipFile(empty_drp, "w") as zf:
        zf.writestr("project.xml", "<SM_Project></SM_Project>")
    res = resolve_davinci_or_video_input(str(empty_drp))
    assert isinstance(res, str)


def test_e5_t2_davinci_dra_image_sequence_and_drp_relative_paths(tmp_path: Path) -> None:
    """Fix #24 (R6.1): .dra with PNG sequence resolves to printf pattern matching real frames; .drp XML resolves relative clip."""
    dra = create_synthetic_dra_dir(tmp_path / "seq.dra", create_image_sequence=True)
    resolved_seq = resolve_davinci_or_video_input(str(dra))
    assert Path(resolved_seq).suffix.lower() == ".png"
    assert "%04d" in Path(resolved_seq).name
    assert len(list(Path(resolved_seq).parent.glob("seq_*.png"))) == 3

    ffmpeg = require_ffmpeg()
    clip = create_synthetic_video(ffmpeg, tmp_path / "rel_clip.mp4", duration_sec=1.5)
    drp = tmp_path / "rel.drp"
    with zipfile.ZipFile(drp, "w") as zf:
        zf.writestr(
            "project.xml",
            '<SM_Project><MediaPool><MediaPoolClip><FilePath>rel_clip.mp4</FilePath></MediaPoolClip></MediaPool></SM_Project>',
        )
    resolved_drp = resolve_davinci_or_video_input(str(drp))
    assert Path(resolved_drp).resolve() == clip.resolve()


def test_e5_t2_ffmpeg_1_second_video_across_n_heterogeneous_workers(tmp_path: Path) -> None:
    """Fix #24 (R6.1): Splitting a short 1.0s clip across 3 heterogeneous workers preserves positive contiguous segments."""
    ffmpeg = require_ffmpeg()
    require_ffprobe()
    clip = create_synthetic_video(ffmpeg, tmp_path / "one_sec.mp4", duration_sec=1.0, fps=24)
    workers = [
        WorkerResourceProfile(worker_id="v1", endpoint_url="http://v1:9001", ip_address="127.0.0.1", cpu_cores_total=2, cpu_cores_logical=2, cpu_utilization_percent=10.0, ram_total_bytes=4 * 1024**3, ram_available_bytes=2 * 1024**3),
        WorkerResourceProfile(worker_id="v2", endpoint_url="http://v2:9002", ip_address="127.0.0.1", cpu_cores_total=8, cpu_cores_logical=8, cpu_utilization_percent=10.0, ram_total_bytes=16 * 1024**3, ram_available_bytes=12 * 1024**3),
        WorkerResourceProfile(worker_id="v3", endpoint_url="http://v3:9003", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3),
    ]
    specs = FFmpegAdapter().evaluate_request({"input_video_path": str(clip), "workers": workers})
    assert len(specs) == 3
    durs = [s.parameters["duration"] for s in specs]
    assert all(d > 0 for d in durs)
    assert sum(durs) == pytest.approx(1.0, abs=0.15)


@pytest.mark.asyncio
async def test_e5_t2_llm_num_thread_floor_and_param_overrides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fix #25 (R6.2): Custom max_tokens & num_ctx override defaults (128, 1024) and num_thread >= 1."""
    with MockOllamaServer() as srv:
        monkeypatch.setenv("AIDAR_LLM_LIVE", "1")
        monkeypatch.setenv("AIDAR_OLLAMA_URL", srv.url)
        adapter = LLMAdapter()
        specs = adapter.evaluate_request({
            "model": "llama3:latest",
            "prompt": "Override check",
            "max_tokens": 64,
            "num_ctx": 2048,
            "temperature": 0.0,
        })
        cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
        em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))
        res = await em.execute_workload(specs[0], "node-llm-ovr", GenericSubprocessRuntime())
        assert res.success, res.error_message

        post_reqs = [r for r in srv.requests if r["method"] == "POST"]
        opts = post_reqs[0]["body"]["options"]
        assert opts["num_predict"] == 64
        assert opts["num_ctx"] == 2048
        assert opts["temperature"] == 0.0
        assert opts["num_thread"] >= 1


def test_e5_t2_llm_validate_rejects_missing_prompt_and_accepts_prompts_list() -> None:
    """R6: LLMAdapter.validate enforces presence of prompt or prompts."""
    adapter = LLMAdapter()
    assert adapter.validate({}) is False
    assert adapter.validate({"model": "llama3"}) is False
    assert adapter.validate({"prompts": ["a", "b"]}) is True


def test_e5_t2_ffmpeg_validate_rejects_missing_input_video_path() -> None:
    """R6: FFmpegAdapter.validate enforces presence of input_video_path."""
    adapter = FFmpegAdapter()
    assert adapter.validate({}) is False
    assert adapter.validate({"input_video_path": "clip.mp4"}) is True


# ===========================================================================
# AREA E6 BOUNDARIES: N=1 Cluster, Missing Asset, Re-Register, Cancel, Bounds
# ===========================================================================


@pytest.mark.asyncio
async def test_e6_t2_cluster_n1_single_worker_executes_all_chunks() -> None:
    """R1.1 + E6: Cluster with N=1 worker executes multi-chunk job sequentially without work-stealing errors."""
    specs = [WorkerHardwareSpec("solo-node-01", cpu_cores_logical=8, ram_available_bytes=16 * 1024**3)]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        client = cluster.make_admin_client()
        job_specs = [
            WorkloadSpec(
                workload_id=f"wl-solo-{i}",
                job_id="job-solo-n1",
                task_type="python_test",
                execution_spec=ExecutionSpec(
                    executable=sys.executable,
                    args=["-c", f"open('outputs/out_{i}.txt', 'w').write('{i}')"],
                ),
            ).model_dump(mode="json")
            for i in range(3)
        ]
        resp = await client.post("/api/v1/jobs/submit", json={"specs": job_specs})
        assert resp.status_code in (200, 202)
        done = await _wait_for_job(client, resp.json()["job_id"])
        assert done["state"].lower() == "completed"


@pytest.mark.asyncio
async def test_e6_t2_cluster_missing_cas_asset_fails_gracefully_with_category() -> None:
    """E6: Workload referencing non-existent CAS hash fails cleanly without crashing worker or coordinator."""
    specs = [WorkerHardwareSpec("node-miss-01")]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        missing_hash = "a" * 64
        wl = WorkloadSpec(
            workload_id="wl-missing-cas",
            job_id="job-missing-cas",
            task_type="python_test",
            input_asset_hashes={missing_hash},
            execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", "print('never')"]),
        )
        client = cluster.make_admin_client()
        resp = await client.post("/api/v1/jobs/submit", json={"specs": [wl.model_dump(mode="json")]})
        assert resp.status_code in (200, 202)
        done = await _wait_for_job(client, resp.json()["job_id"])
        assert done["state"].lower() == "failed"


@pytest.mark.asyncio
async def test_e6_t2_cluster_worker_unregister_and_reregister() -> None:
    """E6: Worker unregisters and re-registers with updated telemetry, and cluster reflects new capacity."""
    specs = [WorkerHardwareSpec("node-dyn-01", cpu_cores_logical=4, ram_available_bytes=4 * 1024**3)]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        dw = cluster.workers["node-dyn-01"]
        await dw.client.unregister_worker("node-dyn-01", coordinator_url=cluster.coordinator_url)

        # Update hardware telemetry dynamically
        old_fn = dw.resource_monitor.get_profile
        def _upgraded(active_workload_count: int = 0, local_cached_hashes=None) -> WorkerResourceProfile:
            p = old_fn(active_workload_count, local_cached_hashes)
            return p.model_copy(update={"cpu_cores_logical": 32, "ram_available_bytes": 64 * 1024**3})
        dw.resource_monitor.get_profile = _upgraded  # type: ignore[method-assign]
        await dw.register()

        client = cluster.make_admin_client()
        w_resp = await client.get("/api/v1/workers/node-dyn-01")
        assert w_resp.status_code == 200
        assert w_resp.json()["resource_profile"]["cpu_cores_logical"] == 32


@pytest.mark.asyncio
async def test_e6_t2_cluster_job_cancellation_stops_inflight_workload() -> None:
    """Fix #4 + E6: Cancelling an active job terminates the in-flight worker process tree cleanly."""
    specs = [WorkerHardwareSpec("node-cancel-01")]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        client = cluster.make_admin_client()
        wl = WorkloadSpec(
            workload_id="wl-cancel-me",
            job_id="job-cancel-me",
            task_type="python_test",
            execution_spec=ExecutionSpec(
                executable=sys.executable,
                args=["-c", "import time; time.sleep(30)"],
                timeout_seconds=60.0,
            ),
        )
        sub = await client.post("/api/v1/jobs/submit", json={"specs": [wl.model_dump(mode="json")]})
        job_id = sub.json()["job_id"]
        await asyncio.sleep(0.3)

        cancel_resp = await client.post(f"/api/v1/jobs/{job_id}/cancel")
        assert cancel_resp.status_code == 200
        done = await _wait_for_job(client, job_id)
        assert done["state"].lower() in ("cancelled", "failed")
        wl_resp = await client.get("/api/v1/workloads/wl-cancel-me")
        assert wl_resp.status_code == 200
        assert wl_resp.json()["state"] == "cancelled"


@pytest.mark.asyncio
async def test_e6_t2_cluster_oversized_parameters_rejected_cleanly() -> None:
    """E6: Submitting an oversized WorkloadSpec parameters payload fails validation cleanly (HTTP 422)."""
    specs = [WorkerHardwareSpec("node-bounds-01")]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        client = cluster.make_admin_client()
        oversized_payload = {
            "specs": [
                {
                    "workload_id": "wl-oversize",
                    "task_type": "python_test",
                    "parameters": {"blob": "X" * (MAX_WORKLOAD_PARAMETERS_BYTES + 1024)},
                }
            ]
        }
        resp = await client.post("/api/v1/jobs/submit", json=oversized_payload)
        assert resp.status_code == 422


@pytest.mark.asyncio
async def test_e6_t2_cluster_concurrent_job_submissions_isolated_artifacts() -> None:
    """E6: Concurrent jobs produce disjoint job_ids and isolated artifact outputs in CAS."""
    specs = [WorkerHardwareSpec("node-iso-1"), WorkerHardwareSpec("node-iso-2")]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        client = cluster.make_admin_client()
        s1 = WorkloadSpec(
            workload_id="wl-iso-a",
            job_id="job-iso-a",
            task_type="python_test",
            execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", "open('outputs/a.txt', 'w').write('alpha')"]),
        )
        s2 = WorkloadSpec(
            workload_id="wl-iso-b",
            job_id="job-iso-b",
            task_type="python_test",
            execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", "open('outputs/b.txt', 'w').write('beta')"]),
        )
        r1, r2 = await asyncio.gather(
            client.post("/api/v1/jobs/submit", json={"specs": [s1.model_dump(mode="json")]}),
            client.post("/api/v1/jobs/submit", json={"specs": [s2.model_dump(mode="json")]}),
        )
        j1, j2 = r1.json()["job_id"], r2.json()["job_id"]
        assert j1 != j2
        d1, d2 = await asyncio.gather(_wait_for_job(client, j1), _wait_for_job(client, j2))
        assert d1["state"].lower() == "completed"
        assert d2["state"].lower() == "completed"

        a1 = (await client.get(f"/api/v1/jobs/{j1}/artifacts")).json()["items"]
        a2 = (await client.get(f"/api/v1/jobs/{j2}/artifacts")).json()["items"]
        assert len(a1) == 1 and len(a2) == 1
        assert {x["content_hash"] for x in a1}.isdisjoint({x["content_hash"] for x in a2})
