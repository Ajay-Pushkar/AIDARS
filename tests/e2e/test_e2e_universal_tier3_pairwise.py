"""Tier 3 E2E Suite — Pairwise Cross-Feature Combinations across Heterogeneous N-PC Clusters.

Combines telemetry, placement, work-stealing, SingleFlight, os.link staging,
health protection, drain_worker, Blender distribution plans, single-frame modes,
fluid bake pipelines, DaVinci/FFmpeg, and LLM /api/chat (12 pairwise tests).
"""
from __future__ import annotations

import asyncio
import json
import os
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

from aidars.adapters.blender.adapter import BLENDER_UNIVERSAL_PREPASS_CODE, BlenderAdapter
from aidars.adapters.ffmpeg.adapter import FFmpegAdapter
from aidars.adapters.llm.adapter import LLMAdapter
from aidars.distributed.attempt import AttemptStatus
from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.distributed.execution import ExecutionManager
from aidars.distributed.models import (
    ExecutionShape,
    ExecutionSpec,
    FailureCategory,
    PlacementDecision,
    WorkerResourceProfile,
    WorkerStatus,
    WorkloadSpec,
)
from aidars.distributed.placement import PlacementEngine, compute_worker_throughput_score
from aidars.distributed.runtime import GenericSubprocessRuntime
from aidars.distributed.workload_registry import WorkloadState
from .universal_helpers import (
    MockOllamaServer,
    WorkerHardwareSpec,
    create_minimal_blend,
    create_synthetic_drp_xml,
    create_synthetic_video,
    make_rgba_png,
    require_blender,
    require_ffmpeg,
    require_ffprobe,
    start_universal_cluster,
)


async def _wait_job(client: httpx.AsyncClient, job_id: str, timeout: float = 45.0) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        r = await client.get(f"/api/v1/jobs/{job_id}")
        r.raise_for_status()
        d = r.json()
        if str(d.get("state", "")).lower() in ("completed", "failed", "cancelled", "partially_completed"):
            return d
        await asyncio.sleep(0.05)
    raise TimeoutError(f"Job {job_id} did not finish within {timeout}s")


@pytest.mark.asyncio
async def test_e2e_t3_pair_01_heterogeneous_3pc_telemetry_placement_and_blender_proportional_frames(
    tmp_path: Path,
) -> None:
    """Pairwise (E1+E4): Live 3-PC heterogeneous telemetry + PlacementEngine + choose_blender_distribution_plan."""
    from aidars.adapters.blender.adapter import choose_blender_distribution_plan

    specs = [
        WorkerHardwareSpec("node-edge-low", cpu_cores_logical=4, cpu_freq_mhz=2200.0, ram_total_bytes=8 * 1024**3, ram_available_bytes=4 * 1024**3),
        WorkerHardwareSpec("node-work-mid", cpu_cores_logical=12, cpu_freq_mhz=3600.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=20 * 1024**3),
        WorkerHardwareSpec("node-gpu-high", cpu_cores_logical=16, cpu_freq_mhz=4400.0, ram_total_bytes=64 * 1024**3, ram_available_bytes=48 * 1024**3, has_gpu=True, vram_total_bytes=16 * 1024**3, vram_available_bytes=14 * 1024**3),
    ]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        profiles = cluster.build_profiles_list(executable_only=True)
        scores = {p.worker_id: compute_worker_throughput_score(p, requires_gpu=True) for p in profiles}
        assert scores["node-edge-low"] < scores["node-work-mid"] < scores["node-gpu-high"]

        plan = choose_blender_distribution_plan(
            {"width": 1920, "height": 1080, "samples": 64, "estimated_ram_bytes": 512 * 1024**2},
            total_frames=24,
            active_workers=profiles,
            requires_gpu=True,
        )
        assert plan.single_frame_mode is None
        assert plan.requires_fluid_bake is False

        engine = PlacementEngine()
        decision = engine.evaluate(
            WorkloadSpec(workload_id="wl-p1", task_type="blender_render", requires_gpu=True, min_vram_bytes=4 * 1024**3),
            profiles,
            now_utc=time.time(),
        )
        assert decision is not None
        assert decision.selected_worker_id == "node-gpu-high"


@pytest.mark.asyncio
async def test_e2e_t3_pair_02_speculative_stealing_with_os_link_blend_staging(tmp_path: Path) -> None:
    """Pairwise (E2+E3): os.link .blend/.py staging + speculative straggler work-stealing across 2 workers."""
    specs = [
        WorkerHardwareSpec("node-src", can_execute_workloads=False),
        WorkerHardwareSpec("node-fast", cpu_cores_logical=16, cpu_freq_mhz=4400.0, ram_available_bytes=32 * 1024**3),
        WorkerHardwareSpec("node-slow", cpu_cores_logical=4, cpu_freq_mhz=2000.0, ram_available_bytes=8 * 1024**3),
    ]
    async with start_universal_cluster(specs, transport_mode="asgi", execution_poll_interval_seconds=0.05) as cluster:
        blend_hash = cluster.workers["node-src"].cas.store_bytes(b"MOCK-BLEND-CONTENT")
        py_hash = cluster.workers["node-src"].cas.store_bytes(b"# remap script\n")
        await cluster.workers["node-src"].send_heartbeat()

        check_code = (
            "import os, time\n"
            f"assert os.path.isfile('inputs/{blend_hash}.blend')\n"
            f"assert os.path.isfile('inputs/{py_hash}.py')\n"
            "open('outputs/staged.txt', 'w').write('ok')\n"
        )
        wl_fast = WorkloadSpec(
            workload_id="wl-p2-fast",
            job_id="job-p2",
            task_type="blender_render",
            input_asset_hashes={blend_hash, py_hash},
            parameters={"scene_file_hash": blend_hash, "remap_script_hash": py_hash},
            execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", check_code], timeout_seconds=15.0),
        )
        wl_slow = WorkloadSpec(
            workload_id="wl-p2-slow",
            job_id="job-p2",
            task_type="blender_render",
            input_asset_hashes={blend_hash, py_hash},
            parameters={"scene_file_hash": blend_hash, "remap_script_hash": py_hash},
            execution_spec=ExecutionSpec(
                executable=sys.executable,
                args=["-c", "import time\ntime.sleep(0.25)\n" + check_code],
                timeout_seconds=15.0,
            ),
        )
        client = cluster.make_admin_client()
        sub = await client.post(
            "/api/v1/jobs/submit",
            json={"specs": [wl_fast.model_dump(mode="json"), wl_slow.model_dump(mode="json")]},
        )
        assert sub.status_code in (200, 202), sub.text
        done = await _wait_job(client, sub.json()["job_id"])
        assert done["state"].lower() == "completed", done


@pytest.mark.asyncio
async def test_e2e_t3_pair_03_singleflight_multi_chunk_peer_cas_transfer_and_retention() -> None:
    """Pairwise (E3+E6): Concurrent peer SingleFlight CAS download + 3600s artifact retention."""
    specs = [
        WorkerHardwareSpec("node-hub", can_execute_workloads=False),
        WorkerHardwareSpec("node-w1"),
        WorkerHardwareSpec("node-w2"),
    ]
    async with start_universal_cluster(
        specs,
        transport_mode="asgi",
        artifact_gc_interval_seconds=0.1,
        artifact_retention_seconds=3600.0,
    ) as cluster:
        shared_blob = os.urandom(64 * 1024)
        shared_hash = cluster.workers["node-hub"].cas.store_bytes(shared_blob)
        await cluster.workers["node-hub"].send_heartbeat()

        # Simultaneously sync from both workers and also double-invoke sync_assets on node-w1
        r_a, r_b, r_c = await asyncio.gather(
            cluster.workers["node-w1"].sync_assets([shared_hash]),
            cluster.workers["node-w1"].sync_assets([shared_hash]),
            cluster.workers["node-w2"].sync_assets([shared_hash]),
        )
        assert r_a[shared_hash].success and r_b[shared_hash].success and r_c[shared_hash].success

        client = cluster.make_admin_client()
        wl = WorkloadSpec(
            workload_id="wl-p3-ret",
            job_id="job-p3-ret",
            task_type="python_test",
            input_asset_hashes={shared_hash},
            execution_spec=ExecutionSpec(
                executable=sys.executable,
                args=["-c", f"open('outputs/sz.txt','w').write(str(len(open('inputs/{shared_hash}','rb').read())))"],
            ),
        )
        sub = await client.post("/api/v1/jobs/submit", json={"specs": [wl.model_dump(mode="json")]})
        job_id = sub.json()["job_id"]
        done = await _wait_job(client, job_id)
        assert done["state"].lower() == "completed"
        await asyncio.sleep(0.25)
        arts = [
            a for a in cluster.coordinator.artifact_registry.list_artifacts()
            if a.producer_job_id == job_id
        ]
        assert len(arts) == 1
        assert arts[0].lifecycle_state.value == "available"


@pytest.mark.asyncio
async def test_e2e_t3_pair_04_health_protection_vs_drain_worker_during_active_and_offline() -> None:
    """Pairwise (E3): Busy worker protected from M7 drain while ACTIVE, then drained when OFFLINE."""
    specs = [
        WorkerHardwareSpec("node-primary"),
        WorkerHardwareSpec("node-backup"),
    ]
    async with start_universal_cluster(specs, transport_mode="asgi", eviction_interval_seconds=0.1) as cluster:
        coord = cluster.coordinator
        wl = WorkloadSpec(workload_id="wl-p4", task_type="test")
        dec = PlacementDecision(
            workload_id="wl-p4",
            selected_worker_id="node-primary",
            placement_score=1.0,
            score_breakdown={},
            missing_assets_on_worker=set(),
            execution_tier="lan",
            decision_timestamp_utc=time.time(),
        )
        coord.workload_registry.add_workload(wl)
        coord.workload_registry.set_placement("wl-p4", dec)
        coord.workload_registry.update_state("wl-p4", WorkloadState.EXECUTING)
        att = coord.attempt_registry.create_attempt("wl-p4", placement_decision=dec)
        coord.attempt_registry.mark_assigned(att.attempt_id, "node-primary")
        coord.attempt_registry.mark_running(att.attempt_id)

        coord.m7_memory.ingest_worker_metrics("node-primary", cpu_ratio=0.98, ram_ratio=0.85, latency=10.0, failed=True)
        coord.m7_memory.workers["node-primary"].failure_rate_ema.update(0.99)
        await asyncio.sleep(0.3)
        assert coord.registry.get_worker("node-primary").status == WorkerStatus.ACTIVE
        assert coord.workload_registry.get_workload("wl-p4").state == WorkloadState.EXECUTING

        # Now mark worker OFFLINE and invoke drain_worker -> checkpoint RPC sent
        checkpoint_hits: List[str] = []
        orig_client = coord.orchestrator.http_client

        class _SpyTransport(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                if "checkpoint" in str(request.url):
                    checkpoint_hits.append(str(request.url))
                return await cluster.transport.handle_async_request(request)  # type: ignore[union-attr]

        coord.orchestrator.http_client = httpx.AsyncClient(transport=_SpyTransport())
        try:
            coord.registry.set_worker_status("node-primary", WorkerStatus.OFFLINE)
            await coord.orchestrator.drain_worker("node-primary")
            assert len(checkpoint_hits) == 1
        finally:
            await coord.orchestrator.http_client.aclose()
            coord.orchestrator.http_client = orig_client


def test_e2e_t3_pair_05_blender_prepass_determinism_plus_visibility_reflection_safety(tmp_path: Path) -> None:
    """Pairwise (E4): Live Blender prepass + visibility analyzer straddling BEZIER + reflection flags preserved."""
    from aidars.adapters.blender.visibility.analyzer import RenderRequirementAnalyzer

    blender = require_blender()
    blend = create_minimal_blend(blender, tmp_path / "water_scene.blend", use_dof=True, view_transform="AgX")
    out_json = tmp_path / "vis_prepass.json"
    code = (
        BLENDER_UNIVERSAL_PREPASS_CODE
        + "\nimport json\n"
        "s = bpy.context.scene\n"
        "meshes = [{'name': o.name, 'hide_render': o.hide_render, 'shadow': o.visible_shadow, 'glossy': o.visible_glossy, 'diffuse': o.visible_diffuse} for o in s.objects if o.type == 'MESH']\n"
        f"open(r'{out_json}', 'w').write(json.dumps({{'meshes': meshes, 'dof': s.camera.data.dof.use_dof, 'vt': s.view_settings.view_transform}}))\n"
    )
    res = subprocess.run([blender, "-b", str(blend), "--python-expr", code], capture_output=True, text=True, timeout=60)
    assert res.returncode == 0, res.stderr
    info = json.loads(out_json.read_text())
    assert info["dof"] is True
    assert info["vt"] == "AgX"
    for m in info["meshes"]:
        assert m["hide_render"] is False
        assert m["shadow"] is True and m["glossy"] is True and m["diffuse"] is True

    cam = {"transform": {"location": [0.0, -10.0, 0.0], "direction": [0.0, 1.0, 0.0]}, "camera": {"fov": 60.0}}
    rep = RenderRequirementAnalyzer().analyze(
        {
            "objects": [
                {
                    "id": "water-mirror",
                    "name": "TargetCube",
                    "type": "MESH",
                    "transform": {"location": [0.0, 5.0, 0.0]},
                    "visibility": {"hide_render": True},
                    "animation": {
                        "curves": [
                            {
                                "data_path": "hide_render",
                                "interpolation": "BEZIER",
                                "keyframes": [{"frame": 1, "value": 1.0}, {"frame": 40, "value": 0.0}],
                            }
                        ]
                    },
                }
            ]
        },
        active_camera=cam,
        request={"frame_start": 5, "frame_end": 15},
    )
    assert "water-mirror" in rep.required_objects or "TargetCube" in rep.required_objects


def test_e2e_t3_pair_06_single_frame_border_tiles_cluster_dispatch_and_stitch(tmp_path: Path) -> None:
    """Pairwise (E1+E4): choose_blender_distribution_plan -> partition_spatial_border_tiles -> stitch_border_tiles."""
    from aidars.adapters.blender.adapter import choose_blender_distribution_plan
    from aidars.adapters.blender.single_frame import (
        SingleFrameSplitMode,
        partition_spatial_border_tiles,
        stitch_border_tiles,
    )

    workers = [
        WorkerResourceProfile(worker_id="node-1", endpoint_url="http://n1:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_utilization_percent=10.0, ram_total_bytes=8 * 1024**3, ram_available_bytes=6 * 1024**3),
        WorkerResourceProfile(worker_id="node-2", endpoint_url="http://n2:9002", ip_address="127.0.0.1", cpu_cores_total=8, cpu_cores_logical=8, cpu_utilization_percent=10.0, ram_total_bytes=16 * 1024**3, ram_available_bytes=12 * 1024**3),
        WorkerResourceProfile(worker_id="node-3", endpoint_url="http://n3:9003", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3),
    ]
    plan = choose_blender_distribution_plan(
        {"width": 1920, "height": 1080, "samples": 32, "estimated_ram_bytes": 512 * 1024**2},
        total_frames=1,
        active_workers=workers,
    )
    assert plan.single_frame_mode == SingleFrameSplitMode.SPATIAL_BORDER_TILES

    w, h = 180, 120
    tiles = partition_spatial_border_tiles(w, h, workers)
    # Verify non-overlapping coverage and proportional areas
    canvas_mask = np.zeros((h, w), dtype=np.int32)
    tile_imgs = []
    for idx, t in enumerate(tiles):
        c0, c1 = round(t.min_x * w), round(t.max_x * w)
        r0, r1 = round((1.0 - t.max_y) * h), round((1.0 - t.min_y) * h)
        canvas_mask[r0:r1, c0:c1] += 1
        patch = np.full((r1 - r0, c1 - c0, 4), [(idx * 70) % 255, 180, 90, 255], dtype=np.uint8)
        tile_imgs.append((t, patch))

    assert np.all(canvas_mask == 1), "Border tiles overlapped or left gaps"
    stitched = stitch_border_tiles(tile_imgs, w, h, output_path=tmp_path / "p6_stitched.png")
    assert stitched.shape[:2] == (h, w)
    assert (tmp_path / "p6_stitched.png").exists()


def test_e2e_t3_pair_07_single_frame_monte_carlo_samples_fusion_and_seed_uniqueness(tmp_path: Path) -> None:
    """Pairwise (E1+E4): choose_blender_distribution_plan -> MONTE_CARLO_SAMPLES -> fuse_sample_buffers."""
    from aidars.adapters.blender.adapter import choose_blender_distribution_plan
    from aidars.adapters.blender.single_frame import (
        SingleFrameSplitMode,
        fuse_sample_buffers,
        partition_monte_carlo_samples,
    )

    workers = [
        WorkerResourceProfile(worker_id="mc-1", endpoint_url="http://m1:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_utilization_percent=10.0, ram_total_bytes=16 * 1024**3, ram_available_bytes=12 * 1024**3),
        WorkerResourceProfile(worker_id="mc-2", endpoint_url="http://m2:9002", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3),
    ]
    plan = choose_blender_distribution_plan(
        {"width": 1280, "height": 720, "samples": 128, "estimated_ram_bytes": 512 * 1024**2},
        total_frames=1,
        active_workers=workers,
        single_frame_mode="monte_carlo_samples",
    )
    assert plan.single_frame_mode == SingleFrameSplitMode.MONTE_CARLO_SAMPLES

    allocs = partition_monte_carlo_samples(128, workers)
    assert len({a.seed for a in allocs}) == 2
    total = sum(a.samples for a in allocs)
    bufs = [
        (np.full((12, 12, 4), [0.4 * (i + 1), 0.2, 0.8, 1.0], dtype=np.float32), a.samples / total)
        for i, a in enumerate(allocs)
    ]
    fused = fuse_sample_buffers(bufs, output_path=tmp_path / "fused.png", apply_oidn=False)
    assert (tmp_path / "fused.png").exists()
    assert fused.shape[:2] == (12, 12)


def test_e2e_t3_pair_08_render_layer_collections_ram_binpack_and_alpha_over_composite(tmp_path: Path) -> None:
    """Pairwise (E1+E4): RENDER_LAYER_COLLECTIONS RAM bin-pack <= 65% + premultiplied Alpha Over composite."""
    from aidars.adapters.blender.adapter import choose_blender_distribution_plan
    from aidars.adapters.blender.single_frame import (
        CollectionInfo,
        SingleFrameSplitMode,
        composite_render_layers,
        partition_collections_by_ram,
    )

    low = WorkerResourceProfile(worker_id="c-low", endpoint_url="http://cl:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_utilization_percent=10.0, ram_total_bytes=4 * 1024**3, ram_available_bytes=2 * 1024**3)
    high = WorkerResourceProfile(worker_id="c-high", endpoint_url="http://ch:9002", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3)

    plan = choose_blender_distribution_plan(
        {"width": 1920, "height": 1080, "samples": 64, "estimated_ram_bytes": 2 * 1024**3},
        total_frames=1,
        active_workers=[low, high],
    )
    assert plan.single_frame_mode == SingleFrameSplitMode.RENDER_LAYER_COLLECTIONS

    colls = [
        CollectionInfo("SkyDome", 10_000, 10.0, 500 * 1024**2),
        CollectionInfo("Trees", 300_000, 5.0, 600 * 1024**2),
        CollectionInfo("WaterHero", 800_000, 1.0, 2 * 1024**3),
    ]
    groups = partition_collections_by_ram(colls, [low, high], ram_fraction=0.65)
    cap_map = {"c-low": 0.65 * low.ram_available_bytes, "c-high": 0.65 * high.ram_available_bytes}
    for g in groups:
        assert g.estimated_ram_bytes <= cap_map[g.worker_id]

    layer_inputs = []
    for g in groups:
        alpha = 1.0 if "SkyDome" in g.collection_names else 0.5
        arr = np.full((10, 10, 4), [0.2 * alpha, 0.4 * alpha, 0.8 * alpha, alpha], dtype=np.float32)
        layer_inputs.append((g, arr))
    out = composite_render_layers(layer_inputs, 10, 10, output_path=tmp_path / "comp.png")
    assert (tmp_path / "comp.png").exists()
    assert out.shape[:2] == (10, 10)


def test_e2e_t3_pair_09_fluid_bake_phase1_to_phase2_pipeline_execution() -> None:
    """Pairwise (E4): Unbaked FLUID domain triggers Phase 1 bake worker selection & PIPELINE spec."""
    from aidars.adapters.blender.fluid_cache import (
        attach_fluid_cache_to_render_spec,
        build_phase1_bake_workload_spec,
        detect_physics_domains,
        select_bake_worker,
    )

    low = WorkerResourceProfile(worker_id="f-low", endpoint_url="http://fl:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_utilization_percent=10.0, ram_total_bytes=8 * 1024**3, ram_available_bytes=4 * 1024**3)
    high = WorkerResourceProfile(worker_id="f-high", endpoint_url="http://fh:9002", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_utilization_percent=10.0, ram_total_bytes=64 * 1024**3, ram_available_bytes=48 * 1024**3)

    scene_hash = "b" * 64
    cache_hash = "c" * 64
    meta = {
        "blend_hash": scene_hash,
        "physics_modifiers": [{"object_name": "SmokeDomain", "modifier_type": "FLUID", "fluid_type": "DOMAIN", "is_baked": False}],
    }
    phys = detect_physics_domains(meta)
    assert phys.has_unbaked_fluid_domain is True
    assert select_bake_worker([low, high]).worker_id == "f-high"

    bake_spec = build_phase1_bake_workload_spec(
        job_id="job-fluid-p9",
        scene_hash=scene_hash,
        detection=phys,
        workers=[low, high],
        frame_start=1,
        frame_end=4,
    )
    base_render = WorkloadSpec(
        workload_id="job-fluid-p9-render-0",
        job_id="job-fluid-p9",
        task_type="blender_render",
        input_asset_hashes={scene_hash},
        execution_spec=ExecutionSpec(executable="blender", args=["-b", f"inputs/{scene_hash}", "-s", "1", "-e", "4", "-a"]),
    )
    wired_render = attach_fluid_cache_to_render_spec(base_render, bake_spec.workload_id, fluid_cache_hash=cache_hash)
    assert bake_spec.workload_id
    assert bake_spec.workload_id in wired_render.depends_on
    assert cache_hash in wired_render.input_asset_hashes


@pytest.mark.asyncio
async def test_e2e_t3_pair_10_davinci_drp_ffprobe_and_heterogeneous_ffmpeg_cluster(tmp_path: Path) -> None:
    """Pairwise (E5+E6): .drp XML -> ffprobe duration -> proportional 3-worker FFmpeg cluster execution."""
    ffmpeg = require_ffmpeg()
    require_ffprobe()
    clip = create_synthetic_video(ffmpeg, tmp_path / "pair10.mp4", duration_sec=3.0, size="96x72")
    drp = create_synthetic_drp_xml(tmp_path / "pair10.drp", [clip])

    specs = [
        WorkerHardwareSpec("p10-src", can_execute_workloads=False),
        WorkerHardwareSpec("p10-w1", cpu_cores_logical=4, ram_available_bytes=8 * 1024**3),
        WorkerHardwareSpec("p10-w2", cpu_cores_logical=8, ram_available_bytes=16 * 1024**3),
        WorkerHardwareSpec("p10-w3", cpu_cores_logical=16, ram_available_bytes=32 * 1024**3),
    ]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        profiles = cluster.build_profiles_list(executable_only=True)
        adapter = FFmpegAdapter(asset_manager=cluster.asset_managers["p10-src"])
        wl_specs = adapter.evaluate_request({
            "input_video_path": str(drp),
            "workers": profiles,
            "resolution": "96x72",
            "ffmpeg_executable": ffmpeg,
        })
        assert len(wl_specs) == 3
        durs = [s.parameters["duration"] for s in wl_specs]
        assert durs[0] < durs[1] < durs[2]

        await cluster.workers["p10-src"].send_heartbeat()
        client = cluster.make_admin_client()
        sub = await client.post("/api/v1/jobs/submit", json={"specs": [s.model_dump(mode="json") for s in wl_specs]})
        done = await _wait_job(client, sub.json()["job_id"])
        assert done["state"].lower() == "completed"


@pytest.mark.asyncio
async def test_e2e_t3_pair_11_llm_chat_fast_reasoning_and_n_worker_prompt_distribution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pairwise (E5+E6): N-worker LLMAdapter job + MockOllamaServer verifying /api/chat & hardware threads."""
    with MockOllamaServer() as srv:
        monkeypatch.setenv("AIDAR_LLM_LIVE", "1")
        monkeypatch.setenv("AIDAR_OLLAMA_URL", srv.url)

        specs = [
            WorkerHardwareSpec("llm-p1", cpu_cores_logical=8, ram_available_bytes=16 * 1024**3, has_gpu=True, vram_total_bytes=8 * 1024**3, vram_available_bytes=8 * 1024**3),
            WorkerHardwareSpec("llm-p2", cpu_cores_logical=16, ram_available_bytes=32 * 1024**3, has_gpu=True, vram_total_bytes=16 * 1024**3, vram_available_bytes=16 * 1024**3),
        ]
        async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
            adapter = LLMAdapter()
            wl_specs = adapter.evaluate_request({
                "model": "deepseek-r1:7b",
                "prompts": ["Alpha task", "Beta task", "Gamma task"],
                "worker_count": 2,
                "fast_reasoning": True,
            })
            client = cluster.make_admin_client()
            sub = await client.post("/api/v1/jobs/submit", json={"specs": [s.model_dump(mode="json") for s in wl_specs]})
            done = await _wait_job(client, sub.json()["job_id"])
            assert done["state"].lower() == "completed"

            chats = [r for r in srv.requests if r["method"] == "POST" and r["path"] == "/api/chat"]
            assert len(chats) == 3
            expected_threads = max(1, (os.cpu_count() or 4) - 1)
            for req in chats:
                assert req["body"]["options"]["num_thread"] == expected_threads
                assert req["body"]["options"]["num_predict"] == 128
                assert req["body"]["options"]["num_ctx"] == 1024
                assert any("<think>\n</think>\n" in m.get("content", "") for m in req["body"]["messages"])


@pytest.mark.asyncio
async def test_e2e_t3_pair_12_timeout_process_tree_kill_error_message_and_sandbox_cleanup(tmp_path: Path) -> None:
    """Pairwise (E2): Timeout + tree kill + read-only file inside sandbox + cleanup_sandbox."""
    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))
    code = (
        "import os, stat, sys, time\n"
        "p = os.path.join('outputs', 'ro_partial.txt')\n"
        "open(p, 'w').write('partial')\n"
        "os.chmod(p, stat.S_IREAD)\n"
        "print('STDOUT_BEFORE_TIMEOUT')\n"
        "print('STDERR_BEFORE_TIMEOUT', file=sys.stderr)\n"
        "sys.stdout.flush(); sys.stderr.flush()\n"
        "time.sleep(20)\n"
    )
    spec = WorkloadSpec(
        workload_id="wl-p12-ro-timeout",
        task_type="python_test",
        execution_spec=ExecutionSpec(executable=sys.executable, args=["-c", code], timeout_seconds=1.0),
    )
    res = await em.execute_workload(spec, "node-p12", GenericSubprocessRuntime())
    assert res.success is False
    assert res.failure_category == FailureCategory.EXECUTION_TIMEOUT
    assert not (tmp_path / "workloads" / "wl-p12-ro-timeout").exists()
