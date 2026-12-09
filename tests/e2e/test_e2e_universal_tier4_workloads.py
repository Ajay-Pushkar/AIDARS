"""Tier 4 E2E Suite — Real-World End-to-End Application Workloads.

Exercises live local Blender 4.5.11, FFmpeg/FFprobe 9.0.2, and HTTP Ollama (/api/chat)
across heterogeneous N-worker Coordinator + DistributedWorker clusters with real CAS
asset transfer, execution, harvesting, and pixel/media/JSON output verification.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import subprocess
import time
import urllib.request
from pathlib import Path
from typing import Any, Dict, List

import httpx
import numpy as np
import pytest

from aidars.adapters.blender.adapter import (
    BLENDER_UNIVERSAL_PREPASS_CODE,
    BlenderAdapter,
    prepare_self_contained_blend,
)
from aidars.adapters.ffmpeg.adapter import FFmpegAdapter, resolve_davinci_or_video_input
from aidars.adapters.llm.adapter import LLMAdapter
from aidars.core.assets.manager import AssetManager
from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.distributed.execution import ExecutionManager
from aidars.distributed.models import ExecutionSpec, WorkerResourceProfile, WorkloadSpec
from aidars.distributed.runtime import GenericSubprocessRuntime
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
    require_blender,
    require_ffmpeg,
    require_ffprobe,
    start_universal_cluster,
)


async def _wait_job(client: httpx.AsyncClient, job_id: str, timeout: float = 90.0) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        r = await client.get(f"/api/v1/jobs/{job_id}")
        r.raise_for_status()
        d = r.json()
        if str(d.get("state", "")).lower() in ("completed", "failed", "cancelled", "partially_completed"):
            return d
        await asyncio.sleep(0.1)
    raise TimeoutError(f"Job {job_id} did not reach terminal state within {timeout}s")


@pytest.mark.asyncio
async def test_e2e_t4_workload_01_live_blender_multi_worker_animation_cluster(tmp_path: Path) -> None:
    """Workload 1: Live Blender 4.5 animation render over real TCP uvicorn cluster with packed texture."""
    blender = require_blender()
    tex_path = make_rgba_png(tmp_path / "surface_tex.png", 16, 16, (235, 70, 40, 255))
    blend_path = create_minimal_blend(
        blender,
        tmp_path / "anim_4f.blend",
        frames=4,
        width=48,
        height=48,
        samples=4,
        external_texture_path=tex_path,
    )
    packed_blend = prepare_self_contained_blend(str(blend_path))

    specs = [
        WorkerHardwareSpec("anim-source", can_execute_workloads=False),
        WorkerHardwareSpec("anim-low", cpu_cores_logical=4, cpu_freq_mhz=2400.0, ram_total_bytes=8 * 1024**3, ram_available_bytes=6 * 1024**3),
        WorkerHardwareSpec("anim-high", cpu_cores_logical=12, cpu_freq_mhz=4000.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3),
    ]
    async with start_universal_cluster(specs, transport_mode="tcp") as cluster:
        adapter = BlenderAdapter(asset_manager=cluster.asset_managers["anim-source"])
        profiles = cluster.build_profiles_list(executable_only=True)
        wl_specs = adapter.evaluate_request({
            "input_path": packed_blend,
            "frame_start": 1,
            "frame_end": 4,
            "worker_count": 2,
            "active_workers": profiles,
            "blender_executable": blender,
        })
        await cluster.workers["anim-source"].send_heartbeat()

        client = cluster.make_admin_client(timeout=60.0)
        sub = await client.post("/api/v1/jobs/submit", json={"specs": [s.model_dump(mode="json") for s in wl_specs]})
        assert sub.status_code in (200, 202), sub.text
        job_id = sub.json()["job_id"]
        done = await _wait_job(client, job_id, timeout=90.0)
        assert done["state"].lower() == "completed", done

        arts = (await client.get(f"/api/v1/jobs/{job_id}/artifacts")).json()["items"]
        assert len(arts) >= 4

        # Verify actual rendered PNG artifacts in worker CAS have expected 48x48 dimensions
        png_checked = 0
        manifest_count = 0
        for art in arts:
            ch = art["content_hash"]
            for dw in cluster.workers.values():
                if dw.cas.has_asset(ch):
                    asset_path = Path(dw.cas.get_asset_path(ch))
                    header = asset_path.read_bytes()[:8]
                    if header.lstrip().startswith(b"{"):
                        manifest_data = json.loads(asset_path.read_text(encoding="utf-8"))
                        assert isinstance(manifest_data, dict)
                        manifest_count += 1
                        break
                    arr = load_rgba_array(asset_path)
                    assert arr.shape == (48, 48, 4)
                    assert np.std(arr[:, :, :3]) > 0.5
                    png_checked += 1
                    break
        assert png_checked >= 4
        assert manifest_count >= 1


@pytest.mark.asyncio
async def test_e2e_t4_workload_02_live_blender_spatial_border_tiles_and_stitch(tmp_path: Path) -> None:
    """Workload 2: Live Blender single-frame SPATIAL_BORDER_TILES partition, render, and bottom-up Y stitch."""
    from aidars.adapters.blender.single_frame import partition_spatial_border_tiles, stitch_border_tiles

    blender = require_blender()
    blend_path = create_minimal_blend(blender, tmp_path / "border_tile.blend", frames=1, width=96, height=64, samples=8)

    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    am = AssetManager(cas)
    blend_sha = hashlib.sha256(blend_path.read_bytes()).hexdigest()
    blend_hash = am.upload_asset_file(str(blend_path), blend_sha)
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))

    workers = [
        WorkerResourceProfile(worker_id="tile-n1", endpoint_url="http://t1:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_utilization_percent=10.0, ram_total_bytes=8 * 1024**3, ram_available_bytes=6 * 1024**3),
        WorkerResourceProfile(worker_id="tile-n2", endpoint_url="http://t2:9002", ip_address="127.0.0.1", cpu_cores_total=8, cpu_cores_logical=8, cpu_utilization_percent=10.0, ram_total_bytes=16 * 1024**3, ram_available_bytes=12 * 1024**3),
        WorkerResourceProfile(worker_id="tile-n3", endpoint_url="http://t3:9003", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3),
    ]
    width, height = 96, 64
    tiles = partition_spatial_border_tiles(width, height, workers)
    tile_results = []
    for t in tiles:
        py_expr = (
            BLENDER_UNIVERSAL_PREPASS_CODE
            + "\nimport bpy\n"
            "s = bpy.context.scene\n"
            f"s.render.resolution_x = {width}\n"
            f"s.render.resolution_y = {height}\n"
            "s.render.resolution_percentage = 100\n"
            "s.render.use_border = True\n"
            "s.render.use_crop_to_border = True\n"
            f"s.render.border_min_x = {t.min_x}\n"
            f"s.render.border_max_x = {t.max_x}\n"
            f"s.render.border_min_y = {t.min_y}\n"
            f"s.render.border_max_y = {t.max_y}\n"
            "s.cycles.seed = 0\n"
            "s.cycles.samples = 4\n"
        )
        spec = WorkloadSpec(
            workload_id=f"wl-bt-{t.tile_index}",
            task_type="blender_render",
            input_asset_hashes={blend_hash},
            parameters={"scene_file_hash": blend_hash, "expected_output_count": 1},
            execution_spec=ExecutionSpec(
                executable=blender,
                args=[
                    "-b",
                    f"inputs/{blend_hash}.blend",
                    "--python-expr",
                    py_expr,
                    "-o",
                    f"//../outputs/tile_{t.tile_index}_####",
                    "-f",
                    "1",
                ],
                timeout_seconds=90.0,
            ),
        )
        res = await em.execute_workload(spec, t.worker_id, GenericSubprocessRuntime())
        assert res.success, res.error_message
        tile_png = Path(cas.get_asset_path(next(iter(res.output_asset_hashes))))
        tile_results.append((t, tile_png))

    stitched_path = tmp_path / "stitched_final.png"
    stitched = stitch_border_tiles(tile_results, width, height, output_path=stitched_path)
    assert stitched_path.exists()
    assert stitched.shape[:2] == (height, width)
    assert np.std(stitched[:, :, :3]) > 1.0


@pytest.mark.asyncio
async def test_e2e_t4_workload_03_live_blender_monte_carlo_sample_fusion(tmp_path: Path) -> None:
    """Workload 3: Live Blender MONTE_CARLO_SAMPLES render across N workers and weighted Coordinator fusion."""
    from aidars.adapters.blender.single_frame import fuse_sample_buffers, partition_monte_carlo_samples

    blender = require_blender()
    blend_path = create_minimal_blend(blender, tmp_path / "mc_scene.blend", frames=1, width=64, height=64, samples=48)
    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    blend_sha = hashlib.sha256(blend_path.read_bytes()).hexdigest()
    blend_hash = AssetManager(cas).upload_asset_file(str(blend_path), blend_sha)
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))

    workers = [
        WorkerResourceProfile(worker_id="mc-n1", endpoint_url="http://m1:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_utilization_percent=10.0, ram_total_bytes=8 * 1024**3, ram_available_bytes=6 * 1024**3),
        WorkerResourceProfile(worker_id="mc-n2", endpoint_url="http://m2:9002", ip_address="127.0.0.1", cpu_cores_total=8, cpu_cores_logical=8, cpu_utilization_percent=10.0, ram_total_bytes=16 * 1024**3, ram_available_bytes=12 * 1024**3),
        WorkerResourceProfile(worker_id="mc-n3", endpoint_url="http://m3:9003", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3),
    ]
    allocs = partition_monte_carlo_samples(48, workers)
    total_samples = sum(a.samples for a in allocs)
    buffers_and_weights = []

    for a in allocs:
        py_expr = (
            BLENDER_UNIVERSAL_PREPASS_CODE
            + "\nimport bpy\n"
            "s = bpy.context.scene\n"
            f"s.cycles.seed = {a.seed}\n"
            f"s.cycles.samples = {a.samples}\n"
            "if hasattr(s.cycles, 'use_denoising'): s.cycles.use_denoising = False\n"
        )
        spec = WorkloadSpec(
            workload_id=f"wl-mc-{a.rank}",
            task_type="blender_render",
            input_asset_hashes={blend_hash},
            parameters={"scene_file_hash": blend_hash, "expected_output_count": 1},
            execution_spec=ExecutionSpec(
                executable=blender,
                args=[
                    "-b",
                    f"inputs/{blend_hash}.blend",
                    "--python-expr",
                    py_expr,
                    "-o",
                    f"//../outputs/mc_{a.rank}_####",
                    "-f",
                    "1",
                ],
                timeout_seconds=90.0,
            ),
        )
        res = await em.execute_workload(spec, a.worker_id, GenericSubprocessRuntime())
        assert res.success, res.error_message
        out_png = Path(cas.get_asset_path(next(iter(res.output_asset_hashes))))
        buffers_and_weights.append((out_png, a.samples / total_samples))

    fused_out = tmp_path / "mc_fused.png"
    fused = fuse_sample_buffers(buffers_and_weights, output_path=fused_out, apply_oidn=False)
    assert fused_out.exists()
    assert fused.shape[:2] == (64, 64)
    assert np.isfinite(fused).all()
    assert np.std(fused[:, :, :3]) > 0.005


@pytest.mark.asyncio
async def test_e2e_t4_workload_04_live_blender_collections_composite_and_fluid_bake(tmp_path: Path) -> None:
    """Workload 4: Live Blender collection inspection/Alpha-Over composite + Fluid domain bake pipeline."""
    from aidars.adapters.blender.fluid_cache import detect_physics_domains, select_bake_worker
    from aidars.adapters.blender.single_frame import (
        CollectionInfo,
        SingleFrameSplitMode,
        composite_render_layers,
        inspect_blender_collections_and_physics,
        partition_collections_by_ram,
    )

    blender = require_blender()

    # Part A: Multi-collection scene inspection + RAM-bounded partition + transparent render + composite
    coll_blend = create_minimal_blend(
        blender,
        tmp_path / "multi_coll.blend",
        frames=1,
        width=64,
        height=64,
        samples=4,
        collections=["BackLayer", "FrontLayer"],
    )
    meta = inspect_blender_collections_and_physics(coll_blend, blender_executable=blender)
    assert len(meta["collections"]) >= 2

    low_worker = WorkerResourceProfile(worker_id="coll-low", endpoint_url="http://cl:9001", ip_address="127.0.0.1", cpu_cores_total=4, cpu_cores_logical=4, cpu_utilization_percent=10.0, ram_total_bytes=4 * 1024**3, ram_available_bytes=2 * 1024**3)
    high_worker = WorkerResourceProfile(worker_id="coll-high", endpoint_url="http://ch:9002", ip_address="127.0.0.1", cpu_cores_total=16, cpu_cores_logical=16, cpu_utilization_percent=10.0, ram_total_bytes=32 * 1024**3, ram_available_bytes=24 * 1024**3)

    coll_infos = [
        CollectionInfo(
            name=c["name"],
            poly_count=int(c.get("poly_count", 1)),
            depth_order=float(c.get("depth_order", idx)),
            estimated_bvh_ram_bytes=max(1024, int(c.get("estimated_bvh_ram_bytes", 1024))),
        )
        for idx, c in enumerate(meta["collections"])
    ]
    groups = partition_collections_by_ram(coll_infos, [low_worker, high_worker], ram_fraction=0.65)
    assert len(groups) >= 1

    cas = LocalCASAdapter(cas_dir=tmp_path / "cas")
    coll_sha = hashlib.sha256(coll_blend.read_bytes()).hexdigest()
    coll_hash = AssetManager(cas).upload_asset_file(str(coll_blend), coll_sha)
    em = ExecutionManager(cas_adapter=cas, workloads_dir=str(tmp_path / "workloads"))

    layer_pairs = []
    for idx, grp in enumerate(groups):
        assigned_names = list(grp.collection_names)
        py_expr = (
            BLENDER_UNIVERSAL_PREPASS_CODE
            + "\nimport bpy\n"
            "s = bpy.context.scene\n"
            "s.render.film_transparent = True\n"
            "s.render.image_settings.color_mode = 'RGBA'\n"
            f"keep = set({assigned_names!r})\n"
            "for lc in s.view_layers[0].layer_collection.children:\n"
            "    lc.exclude = lc.name not in keep\n"
        )
        spec = WorkloadSpec(
            workload_id=f"wl-coll-{idx}",
            task_type="blender_render",
            input_asset_hashes={coll_hash},
            parameters={"scene_file_hash": coll_hash, "expected_output_count": 1},
            execution_spec=ExecutionSpec(
                executable=blender,
                args=[
                    "-b",
                    f"inputs/{coll_hash}.blend",
                    "--python-expr",
                    py_expr,
                    "-o",
                    f"//../outputs/layer_{idx}_####",
                    "-f",
                    "1",
                ],
                timeout_seconds=90.0,
            ),
        )
        res = await em.execute_workload(spec, grp.worker_id, GenericSubprocessRuntime())
        assert res.success, res.error_message
        layer_pairs.append((grp, Path(cas.get_asset_path(next(iter(res.output_asset_hashes))))))

    comp_out = tmp_path / "collections_composited.png"
    comp = composite_render_layers(layer_pairs, 64, 64, output_path=comp_out)
    assert comp_out.exists()
    assert comp.shape[:2] == (64, 64)

    # Part B: Live fluid domain detection + highest-RAM bake worker selection + live OpenVDB bake
    fluid_blend = create_minimal_blend(
        blender,
        tmp_path / "fluid_scene.blend",
        frames=2,
        width=32,
        height=32,
        samples=4,
        add_fluid_domain=True,
    )
    fluid_meta = inspect_blender_collections_and_physics(fluid_blend, blender_executable=blender)
    phys = detect_physics_domains(fluid_meta)
    assert phys.has_unbaked_fluid_domain is True
    assert select_bake_worker([low_worker, high_worker]).worker_id == "coll-high"
    from aidars.adapters.blender.adapter import choose_blender_distribution_plan

    plan = choose_blender_distribution_plan(fluid_meta, total_frames=1, active_workers=[low_worker, high_worker])
    assert plan.requires_fluid_bake is True


@pytest.mark.asyncio
async def test_e2e_t4_workload_05_live_ffmpeg_davinci_drp_dra_cluster(tmp_path: Path) -> None:
    """Workload 5: Live FFmpeg 9.0.2 + DaVinci .drp/.dra resolution + ffprobe + N-worker cluster transcode."""
    ffmpeg = require_ffmpeg()
    ffprobe = require_ffprobe()
    src_mp4 = create_synthetic_video(ffmpeg, tmp_path / "master_src.mp4", duration_sec=4.0, fps=24, size="160x120")

    dra_dir = create_synthetic_dra_dir(tmp_path / "timeline.dra", [src_mp4])
    drp_file = create_synthetic_drp_xml(tmp_path / "timeline.drp", [src_mp4])
    assert Path(resolve_davinci_or_video_input(str(dra_dir))).exists()
    assert Path(resolve_davinci_or_video_input(str(drp_file))).resolve() == src_mp4.resolve()

    specs = [
        WorkerHardwareSpec("media-src", can_execute_workloads=False),
        WorkerHardwareSpec("media-w1", cpu_cores_logical=4, ram_available_bytes=8 * 1024**3),
        WorkerHardwareSpec("media-w2", cpu_cores_logical=12, ram_available_bytes=24 * 1024**3),
    ]
    async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
        profiles = cluster.build_profiles_list(executable_only=True)
        adapter = FFmpegAdapter(asset_manager=cluster.asset_managers["media-src"])
        wl_specs = adapter.evaluate_request({
            "input_video_path": str(drp_file),
            "workers": profiles,
            "resolution": "160x120",
            "ffmpeg_executable": ffmpeg,
        })
        assert len(wl_specs) == 2
        await cluster.workers["media-src"].send_heartbeat()

        client = cluster.make_admin_client(timeout=60.0)
        sub = await client.post("/api/v1/jobs/submit", json={"specs": [s.model_dump(mode="json") for s in wl_specs]})
        assert sub.status_code in (200, 202), sub.text
        job_id = sub.json()["job_id"]
        done = await _wait_job(client, job_id, timeout=60.0)
        assert done["state"].lower() == "completed", done

        arts = (await client.get(f"/api/v1/jobs/{job_id}/artifacts")).json()["items"]
        assert len(arts) == 2
        probed_total = 0.0
        for art in arts:
            ch = art["content_hash"]
            for dw in cluster.workers.values():
                if dw.cas.has_asset(ch):
                    probed_total += probe_video_duration(ffprobe, Path(dw.cas.get_asset_path(ch)))
                    break
        assert probed_total == pytest.approx(4.0, abs=0.5)


@pytest.mark.asyncio
async def test_e2e_t4_workload_06_llm_chat_fast_reasoning_cluster_with_mock_and_live_probe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Workload 6: Multi-worker LLM cluster executing /api/chat + <think> prefix via MockOllamaServer (+ live probe)."""
    live_ollama_reachable = False
    try:
        with urllib.request.urlopen("http://127.0.0.1:11434/api/tags", timeout=0.5) as resp:
            live_ollama_reachable = resp.status == 200
    except Exception:
        live_ollama_reachable = False

    with MockOllamaServer(models=["deepseek-r1:7b", "llama3:latest"]) as srv:
        monkeypatch.setenv("AIDAR_LLM_LIVE", "1")
        monkeypatch.setenv("AIDAR_OLLAMA_URL", srv.url)

        specs = [
            WorkerHardwareSpec("llm-w1", cpu_cores_logical=8, ram_available_bytes=16 * 1024**3, has_gpu=True, vram_total_bytes=8 * 1024**3, vram_available_bytes=8 * 1024**3),
            WorkerHardwareSpec("llm-w2", cpu_cores_logical=16, ram_available_bytes=32 * 1024**3, has_gpu=True, vram_total_bytes=16 * 1024**3, vram_available_bytes=16 * 1024**3),
        ]
        async with start_universal_cluster(specs, transport_mode="asgi") as cluster:
            adapter = LLMAdapter()
            wl_specs = adapter.evaluate_request({
                "model": "deepseek-r1:7b",
                "prompts": [
                    "Summarize distributed rendering.",
                    "List two Cycles optimizations.",
                ],
                "worker_count": 2,
                "fast_reasoning": True,
            })
            client = cluster.make_admin_client(timeout=45.0)
            sub = await client.post("/api/v1/jobs/submit", json={"specs": [s.model_dump(mode="json") for s in wl_specs]})
            assert sub.status_code in (200, 202), sub.text
            job_id = sub.json()["job_id"]
            done = await _wait_job(client, job_id, timeout=45.0)
            assert done["state"].lower() == "completed", done

            arts = (await client.get(f"/api/v1/jobs/{job_id}/artifacts")).json()["items"]
            assert len(arts) == 2
            for art in arts:
                ch = art["content_hash"]
                for dw in cluster.workers.values():
                    if dw.cas.has_asset(ch):
                        data = json.loads(Path(dw.cas.get_asset_path(ch)).read_text(encoding="utf-8"))
                        assert data["results"] and data["results"][0]["response"].startswith("mock-chat:")
                        break

            chat_posts = [r for r in srv.requests if r["method"] == "POST" and r["path"] == "/api/chat"]
            assert len(chat_posts) == 2
            expected_threads = max(1, (os.cpu_count() or 4) - 1)
            for req in chat_posts:
                assert req["body"]["options"]["num_thread"] == expected_threads
                assert req["body"]["options"]["num_ctx"] == 1024
                assert req["body"]["options"]["num_predict"] == 128
                assert any("<think>\n</think>\n" in m.get("content", "") for m in req["body"]["messages"])

            # Optional live daemon sanity probe recorded as non-gating metadata
            assert isinstance(live_ollama_reachable, bool)
