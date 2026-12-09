"""Fix #27: Unit & integration tests for all single-frame split modes, AOV passes, and BlenderAdapter plans."""
from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import List

import numpy as np
import pytest

from aidars.adapters.blender.adapter import (
    BLENDER_UNIVERSAL_PREPASS_CODE,
    BlenderAdapter,
    choose_blender_distribution_plan,
)
from aidars.adapters.blender.single_frame import (
    AOV_PASS_ATTRIBUTES,
    BorderTileAllocation,
    CollectionInfo,
    SingleFrameSplitMode,
    _resolve_blender_bin,
    build_aov_multilayer_script,
    composite_render_layers,
    fuse_sample_buffers,
    partition_collections_by_ram,
    partition_monte_carlo_samples,
    partition_spatial_border_tiles,
    stitch_border_tiles,
)
from aidars.distributed.models import WorkerResourceProfile
from aidars.distributed.placement import compute_worker_throughput_score

_BLENDER_BIN = _resolve_blender_bin()
_FIXTURE_SCENE_JSON = Path(__file__).resolve().parents[2] / "fixtures" / "blender_adapter_scene.json"


def _make_worker(
    worker_id: str,
    *,
    cpus: int = 8,
    freq_mhz: float = 3200.0,
    ram_gb: float = 16.0,
    ram_avail_gb: float | None = None,
    has_gpu: bool = False,
    vram_gb: float = 0.0,
) -> WorkerResourceProfile:
    avail_gb = ram_gb if ram_avail_gb is None else ram_avail_gb
    return WorkerResourceProfile(
        worker_id=worker_id,
        endpoint_url=f"http://{worker_id}:8000",
        ip_address="127.0.0.1",
        cpu_cores_total=cpus,
        cpu_cores_logical=cpus,
        cpu_cores_physical=max(1, cpus // 2),
        cpu_freq_mhz=freq_mhz,
        cpu_utilization_percent=10.0,
        ram_total_bytes=int(ram_gb * 1024**3),
        ram_available_bytes=int(avail_gb * 1024**3),
        gpu_available=has_gpu,
        vram_total_bytes=int(vram_gb * 1024**3),
        vram_available_bytes=int(vram_gb * 1024**3),
    )


# =============================================================================
# 1. Spatial Border Tiles: Exact Coverage, Proportionality & Bottom-Up Y Stitch
# =============================================================================


def test_spatial_border_tiles_exact_coverage_and_bottom_up_stitch() -> None:
    w_slow = _make_worker("render-node-01", cpus=4, freq_mhz=2400.0, ram_gb=8.0)
    w_fast = _make_worker("render-node-02", cpus=16, freq_mhz=4000.0, ram_gb=32.0, has_gpu=True, vram_gb=12.0)

    width, height = 320, 180
    tiles = partition_spatial_border_tiles(width, height, [w_slow, w_fast], requires_gpu=True, feather_px=0)
    assert len(tiles) == 2

    # Exact non-overlapping coverage of [0.0, 1.0]^2 on pixel grid
    grid = np.zeros((height, width), dtype=np.int32)
    area_by_worker: dict[str, int] = {}
    for t in tiles:
        assert 0.0 <= t.min_x < t.max_x <= 1.0
        assert 0.0 <= t.min_y < t.max_y <= 1.0
        c0, c1 = int(round(t.min_x * width)), int(round(t.max_x * width))
        r0, r1 = int(round((1.0 - t.max_y) * height)), int(round((1.0 - t.min_y) * height))
        grid[r0:r1, c0:c1] += 1
        area_by_worker[t.worker_id] = (c1 - c0) * (r1 - r0)

    assert np.all(grid == 1), "Border tiles must tile the full viewport without gaps or overlaps"
    assert area_by_worker["render-node-02"] > area_by_worker["render-node-01"]

    # Reconstruct full top-down gradient image honoring Blender's bottom-up Y axis (min_y=0 at bottom)
    y_grad = np.linspace(0, 255, height, dtype=np.uint8)[:, None]
    x_grad = np.linspace(0, 255, width, dtype=np.uint8)[None, :]
    gt = np.zeros((height, width, 4), dtype=np.uint8)
    gt[..., 0] = np.broadcast_to(y_grad, (height, width))
    gt[..., 1] = np.broadcast_to(x_grad, (height, width))
    gt[..., 2] = 128
    gt[..., 3] = 255

    cropped_inputs = []
    for t in tiles:
        c0, c1 = int(round(t.render_min_x * width)), int(round(t.render_max_x * width))
        r0, r1 = int(round((1.0 - t.render_max_y) * height)), int(round((1.0 - t.render_min_y) * height))
        cropped_inputs.append((t, gt[r0:r1, c0:c1].copy()))

    reconstructed = stitch_border_tiles(cropped_inputs, width, height)
    np.testing.assert_array_equal(reconstructed, gt)


# =============================================================================
# 2. RAM-Bounded Render-Layer Collections, Alpha-Over & Studio EXR AOV Passes
# =============================================================================


def test_collections_ram_budget_alpha_over_and_aov_passes() -> None:
    low_ram_node = _make_worker("node-laptop", cpus=4, ram_gb=4.0, ram_avail_gb=2.0)
    high_ram_node = _make_worker("node-workstation", cpus=16, ram_gb=32.0, ram_avail_gb=24.0)

    # Low RAM 65% budget = 1.3 GiB. HeavyHero (1.6 GiB) MUST be placed on node-workstation.
    collections = [
        CollectionInfo(
            name="HeavyHero",
            poly_count=3_200_000,
            depth_order=2.0,
            estimated_bvh_ram_bytes=int(1.6 * 1024**3),
        ),
        CollectionInfo(
            name="DistantSkyAndWater",
            poly_count=200_000,
            depth_order=20.0,
            estimated_bvh_ram_bytes=int(0.4 * 1024**3),
        ),
    ]
    groups = partition_collections_by_ram(collections, [low_ram_node, high_ram_node], ram_fraction=0.65)
    assert len(groups) == 2

    by_id = {g.worker_id: g for g in groups}
    for g in groups:
        assert g.estimated_ram_bytes <= 0.65 * (
            low_ram_node.ram_available_bytes
            if g.worker_id == "node-laptop"
            else high_ram_node.ram_available_bytes
        )
    assert "HeavyHero" in by_id["node-workstation"].collection_names

    # Alpha Over compositing: C_out = C_fg + C_bg * (1 - A_fg)
    bg_rgba = np.full((8, 8, 4), [0.0, 0.2, 0.8, 1.0], dtype=np.float32)  # opaque premultiplied bg
    fg_rgba = np.full((8, 8, 4), [0.5, 0.0, 0.0, 0.5], dtype=np.float32)  # premultiplied semi-transparent fg
    g_bg = [g for g in groups if "DistantSkyAndWater" in g.collection_names][0]
    g_fg = [g for g in groups if "HeavyHero" in g.collection_names][0]

    composited = composite_render_layers([(g_fg, fg_rgba), (g_bg, bg_rgba)], 8, 8, premultiplied=True)
    expected = fg_rgba + bg_rgba * (1.0 - 0.5)
    np.testing.assert_allclose(composited, expected, atol=1e-5)

    # Verify enable_aov_passes=True builds full Multi-Layer OpenEXR script & adapter execution spec
    aov_script = build_aov_multilayer_script()
    assert "OPEN_EXR_MULTILAYER" in aov_script
    assert "color_depth = '16'" in aov_script
    assert "exr_codec = 'ZIP'" in aov_script
    for attr in AOV_PASS_ATTRIBUTES:
        assert attr in aov_script

    adapter = BlenderAdapter()
    specs = adapter.evaluate_request({
        "input_path": str(_FIXTURE_SCENE_JSON),
        "frame_start": 1,
        "frame_end": 1,
        "active_workers": [low_ram_node, high_ram_node],
        "single_frame_mode": "render_layer_collections",
        "collections": [
            {"name": "HeavyHero", "poly_count": 3_200_000, "depth_order": 2.0, "estimated_bvh_ram_bytes": int(1.6 * 1024**3)},
            {"name": "DistantSkyAndWater", "poly_count": 200_000, "depth_order": 20.0, "estimated_bvh_ram_bytes": int(0.4 * 1024**3)},
        ],
        "enable_aov_passes": True,
    })
    assert len(specs) == 2
    assert all(s.parameters["single_frame_mode"] == "render_layer_collections" for s in specs)
    assert all(s.parameters["enable_aov_passes"] is True for s in specs)
    for spec in specs:
        joined = "\n".join(spec.execution_spec.args)
        assert "OPEN_EXR_MULTILAYER" in joined
        assert "use_pass_cryptomatte_object" in joined
        assert "use_pass_diffuse_direct" in joined
        assert "use_pass_glossy_indirect" in joined
        assert "use_pass_shadow" in joined


@pytest.mark.skipif(_BLENDER_BIN is None, reason="Blender binary not available")
def test_aov_multilayer_script_live_blender(tmp_path: Path) -> None:
    out_json = tmp_path / "aov_check.json"
    probe = (
        build_aov_multilayer_script()
        + "\nimport json\n"
        "s = bpy.context.scene\n"
        "vl = bpy.context.view_layer\n"
        "data = {\n"
        "  'fmt': s.render.image_settings.file_format,\n"
        "  'depth': s.render.image_settings.color_depth,\n"
        "  'codec': s.render.image_settings.exr_codec,\n"
        "  'z': vl.use_pass_z,\n"
        "  'mist': vl.use_pass_mist,\n"
        "  'diff_dir': vl.use_pass_diffuse_direct,\n"
        "  'glossy_ind': vl.use_pass_glossy_indirect,\n"
        "  'crypto_obj': vl.use_pass_cryptomatte_object,\n"
        "}\n"
        f"open(r'{out_json}', 'w').write(json.dumps(data))\n"
    )
    res = subprocess.run([_BLENDER_BIN, "-b", "--factory-startup", "--python-expr", probe], capture_output=True, text=True, timeout=60)
    assert res.returncode == 0, res.stderr
    info = json.loads(out_json.read_text(encoding="utf-8"))
    assert info["fmt"] == "OPEN_EXR_MULTILAYER"
    assert info["depth"] == "16"
    assert info["codec"] == "ZIP"
    assert info["z"] is True and info["mist"] is True
    assert info["diff_dir"] is True and info["glossy_ind"] is True and info["crypto_obj"] is True


# =============================================================================
# 3. Auto-Selection Matrix (Fix #26) & BlenderAdapter Integration (Fixes #20-23)
# =============================================================================


def test_choose_blender_distribution_plan_all_modes_zero_hardcoded_ids() -> None:
    workers = [
        _make_worker("alpha-node", cpus=4, ram_gb=4.0, ram_avail_gb=2.0),
        _make_worker("beta-node", cpus=16, ram_gb=32.0, ram_avail_gb=24.0, has_gpu=True, vram_gb=12.0),
    ]

    # 1. RENDER_LAYER_COLLECTIONS when estimated_ram_bytes > 65% of lowest worker free RAM
    plan_layers = choose_blender_distribution_plan(
        {"width": 1920, "height": 1080, "samples": 128, "estimated_ram_bytes": int(1.8 * 1024**3)},
        total_frames=1,
        active_workers=workers,
    )
    assert plan_layers.single_frame_mode == SingleFrameSplitMode.RENDER_LAYER_COLLECTIONS
    assert plan_layers.requires_fluid_bake is False

    # 2. SPATIAL_BORDER_TILES when >= 1080p fits in RAM
    plan_tiles = choose_blender_distribution_plan(
        {"width": 3840, "height": 2160, "samples": 64, "estimated_ram_bytes": 512 * 1024**2},
        total_frames=1,
        active_workers=workers,
    )
    assert plan_tiles.single_frame_mode == SingleFrameSplitMode.SPATIAL_BORDER_TILES

    # 3. MONTE_CARLO_SAMPLES when < 1080p, fits in RAM, and samples >= 64
    plan_mc = choose_blender_distribution_plan(
        {"width": 1280, "height": 720, "samples": 128, "estimated_ram_bytes": 256 * 1024**2},
        total_frames=1,
        active_workers=workers,
    )
    assert plan_mc.single_frame_mode == SingleFrameSplitMode.MONTE_CARLO_SAMPLES

    # 4. Unbaked fluid domain triggers requires_fluid_bake=True
    plan_fluid = choose_blender_distribution_plan(
        {
            "width": 3840,
            "height": 2160,
            "samples": 64,
            "estimated_ram_bytes": 256 * 1024**2,
            "physics_modifiers": [{"type": "FLUID", "fluid_type": "DOMAIN", "is_baked": False}],
        },
        total_frames=1,
        active_workers=workers,
    )
    assert plan_fluid.requires_fluid_bake is True
    assert plan_fluid.single_frame_mode == SingleFrameSplitMode.SPATIAL_BORDER_TILES

    # 5. Zero hardcoded "pc-a" or "pc-b" in src/aidars/adapters/blender/
    blender_dir = Path(__file__).resolve().parents[3] / "src" / "aidars" / "adapters" / "blender"
    for py_file in blender_dir.rglob("*.py"):
        content = py_file.read_text(encoding="utf-8", errors="ignore").lower()
        assert "pc-a" not in content, f"Hardcoded pc-a found in {py_file}"
        assert "pc-b" not in content, f"Hardcoded pc-b found in {py_file}"


def test_blender_adapter_wires_proportional_frames_tiles_mc_and_fluid_bake() -> None:
    workers = [
        _make_worker("weak-node", cpus=4, freq_mhz=2400.0, ram_gb=8.0),
        _make_worker("strong-node", cpus=16, freq_mhz=4200.0, ram_gb=32.0, has_gpu=True, vram_gb=12.0),
    ]
    adapter = BlenderAdapter()

    # A. Proportional multi-frame split
    anim_specs = adapter.evaluate_request({
        "input_path": str(_FIXTURE_SCENE_JSON),
        "frame_start": 1,
        "frame_end": 100,
        "active_workers": workers,
        "requires_gpu": True,
    })
    assert len(anim_specs) == 2
    c0_frames = anim_specs[0].parameters["frame_end"] - anim_specs[0].parameters["frame_start"] + 1
    c1_frames = anim_specs[1].parameters["frame_end"] - anim_specs[1].parameters["frame_start"] + 1
    assert c0_frames + c1_frames == 100
    assert c1_frames > c0_frames

    # B. Spatial Border Tiles wiring into ExecutionSpec
    tile_specs = adapter.evaluate_request({
        "input_path": str(_FIXTURE_SCENE_JSON),
        "frame_start": 1,
        "frame_end": 1,
        "width": 1920,
        "height": 1080,
        "active_workers": workers,
    })
    assert len(tile_specs) == 2
    assert all(s.parameters["single_frame_mode"] == "spatial_border_tiles" for s in tile_specs)
    assert all("use_border = True" in "\n".join(s.execution_spec.args) for s in tile_specs)

    # C. Monte Carlo Samples wiring into ExecutionSpec
    mc_specs = adapter.evaluate_request({
        "input_path": str(_FIXTURE_SCENE_JSON),
        "frame_start": 1,
        "frame_end": 1,
        "width": 800,
        "height": 600,
        "samples": 64,
        "active_workers": workers,
    })
    assert len(mc_specs) == 2
    assert all(s.parameters["single_frame_mode"] == "monte_carlo_samples" for s in mc_specs)
    assert mc_specs[0].parameters["seed"] == 1001
    assert mc_specs[1].parameters["seed"] == 1001 + 997
    assert mc_specs[1].parameters["samples"] > mc_specs[0].parameters["samples"]
    assert all("use_denoising = False" in "\n".join(s.execution_spec.args) for s in mc_specs)

    # D. Unbaked Fluid Domain Phase 1 Bake -> Phase 2 Render dependency wiring
    fluid_specs = adapter.evaluate_request({
        "input_path": str(_FIXTURE_SCENE_JSON),
        "frame_start": 1,
        "frame_end": 10,
        "active_workers": workers,
        "physics_modifiers": [{"type": "FLUID", "fluid_type": "DOMAIN", "is_baked": False}],
    })
    assert fluid_specs[0].task_type == "blender_fluid_bake"
    assert fluid_specs[0].parameters["bake_target_worker_id"] == "strong-node"
    for render_spec in fluid_specs[1:]:
        assert fluid_specs[0].workload_id in render_spec.depends_on
        assert "cache_directory" in "\n".join(render_spec.execution_spec.args)


def test_blender_factory_startup_flag_ordering_and_opt_out() -> None:
    """Fix #1: --factory-startup is placed immediately before -b unless load_user_addons=True."""
    from aidars.adapters.blender.fluid_cache import build_phase1_bake_workload_spec, detect_physics_domains

    workers = [_make_worker("n-1", cpus=8, ram_gb=16.0)]
    adapter = BlenderAdapter()
    default_specs = adapter.evaluate_request({
        "input_path": str(_FIXTURE_SCENE_JSON),
        "frame_start": 1,
        "frame_end": 4,
        "active_workers": workers,
    })
    args = default_specs[0].execution_spec.args
    b_idx = args.index("-b")
    assert b_idx >= 1 and args[b_idx - 1] == "--factory-startup"

    opt_out_specs = adapter.evaluate_request({
        "input_path": str(_FIXTURE_SCENE_JSON),
        "frame_start": 1,
        "frame_end": 4,
        "active_workers": workers,
        "load_user_addons": True,
    })
    assert "--factory-startup" not in opt_out_specs[0].execution_spec.args
    assert opt_out_specs[0].execution_spec.args[0] == "-b"

    det = detect_physics_domains({
        "fluid_domains": [{"object_name": "Domain", "modifier_name": "Fluid", "is_baked": False, "frame_start": 1, "frame_end": 6}]
    })
    bake_spec = build_phase1_bake_workload_spec("job-fs", "c" * 64, det, workers)
    bake_b_idx = bake_spec.execution_spec.args.index("-b")
    assert bake_b_idx >= 1 and bake_spec.execution_spec.args[bake_b_idx - 1] == "--factory-startup"


def test_fluid_bake_synchronous_replay_bobject_and_override_transmission() -> None:
    """Fix #2: fluid_cache uses REPLAY, BOBJECT, frame_set stepping, bake_meta.json, and zip packaging."""
    import ast
    from aidars.adapters.blender.fluid_cache import (
        build_fluid_bake_script,
        build_fluid_cache_override_script,
    )

    bake_script = build_fluid_bake_script(frame_start=1, frame_end=12, cache_format="OPENVDB")
    override_script = build_fluid_cache_override_script(fluid_cache_hash="d" * 64)
    ast.parse(bake_script)
    ast.parse(override_script)

    assert "ds.cache_type = 'REPLAY'" in bake_script
    assert "ds.cache_mesh_format = 'BOBJECT'" in bake_script
    assert "ds.use_mesh = True" in bake_script
    assert "scene.frame_set(f)" in bake_script
    assert "evaluated_depsgraph_get()" in bake_script
    assert "max_liquid_verts" in bake_script
    assert "bake_meta.json" in bake_script
    assert "fluid_vdb_cache.zip" in bake_script

    assert "zipfile.is_zipfile" in override_script
    assert "ds.cache_type = 'REPLAY'" in override_script
    assert "ds.cache_mesh_format = 'BOBJECT'" in override_script
    assert "transmission_bounces" in override_script


def test_collection_isolation_disables_compositor_and_sets_layer_film_transparent() -> None:
    """Fix #3: Layer 0 renders opaque sky/bg (film_transparent=False), Layer 1+ renders RGBA alpha, compositor disabled."""
    import ast
    from aidars.adapters.blender.single_frame import build_collection_isolation_script

    s0 = build_collection_isolation_script(["Background"], shared_light_collections=["Sun"], layer_index=0)
    s1 = build_collection_isolation_script(["Hero"], shared_light_collections=["Sun"], layer_index=1)
    ast.parse(s0)
    ast.parse(s1)

    assert "scene.use_nodes = False" in s0
    assert "scene.render.film_transparent = False" in s0
    assert "scene.use_nodes = False" in s1
    assert "scene.render.film_transparent = True" in s1

    workers = [_make_worker("n-low", cpus=4, ram_gb=8.0), _make_worker("n-high", cpus=16, ram_gb=32.0)]
    adapter = BlenderAdapter()
    specs = adapter.evaluate_request({
        "input_path": str(_FIXTURE_SCENE_JSON),
        "frame_start": 1,
        "frame_end": 1,
        "active_workers": workers,
        "single_frame_mode": "render_layer_collections",
        "collections": [
            {"name": "BgArch", "poly_count": 100_000, "depth_order": 20.0, "estimated_bvh_ram_bytes": int(0.4 * 1024**3)},
            {"name": "FgHero", "poly_count": 3_000_000, "depth_order": 2.0, "estimated_bvh_ram_bytes": int(1.6 * 1024**3)},
        ],
    })
    assert len(specs) == 2
    by_idx = {s.parameters["layer_index"]: "\n".join(s.execution_spec.args) for s in specs}
    assert "scene.use_nodes = False" in by_idx[0]
    assert "scene.render.film_transparent = False" in by_idx[0]
    assert "scene.use_nodes = False" in by_idx[1]
    assert "scene.render.film_transparent = True" in by_idx[1]


def test_restore_chronological_frame_names_from_shuffled_cas_blobs(tmp_path: Path) -> None:
    """Fix #4: Adapter emits postpass manifest writer and restore_chronological_frame_names unshuffles CAS blobs."""
    import hashlib
    import json
    from aidars.adapters.blender.adapter import restore_chronological_frame_names
    from aidars.adapters.blender.fluid_cache import restore_chronological_frame_names as reexported_restore

    assert reexported_restore is restore_chronological_frame_names

    adapter = BlenderAdapter()
    specs = adapter.evaluate_request({
        "input_path": str(_FIXTURE_SCENE_JSON),
        "frame_start": 1,
        "frame_end": 4,
        "active_workers": [_make_worker("n-1", cpus=8, ram_gb=16.0)],
    })
    assert "frame_manifest.json" in "\n".join(specs[0].execution_spec.args)

    cas_dir = tmp_path / "cas_blobs"
    cas_dir.mkdir()
    manifest: dict[str, str] = {}
    blob_paths: list[Path] = []
    for frame_num in (4, 1, 3, 2):  # Deliberately shuffled creation/pull order
        payload = f"FAKE_PNG_FRAME_{frame_num:04d}".encode("utf-8")
        digest = hashlib.sha256(payload).hexdigest()
        blob = cas_dir / digest  # Extensionless CAS blob name
        blob.write_bytes(payload)
        blob_paths.append(blob)
        manifest[digest] = f"frame_{frame_num:06d}.png"

    # Manifest itself stored as extensionless CAS hash blob (just like worker artifact staging)
    manifest_bytes = json.dumps(manifest).encode("utf-8")
    manifest_blob = cas_dir / hashlib.sha256(manifest_bytes).hexdigest()
    manifest_blob.write_bytes(manifest_bytes)

    dest = tmp_path / "restored_frames"
    restored = restore_chronological_frame_names([blob_paths[0], manifest_blob, blob_paths[1], blob_paths[2], blob_paths[3]], dest)

    assert [p.name for p in restored] == [
        "frame_000001.png",
        "frame_000002.png",
        "frame_000003.png",
        "frame_000004.png",
    ]
    for idx, p in enumerate(restored, start=1):
        assert p.read_bytes() == f"FAKE_PNG_FRAME_{idx:04d}".encode("utf-8")
