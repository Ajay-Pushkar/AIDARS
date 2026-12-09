from __future__ import annotations

import ast
import json
import os
import subprocess
import tarfile
import zipfile
from pathlib import Path

import numpy as np
import pytest

from aidars.adapters.blender.fluid_cache import (
    PhysicsDetectionResult,
    attach_fluid_cache_to_render_spec,
    build_fluid_bake_script,
    build_fluid_cache_override_script,
    build_phase1_bake_workload_spec,
    detect_physics_domains,
    inspect_blend_physics,
    select_bake_worker,
)
from aidars.adapters.blender.single_frame import (
    BorderTileAllocation,
    CollectionGroupAllocation,
    CollectionInfo,
    SampleChunkAllocation,
    SingleFrameSplitMode,
    _resolve_blender_bin,
    _save_png_array,
    composite_render_layers,
    estimate_collection_bvh_ram_bytes,
    fuse_sample_buffers,
    inspect_blender_collections_and_physics,
    partition_collections_by_ram,
    partition_monte_carlo_samples,
    partition_spatial_border_tiles,
    stitch_border_tiles,
)
from aidars.adapters.blender.visibility.analyzer import RenderRequirementAnalyzer
from aidars.adapters.blender.visibility.eligibility import EligibilityAnalyzer, _curve_indicates_visible_in_range
from aidars.adapters.blender.visibility.geometry import is_occluded
from aidars.adapters.blender.visibility.models import RenderRequest
from aidars.distributed.models import (
    ExecutionDescription,
    ExecutionShape,
    ExecutionSpec,
    WorkerCapabilities,
    WorkerInfo,
    WorkerResourceProfile,
    WorkerStatus,
    WorkloadSpec,
)
from aidars.distributed.placement import compute_worker_throughput_score

_BLENDER_BIN = _resolve_blender_bin()
_INTERIOR_BLEND = Path(__file__).resolve().parents[3] / "tests" / "data" / "InteriorTest.blend"


def _make_worker(
    idx: int,
    *,
    cpus: int = 8,
    freq_mhz: float = 3200.0,
    ram_gb: float = 16.0,
    ram_avail_gb: float | None = None,
    has_gpu: bool = False,
    vram_gb: float = 0.0,
    status: WorkerStatus = WorkerStatus.ACTIVE,
    can_execute: bool = True,
) -> WorkerResourceProfile:
    avail_gb = ram_gb if ram_avail_gb is None else ram_avail_gb
    return WorkerResourceProfile(
        worker_id=f"worker-node-{idx}",
        endpoint_url=f"http://10.0.0.{10 + idx}:8000",
        ip_address=f"10.0.0.{10 + idx}",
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
        status=status,
        can_execute_workloads=can_execute,
    )


# =============================================================================
# Mandate R1: Zero Hardcoded Worker IDs
# =============================================================================


def test_zero_hardcoded_worker_ids_in_new_modules() -> None:
    root = Path(__file__).resolve().parents[3] / "src" / "aidars" / "adapters" / "blender"
    for filename in ("single_frame.py", "fluid_cache.py"):
        text = (root / filename).read_text(encoding="utf-8").lower()
        assert "pc-a" not in text
        assert "pc-b" not in text


# =============================================================================
# Fix #17: Visibility Occlusion & Straddling F-Curve Eligibility
# =============================================================================


def test_is_occluded_requires_explicit_is_solid_opaque() -> None:
    cam = (0.0, -10.0, 0.0)
    target = {"min_pt": (-0.5, 9.5, -0.5), "max_pt": (0.5, 10.5, 0.5)}
    blocker_missing_flag = {"min_pt": (-5.0, 0.0, -5.0), "max_pt": (5.0, 1.0, 5.0)}
    blocker_false = {"min_pt": (-5.0, 0.0, -5.0), "max_pt": (5.0, 1.0, 5.0), "is_solid_opaque": False}
    blocker_true = {"min_pt": (-5.0, 0.0, -5.0), "max_pt": (5.0, 1.0, 5.0), "is_solid_opaque": True}

    assert is_occluded(target, [blocker_missing_flag], cam) is False
    assert is_occluded(target, [blocker_false], cam) is False
    assert is_occluded(target, [blocker_true], cam) is True


def test_eligibility_straddling_linear_bezier_vs_constant() -> None:
    # Hidden at frame 1 (1.0), revealed at frame 50 (0.0); chunk is [10, 20]
    linear_curve = {
        "data_path": "hide_render",
        "interpolation": "LINEAR",
        "keyframes": [
            {"frame": 1, "value": 1.0, "interpolation": "LINEAR"},
            {"frame": 50, "value": 0.0, "interpolation": "LINEAR"},
        ],
    }
    bezier_curve = [(1, 1.0), (50, 0.0)]
    constant_curve = {
        "data_path": "hide_render",
        "interpolation": "CONSTANT",
        "keyframes": [
            {"frame": 1, "value": 1.0, "interpolation": "CONSTANT"},
            {"frame": 50, "value": 0.0, "interpolation": "CONSTANT"},
        ],
    }

    assert EligibilityAnalyzer._curve_indicates_visible_in_range(linear_curve, 10, 20) is True
    assert _curve_indicates_visible_in_range(bezier_curve, 10, 20, interpolation="BEZIER") is True
    assert EligibilityAnalyzer._curve_indicates_visible_in_range(constant_curve, 10, 20) is False

    # Visible before chunk (frame 1 -> 0.0), hidden mid-chunk (frame 15 -> 1.0): still visible on [10..14]!
    hide_mid_range = {
        "data_path": "hide_render",
        "interpolation": "CONSTANT",
        "keyframes": [
            {"frame": 1, "value": 0.0, "interpolation": "CONSTANT"},
            {"frame": 15, "value": 1.0, "interpolation": "CONSTANT"},
        ],
    }
    assert EligibilityAnalyzer._curve_indicates_visible_in_range(hide_mid_range, 10, 20) is True

    # In-range keyframe hidden (15 -> 1.0) followed by LINEAR transition to (30 -> 0.0)
    reveal_after_inrange = {
        "data_path": "hide_render",
        "keyframes": [
            {"frame": 1, "value": 1.0, "interpolation": "CONSTANT"},
            {"frame": 15, "value": 1.0, "interpolation": "LINEAR"},
            {"frame": 30, "value": 0.0, "interpolation": "LINEAR"},
        ],
    }
    assert EligibilityAnalyzer._curve_indicates_visible_in_range(reveal_after_inrange, 10, 20) is True


def test_render_requirement_analyzer_delegates_straddling_curves() -> None:
    analyzer = RenderRequirementAnalyzer()
    camera = {
        "transform": {"location": [0.0, -10.0, 0.0], "direction": [0.0, 1.0, 0.0]},
        "camera": {"fov": 60.0},
    }

    def _scene_with_interp(interp: str) -> dict:
        return {
            "objects": [
                {
                    "name": "StraddlingObj",
                    "id": "obj-straddle",
                    "type": "MESH",
                    "transform": {"location": [0.0, 5.0, 0.0]},
                    "visibility": {"hide_render": True},
                    "animation": {
                        "curves": [
                            {
                                "data_path": "hide_render",
                                "interpolation": interp,
                                "keyframes": [
                                    {"frame": 1, "value": 1.0, "interpolation": interp},
                                    {"frame": 50, "value": 0.0, "interpolation": interp},
                                ],
                            }
                        ]
                    },
                }
            ]
        }

    req = RenderRequest(camera_id="cam", frame_start=10, frame_end=20)
    rep_linear = analyzer.analyze(snapshot=_scene_with_interp("LINEAR"), active_camera=camera, request=req)
    rep_const = analyzer.analyze(snapshot=_scene_with_interp("CONSTANT"), active_camera=camera, request=req)

    assert "StraddlingObj" in rep_linear.required_objects
    assert "StraddlingObj" not in rep_const.required_objects


# =============================================================================
# Fix #20: Monte Carlo Sample Partitioning & Buffer Fusion
# =============================================================================


def test_single_frame_split_mode_enum() -> None:
    assert SingleFrameSplitMode.MONTE_CARLO_SAMPLES.value == "monte_carlo_samples"
    assert SingleFrameSplitMode.SPATIAL_BORDER_TILES.value == "spatial_border_tiles"
    assert SingleFrameSplitMode.RENDER_LAYER_COLLECTIONS.value == "render_layer_collections"


def test_partition_monte_carlo_samples_proportional_and_seeds() -> None:
    slow = _make_worker(0, cpus=4, freq_mhz=2400.0, ram_gb=8.0, has_gpu=False)
    mid = _make_worker(1, cpus=8, freq_mhz=3200.0, ram_gb=16.0, has_gpu=False)
    fast_gpu = _make_worker(2, cpus=16, freq_mhz=4000.0, ram_gb=32.0, has_gpu=True, vram_gb=12.0)

    allocs = partition_monte_carlo_samples(256, [slow, mid, fast_gpu], requires_gpu=True)
    assert len(allocs) == 3
    assert all(isinstance(a, SampleChunkAllocation) for a in allocs)
    assert [a.seed for a in allocs] == [1001, 1001 + 997, 1001 + 2 * 997]
    assert allocs[2].samples > allocs[1].samples > allocs[0].samples
    assert all(a.samples >= 8 for a in allocs)
    assert sum(a.weight for a in allocs) == pytest.approx(1.0, abs=1e-9)


def test_partition_monte_carlo_samples_min_floor_and_worker_info_unwrap() -> None:
    w0 = WorkerInfo(
        worker_id="wrapped-0",
        endpoint_url="http://10.0.0.50:8000",
        ip_address="10.0.0.50",
        port=8000,
        resource_profile=_make_worker(50, cpus=4, ram_gb=4.0),
    )
    w1 = WorkerInfo(
        worker_id="wrapped-1",
        endpoint_url="http://10.0.0.51:8000",
        ip_address="10.0.0.51",
        port=8000,
        capabilities=WorkerCapabilities(cpu_cores=16, ram_bytes=32 * 1024**3, gpu_available=True, vram_bytes=8 * 1024**3),
    )
    allocs = partition_monte_carlo_samples(12, [w0, w1])
    assert all(a.samples >= 8 for a in allocs)
    assert sum(a.weight for a in allocs) == pytest.approx(1.0, abs=1e-9)

    with pytest.raises(ValueError):
        partition_monte_carlo_samples(64, [])
    with pytest.raises(ValueError):
        partition_monte_carlo_samples(0, [w0])


def test_fuse_sample_buffers_weighted_numpy_and_png(tmp_path: Path) -> None:
    buf_a = np.full((8, 12, 4), [0.8, 0.4, 0.0, 1.0], dtype=np.float32)
    buf_b = np.full((8, 12, 4), [0.0, 0.8, 0.4, 1.0], dtype=np.float32)

    out_png = tmp_path / "fused.png"
    fused = fuse_sample_buffers([(buf_a, 0.75), (buf_b, 0.25)], output_path=out_png, apply_oidn=False)
    expected = buf_a * 0.75 + buf_b * 0.25
    np.testing.assert_allclose(fused, expected, atol=1e-6)
    assert out_png.exists()

    # File-based PNG input roundtrip
    fused_from_file = fuse_sample_buffers([(out_png, 2.0), (out_png, 2.0)], apply_oidn=False)
    assert fused_from_file.shape == (8, 12, 4)

    with pytest.raises(ValueError):
        fuse_sample_buffers([])
    with pytest.raises(ValueError):
        fuse_sample_buffers([(buf_a, -0.5)])
    with pytest.raises(ValueError):
        fuse_sample_buffers([(buf_a, 0.0)])
    with pytest.raises(ValueError):
        fuse_sample_buffers([(buf_a, 1.0), (np.zeros((4, 4, 4), dtype=np.float32), 1.0)])


@pytest.mark.skipif(_BLENDER_BIN is None, reason="Blender binary not available")
def test_fuse_sample_buffers_live_blender_exr_oidn(tmp_path: Path) -> None:
    rng = np.random.default_rng(42)
    base = np.full((32, 32, 4), [0.5, 0.3, 0.2, 1.0], dtype=np.float32)
    noisy_a = np.clip(base + rng.normal(0.0, 0.08, size=(32, 32, 4)).astype(np.float32), 0.0, 1.0)
    noisy_b = np.clip(base + rng.normal(0.0, 0.08, size=(32, 32, 4)).astype(np.float32), 0.0, 1.0)
    noisy_a[..., 3] = 1.0
    noisy_b[..., 3] = 1.0

    exr_out = tmp_path / "fused_oidn.exr"
    denoised = fuse_sample_buffers(
        [(noisy_a, 0.5), (noisy_b, 0.5)],
        output_path=exr_out,
        apply_oidn=True,
        use_blender_oidn=True,
    )
    assert exr_out.exists()
    assert denoised.shape == (32, 32, 4)
    assert denoised.dtype == np.float32

    raw_avg = 0.5 * noisy_a + 0.5 * noisy_b
    assert float(np.std(denoised[..., :3] - base[..., :3])) < float(np.std(raw_avg[..., :3] - base[..., :3]))

    # Also test reading the written .exr back via fuse_sample_buffers without OIDN
    reloaded = fuse_sample_buffers([(exr_out, 1.0)], apply_oidn=False)
    np.testing.assert_allclose(reloaded, denoised, atol=1e-5)


# =============================================================================
# Fix #21: Spatial Border Tiles & Stitching
# =============================================================================


@pytest.mark.parametrize("n_workers,w,h", [(1, 100, 80), (2, 1920, 1080), (3, 101, 101), (5, 320, 240)])
def test_partition_spatial_border_tiles_exact_coverage(n_workers: int, w: int, h: int) -> None:
    workers = [
        _make_worker(i, cpus=4 * (i + 1), ram_gb=8.0 * (i + 1), has_gpu=(i % 2 == 1), vram_gb=4.0 * i)
        for i in range(n_workers)
    ]
    tiles = partition_spatial_border_tiles(w, h, workers)
    assert len(tiles) >= n_workers
    assert all(isinstance(t, BorderTileAllocation) for t in tiles)
    assert all(t.seed == 0 for t in tiles)
    assert sum(t.area_fraction for t in tiles) == pytest.approx(1.0, abs=1e-9)

    grid = np.zeros((h, w), dtype=np.int32)
    for t in tiles:
        c0, c1 = round(t.min_x * w), round(t.max_x * w)
        r0, r1 = round((1.0 - t.max_y) * h), round((1.0 - t.min_y) * h)
        assert c1 > c0 and r1 > r0
        grid[r0:r1, c0:c1] += 1
    assert np.all(grid == 1)


def test_partition_spatial_border_tiles_proportional_and_feathered() -> None:
    weak = _make_worker(0, cpus=2, freq_mhz=2000.0, ram_gb=4.0, has_gpu=False)
    strong = _make_worker(1, cpus=16, freq_mhz=4000.0, ram_gb=32.0, has_gpu=True, vram_gb=12.0)
    tiles = partition_spatial_border_tiles(200, 100, [weak, strong], feather_px=8)

    by_worker = {t.worker_id: t for t in tiles}
    assert by_worker[strong.worker_id].area_fraction > by_worker[weak.worker_id].area_fraction * 2.0
    for t in tiles:
        assert 0.0 <= t.render_min_x <= t.min_x < t.max_x <= t.render_max_x <= 1.0
        assert 0.0 <= t.render_min_y <= t.min_y < t.max_y <= t.render_max_y <= 1.0

    # min_tiles > len(workers)
    multi = partition_spatial_border_tiles(128, 128, [weak, strong], min_tiles=4)
    assert len(multi) == 4


def test_stitch_border_tiles_bottom_up_y_exact_and_feathered(tmp_path: Path) -> None:
    w, h = 64, 48
    img = np.zeros((h, w, 4), dtype=np.uint8)
    for r in range(h):
        for c in range(w):
            img[r, c] = [int((c / w) * 255), int((r / h) * 255), (r * 3 + c) % 256, 255]

    workers = [_make_worker(i, cpus=4 + 4 * i, ram_gb=8.0 * (i + 1)) for i in range(4)]

    # Exact 0-px stitching
    tiles_exact = partition_spatial_border_tiles(w, h, workers, feather_px=0)
    cropped_exact = []
    for t in tiles_exact:
        c0, c1 = round(t.render_min_x * w), round(t.render_max_x * w)
        r0, r1 = round((1.0 - t.render_max_y) * h), round((1.0 - t.render_min_y) * h)
        cropped_exact.append((t, img[r0:r1, c0:c1].copy()))

    out_png = tmp_path / "stitched.png"
    stitched_exact = stitch_border_tiles(cropped_exact, w, h, output_path=out_png)
    assert np.array_equal(stitched_exact, img)
    assert out_png.exists()

    # Feathered 8-px stitching
    tiles_feathered = partition_spatial_border_tiles(w, h, workers, feather_px=8)
    cropped_feathered = []
    for t in tiles_feathered:
        c0, c1 = round(t.render_min_x * w), round(t.render_max_x * w)
        r0, r1 = round((1.0 - t.render_max_y) * h), round((1.0 - t.render_min_y) * h)
        cropped_feathered.append((t, img[r0:r1, c0:c1].copy()))

    stitched_feathered = stitch_border_tiles(cropped_feathered, w, h)
    assert int(np.max(np.abs(stitched_feathered.astype(np.int32) - img.astype(np.int32)))) <= 1


# =============================================================================
# Fix #22: RAM-Bounded Render Layer Collections & Alpha-Over Compositing
# =============================================================================


def test_partition_collections_by_ram_enforces_budget_and_errors() -> None:
    assert estimate_collection_bvh_ram_bytes(1000, texture_bytes=512) == 1000 * 512 + 512

    low_ram = _make_worker(0, cpus=4, ram_gb=4.0, ram_avail_gb=4.0)  # 65% = 2.6 GiB
    high_ram = _make_worker(1, cpus=16, ram_gb=32.0, ram_avail_gb=32.0)  # 65% = 20.8 GiB

    gib = 1024**3
    cols = [
        CollectionInfo("HeroHall", poly_count=10_000_000, depth_order=12.0, estimated_bvh_ram_bytes=int(5.0 * gib)),
        CollectionInfo("PropsA", poly_count=1_000_000, depth_order=6.0, estimated_bvh_ram_bytes=int(1.0 * gib)),
        CollectionInfo("PropsB", poly_count=1_000_000, depth_order=3.0, estimated_bvh_ram_bytes=int(1.0 * gib)),
    ]
    allocs = partition_collections_by_ram(cols, [low_ram, high_ram], ram_fraction=0.65)
    assert len(allocs) == 2
    assert all(isinstance(a, CollectionGroupAllocation) for a in allocs)
    for alloc in allocs:
        assert alloc.estimated_ram_bytes <= alloc.worker_ram_budget_bytes
    assigned = [name for alloc in allocs for name in alloc.collection_names]
    assert sorted(assigned) == ["HeroHall", "PropsA", "PropsB"]

    # Oversized collection exceeds max worker budget -> ValueError
    too_big = [CollectionInfo("Massive", poly_count=100_000_000, depth_order=1.0, estimated_bvh_ram_bytes=int(25.0 * gib))]
    with pytest.raises(ValueError, match="Massive"):
        partition_collections_by_ram(too_big, [low_ram, high_ram], ram_fraction=0.65)

    # Best-fit decreasing fallback when load-balanced pass fragments
    w_a = _make_worker(10, cpus=4, ram_gb=10.0, ram_avail_gb=10.0)   # budget 6.5 GiB
    w_b = _make_worker(11, cpus=16, ram_gb=10.0, ram_avail_gb=10.0)  # budget 6.5 GiB (higher score)
    tight_cols = [
        CollectionInfo("C1", poly_count=100, depth_order=1.0, estimated_bvh_ram_bytes=int(4.0 * gib)),
        CollectionInfo("C2", poly_count=100, depth_order=2.0, estimated_bvh_ram_bytes=int(4.0 * gib)),
        CollectionInfo("C3", poly_count=100, depth_order=3.0, estimated_bvh_ram_bytes=int(2.4 * gib)),
        CollectionInfo("C4", poly_count=100, depth_order=4.0, estimated_bvh_ram_bytes=int(2.4 * gib)),
    ]
    tight_allocs = partition_collections_by_ram(tight_cols, [w_a, w_b], ram_fraction=0.65)
    assert sum(len(a.collection_names) for a in tight_allocs) == 4
    assert all(a.estimated_ram_bytes <= a.worker_ram_budget_bytes for a in tight_allocs)


def test_composite_render_layers_back_to_front_alpha_over(tmp_path: Path) -> None:
    # Deliberately supply layers out of order: front (depth=2), back (depth=10), mid (depth=5)
    back = np.full((4, 4, 4), [0.2, 0.2, 0.8, 1.0], dtype=np.float32)  # opaque blue
    mid = np.full((4, 4, 4), [0.0, 0.5, 0.0, 0.5], dtype=np.float32)   # premult 50% green (straight G=1.0)
    front = np.full((4, 4, 4), [0.5, 0.0, 0.0, 0.5], dtype=np.float32) # premult 50% red (straight R=1.0)

    # Expected:
    # step1 (back): [0.2, 0.2, 0.8, 1.0]
    # step2 (mid over back): [0, 0.5, 0, 0.5] + 0.5 * [0.2, 0.2, 0.8, 1.0] = [0.1, 0.6, 0.4, 1.0]
    # step3 (front over mid_back): [0.5, 0, 0, 0.5] + 0.5 * [0.1, 0.6, 0.4, 1.0] = [0.55, 0.3, 0.2, 1.0]
    out_png = tmp_path / "comp.png"
    comp = composite_render_layers(
        [
            (CollectionGroupAllocation("w-front", 0, ["Front"], 10, 100, depth_order=2.0, worker_ram_budget_bytes=1000), front),
            ({"depth_order": 10.0}, back),
            (5.0, mid),
        ],
        width=4,
        height=4,
        output_path=out_png,
        premultiplied=True,
    )
    expected = np.full((4, 4, 4), [0.55, 0.3, 0.2, 1.0], dtype=np.float32)
    np.testing.assert_allclose(comp, expected, atol=1e-6)
    assert out_png.exists()

    # Non-premultiplied straight RGBA input
    straight_front = np.full((4, 4, 4), [1.0, 0.0, 0.0, 0.5], dtype=np.float32)
    straight_mid = np.full((4, 4, 4), [0.0, 1.0, 0.0, 0.5], dtype=np.float32)
    comp_straight = composite_render_layers(
        [(10.0, back), (5.0, straight_mid), (2.0, straight_front)],
        width=4,
        height=4,
        premultiplied=False,
    )
    np.testing.assert_allclose(comp_straight, expected, atol=1e-6)


@pytest.mark.skipif(_BLENDER_BIN is None or not _INTERIOR_BLEND.exists(), reason="Blender or InteriorTest.blend unavailable")
def test_inspect_blender_collections_live_interior_blend() -> None:
    info = inspect_blender_collections_and_physics(_INTERIOR_BLEND)
    cols = {c["name"]: c for c in info["collections"]}
    assert "Eviroment" in cols
    assert cols["Eviroment"]["poly_count"] > cols["Eviroment"]["base_poly_count"]
    assert cols["Eviroment"]["estimated_bvh_ram_bytes"] == cols["Eviroment"]["poly_count"] * 512
    assert "Light" in cols
    assert cols["Light"]["is_light_only"] is True
    assert cols["Light"]["light_count"] == 10
    assert "Light" in info["shared_light_collections"]
    assert info["total_poly_count"] > 0


# =============================================================================
# Fix #23: Fluid / Cloth / Soft-Body Bake Pipeline
# =============================================================================


def test_detect_physics_domains_and_select_bake_worker(tmp_path: Path) -> None:
    unbaked_scene = {
        "metadata": {"frame_start": 1, "frame_end": 120},
        "objects": [
            {
                "name": "FluidDomain",
                "modifiers": [
                    {
                        "name": "Fluid",
                        "type": "FLUID",
                        "fluid_type": "DOMAIN",
                        "domain_type": "LIQUID",
                        "cache_directory": str(tmp_path / "missing_cache"),
                        "cache_data_format": "OPENVDB",
                        "is_baked": False,
                        "frame_start": 1,
                        "frame_end": 120,
                    }
                ],
            },
            {
                "name": "Inflow",
                "modifiers": [{"name": "FluidFlow", "type": "FLUID", "fluid_type": "FLOW"}],
            },
            {
                "name": "BannerCloth",
                "modifiers": [{"name": "Cloth", "type": "CLOTH", "is_baked": False}],
            },
        ],
    }
    res = detect_physics_domains(unbaked_scene)
    assert isinstance(res, PhysicsDetectionResult)
    assert res.has_physics is True
    assert res.has_fluid_domain is True
    assert res.has_unbaked_fluid_domain is True
    assert res.has_unbaked_physics is True
    assert len(res.fluid_domains) == 1
    assert len(res.cloth_softbody_modifiers) == 1
    assert res.recommended_bake_frames == (1, 120)

    # Baked VDB directory on disk marks fluid domain as baked
    vdb_dir = tmp_path / "baked_vdb"
    vdb_dir.mkdir()
    (vdb_dir / "fluid_data_0001.vdb").write_bytes(b"VDB")
    baked_scene = {
        "physics_modifiers": [
            {
                "object_name": "FluidDomain",
                "modifier_name": "Fluid",
                "modifier_type": "FLUID",
                "fluid_type": "DOMAIN",
                "cache_directory": str(vdb_dir),
            }
        ]
    }
    baked_res = detect_physics_domains(baked_scene)
    assert baked_res.has_fluid_domain is True
    assert baked_res.has_unbaked_fluid_domain is False

    # select_bake_worker maximizes (ram_available_bytes, throughput_score)
    w_low_ram = _make_worker(0, cpus=32, ram_gb=8.0, ram_avail_gb=6.0, has_gpu=True, vram_gb=12.0)
    w_high_ram_slow = _make_worker(1, cpus=4, ram_gb=64.0, ram_avail_gb=50.0)
    w_high_ram_fast = _make_worker(2, cpus=16, ram_gb=64.0, ram_avail_gb=50.0, has_gpu=True, vram_gb=8.0)
    chosen = select_bake_worker([w_low_ram, w_high_ram_slow, w_high_ram_fast])
    assert chosen.worker_id == w_high_ram_fast.worker_id


def test_fluid_bake_and_override_scripts_and_pipeline_specs() -> None:
    bake_script = build_fluid_bake_script(frame_start=1, frame_end=48, cache_format="OPENVDB")
    override_script = build_fluid_cache_override_script()
    ast.parse(bake_script)
    ast.parse(override_script)
    assert "OPENVDB" in bake_script
    assert "REPLAY" in bake_script
    assert "BOBJECT" in bake_script
    assert "scene.frame_set" in bake_script
    assert "fluid_vdb_cache.zip" in bake_script
    assert "bake_meta.json" in bake_script
    assert "cache_directory" in override_script
    assert "aidar_fluid_cache.json" in override_script
    assert "transmission_bounces" in override_script

    workers = [_make_worker(0, cpus=4, ram_gb=8.0), _make_worker(1, cpus=16, ram_gb=32.0)]
    scene_hash = "a" * 64
    cache_hash = "b" * 64
    det = detect_physics_domains(
        {"fluid_domains": [{"object_name": "Domain", "modifier_name": "Fluid", "is_baked": False, "frame_start": 1, "frame_end": 24}]}
    )

    bake_spec = build_phase1_bake_workload_spec("job-fluid-1", scene_hash, det, workers)
    assert bake_spec.parameters["phase"] == "fluid_bake"
    assert bake_spec.parameters["bake_target_worker_id"] == "worker-node-1"
    assert bake_spec.execution_spec is not None
    assert "blender" in bake_spec.execution_spec.executable

    base_render = WorkloadSpec(
        workload_id="job-fluid-1-render-0",
        job_id="job-fluid-1",
        task_type="blender_render",
        input_asset_hashes={scene_hash},
        execution_spec=ExecutionSpec(
            executable="blender",
            args=["-b", f"inputs/{scene_hash}", "-s", "1", "-e", "24", "-a"],
        ),
    )
    wired_render = attach_fluid_cache_to_render_spec(base_render, bake_spec.workload_id, fluid_cache_hash=cache_hash)
    assert bake_spec.workload_id in wired_render.depends_on
    assert cache_hash in wired_render.input_asset_hashes
    assert wired_render.execution_spec is not None
    assert wired_render.execution_spec.env["AIDAR_FLUID_CACHE_HASH"] == cache_hash
    # Override script injected before -s render flags
    assert wired_render.execution_spec.args.index("--python-expr") < wired_render.execution_spec.args.index("-s")

    desc = ExecutionDescription(
        execution_shape=ExecutionShape.PIPELINE,
        workloads=[bake_spec, wired_render],
    )
    assert desc.execution_shape == ExecutionShape.PIPELINE


@pytest.mark.skipif(_BLENDER_BIN is None, reason="Blender binary not available")
def test_fluid_cache_live_blender_detection_bake_and_override(tmp_path: Path) -> None:
    blend_path = tmp_path / "fluid_test.blend"
    create_script = (
        "import bpy\n"
        "bpy.ops.wm.read_factory_settings(use_empty=True)\n"
        "bpy.ops.mesh.primitive_cube_add(size=4.0, location=(0, 0, 0))\n"
        "dom = bpy.context.active_object\n"
        "dom.name = 'FluidDomain'\n"
        "mod = dom.modifiers.new('Fluid', 'FLUID')\n"
        "mod.fluid_type = 'DOMAIN'\n"
        "mod.domain_settings.domain_type = 'GAS'\n"
        "mod.domain_settings.resolution_max = 16\n"
        "mod.domain_settings.cache_frame_start = 1\n"
        "mod.domain_settings.cache_frame_end = 2\n"
        "bpy.ops.mesh.primitive_uv_sphere_add(radius=0.5, location=(0, 0, 0))\n"
        "flow = bpy.context.active_object\n"
        "flow.name = 'FluidInflow'\n"
        "fmod = flow.modifiers.new('FluidFlow', 'FLUID')\n"
        "fmod.fluid_type = 'FLOW'\n"
        "fmod.flow_settings.flow_type = 'SMOKE'\n"
        "fmod.flow_settings.flow_behavior = 'INFLOW'\n"
        f"bpy.ops.wm.save_as_mainfile(filepath={str(blend_path)!r})\n"
    )
    subprocess.run([_BLENDER_BIN, "-b", "--factory-startup", "--python-expr", create_script], check=True, capture_output=True, text=True, timeout=60.0)

    inspected = inspect_blend_physics(blend_path)
    det = detect_physics_domains(inspected)
    assert det.has_fluid_domain is True
    assert det.has_unbaked_fluid_domain is True

    # Run Phase 1 bake script inside an isolated sandbox directory
    bake_sandbox = tmp_path / "bake_sandbox"
    bake_sandbox.mkdir()
    bake_script = build_fluid_bake_script(frame_start=1, frame_end=2, cache_format="OPENVDB")
    subprocess.run(
        [_BLENDER_BIN, "-b", "--factory-startup", str(blend_path), "--python-expr", bake_script],
        cwd=str(bake_sandbox),
        check=True,
        capture_output=True,
        text=True,
        timeout=120.0,
    )
    bundle = bake_sandbox / "outputs" / "fluid_vdb_cache.zip"
    meta_file = bake_sandbox / "outputs" / "bake_meta.json"
    assert bundle.exists()
    assert meta_file.exists()
    meta_data = json.loads(meta_file.read_text(encoding="utf-8"))
    assert meta_data["cache_type"] == "REPLAY"
    assert meta_data["cache_mesh_format"] == "BOBJECT"
    assert len(meta_data["domains"]) == 1
    with zipfile.ZipFile(bundle, "r") as zf:
        names = zf.namelist()
        assert "aidar_fluid_cache.json" in names
        assert any(n.endswith(".vdb") for n in names)

    # Run Phase 2 override script in a render sandbox and verify ds.cache_directory points to extracted cache
    render_sandbox = tmp_path / "render_sandbox"
    (render_sandbox / "inputs").mkdir(parents=True)
    staged_hash = "c" * 64
    (render_sandbox / "inputs" / staged_hash).write_bytes(bundle.read_bytes())

    override_script = build_fluid_cache_override_script(fluid_cache_hash=staged_hash)
    verify_script = override_script + (
        "\nimport json\n"
        "dom = bpy.data.objects['FluidDomain']\n"
        "ds = dom.modifiers['Fluid'].domain_settings\n"
        "print('OVERRIDE_CHECK:' + json.dumps({'dir': ds.cache_directory, 'type': ds.cache_type, 'fmt': ds.cache_data_format}))\n"
    )
    proc = subprocess.run(
        [_BLENDER_BIN, "-b", "--factory-startup", str(blend_path), "--python-expr", verify_script],
        cwd=str(render_sandbox),
        check=True,
        capture_output=True,
        text=True,
        timeout=60.0,
    )
    assert "OVERRIDE_CHECK:" in proc.stdout
    assert "fluid_cache_staged" in proc.stdout


# =============================================================================
# Iteration 2 Regression Tests: HDR PNG Clamping, Bare Blender Resolution, Curves None
# =============================================================================


def test_save_png_array_hdr_float32_and_oidn_overshoot_clamping(tmp_path: Path) -> None:
    from PIL import Image

    # Direct _save_png_array with HDR > 1.0 and OIDN negative overshoot < 0.0
    hdr_arr = np.array(
        [
            [[1.5, 0.5, 0.0, 1.0], [-0.05, 0.0, 2.5, 1.2]],
            [[0.0, 1.0, 0.5, 0.5], [3.0, -0.2, 0.25, 0.0]],
        ],
        dtype=np.float32,
    )
    direct_png = tmp_path / "hdr_direct.png"
    _save_png_array(hdr_arr, direct_png)
    with Image.open(direct_png) as im:
        px = np.asarray(im)
    np.testing.assert_array_equal(px[0, 0], [255, 128, 0, 255])
    np.testing.assert_array_equal(px[0, 1], [0, 0, 255, 255])
    np.testing.assert_array_equal(px[1, 0], [0, 255, 128, 128])
    np.testing.assert_array_equal(px[1, 1], [255, 0, 64, 0])

    # Direct uint8 passthrough stays unscaled [0, 255]
    u8_arr = np.array([[[200, 100, 50, 255]]], dtype=np.uint8)
    u8_png = tmp_path / "u8_direct.png"
    _save_png_array(u8_arr, u8_png)
    with Image.open(u8_png) as im:
        np.testing.assert_array_equal(np.asarray(im), u8_arr)

    # fuse_sample_buffers HDR + overshoot -> .png
    fused_png = tmp_path / "hdr_fused.png"
    buf_a = np.full((2, 2, 4), [2.0, 0.5, -0.1, 1.0], dtype=np.float32)
    buf_b = np.full((2, 2, 4), [1.0, 0.5, -0.1, 1.0], dtype=np.float32)
    fuse_sample_buffers([(buf_a, 0.5), (buf_b, 0.5)], output_path=fused_png, apply_oidn=False)
    with Image.open(fused_png) as im:
        fused_px = np.asarray(im)
    np.testing.assert_array_equal(fused_px[0, 0], [255, 128, 0, 255])

    # composite_render_layers HDR + overshoot -> .png
    comp_png = tmp_path / "hdr_comp.png"
    composite_render_layers(
        [({"depth_order": 5.0}, hdr_arr)],
        width=2,
        height=2,
        output_path=comp_png,
        premultiplied=True,
    )
    with Image.open(comp_png) as im:
        comp_px = np.asarray(im)
    np.testing.assert_array_equal(comp_px[0, 0], [255, 128, 0, 255])
    np.testing.assert_array_equal(comp_px[0, 1], [0, 0, 255, 255])

    # stitch_border_tiles float32 HDR -> .png
    stitch_png = tmp_path / "hdr_stitch.png"
    workers = [_make_worker(0, cpus=4, ram_gb=8.0), _make_worker(1, cpus=4, ram_gb=8.0)]
    tiles = partition_spatial_border_tiles(4, 2, workers, feather_px=0)
    tile_inputs = []
    for t in tiles:
        c0, c1 = round(t.render_min_x * 4), round(t.render_max_x * 4)
        r0, r1 = round((1.0 - t.render_max_y) * 2), round((1.0 - t.render_min_y) * 2)
        tile_arr = np.full((r1 - r0, c1 - c0, 4), [1.5, -0.05, 0.5, 1.0], dtype=np.float32)
        tile_inputs.append((t, tile_arr))
    stitch_border_tiles(tile_inputs, 4, 2, output_path=stitch_png)
    with Image.open(stitch_png) as im:
        stitch_px = np.asarray(im)
    np.testing.assert_array_equal(stitch_px[0, 0], [255, 0, 128, 255])


def test_resolve_blender_bin_bare_name_delegates_to_runtime_resolver(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import aidars.adapters.blender.single_frame as sf

    fake_bin = tmp_path / "discovered_blender.exe"
    fake_bin.write_bytes(b"")

    orig_exists = sf.os.path.exists
    monkeypatch.setattr(
        sf.os.path,
        "exists",
        lambda p: False if str(p) in ("blender", "blender.exe") else orig_exists(p),
    )
    monkeypatch.setattr(sf.shutil, "which", lambda _cmd: None)

    calls: list[str] = []

    def _fake_runtime_resolver(exe: str) -> str:
        calls.append(exe)
        return str(fake_bin)

    monkeypatch.setattr(sf, "_runtime_resolve_executable", _fake_runtime_resolver)

    assert _resolve_blender_bin("blender") == str(fake_bin)
    assert _resolve_blender_bin("blender.exe") == str(fake_bin)
    assert calls == ["blender", "blender.exe"]

    # Explicit directory path that does not exist should NOT fall back to runtime resolver
    missing_explicit = str(tmp_path / "nonexistent_dir" / "blender.exe")
    assert _resolve_blender_bin(missing_explicit) is None
    assert calls == ["blender", "blender.exe"]


def test_render_requirement_analyzer_handles_curves_none_safely() -> None:
    analyzer = RenderRequirementAnalyzer()
    camera = {
        "transform": {"location": [0.0, -10.0, 0.0], "direction": [0.0, 1.0, 0.0]},
        "camera": {"fov": 60.0},
    }
    scene = {
        "objects": [
            {
                "name": "VisibleWithNoneCurves",
                "id": "obj-vis-none",
                "type": "MESH",
                "transform": {"location": [0.0, 5.0, 0.0]},
                "visibility": {"hide_render": False},
                "animation": {"curves": None},
            },
            {
                "name": "HiddenWithNoneCurves",
                "id": "obj-hid-none",
                "type": "MESH",
                "transform": {"location": [1.0, 5.0, 0.0]},
                "visibility": {"hide_render": True},
                "animation": {"curves": None},
            },
        ]
    }
    req = RenderRequest(camera_id="cam", frame_start=1, frame_end=10)
    rep = analyzer.analyze(snapshot=scene, active_camera=camera, request=req)
    assert "VisibleWithNoneCurves" in rep.required_objects
    assert "HiddenWithNoneCurves" not in rep.required_objects
