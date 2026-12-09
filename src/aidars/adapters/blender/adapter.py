from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import uuid
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence

from aidars.adapters.base import ApplicationAdapter
from aidars.adapters.blender.fluid_cache import (
    attach_fluid_cache_to_render_spec,
    build_phase1_bake_workload_spec,
    detect_physics_domains,
    restore_chronological_frame_names,
)
from aidars.adapters.blender.intelligence.scene_engine import SceneEngine
from aidars.adapters.blender.single_frame import (
    SingleFrameSplitMode,
    _as_profile,
    build_aov_multilayer_script,
    build_border_tile_script,
    build_collection_isolation_script,
    build_monte_carlo_sample_script,
    fuse_sample_buffers,
    inspect_blender_collections_and_physics,
    partition_collections_by_ram,
    partition_monte_carlo_samples,
    partition_spatial_border_tiles,
)
from aidars.core.assets.manager import AssetManager
from aidars.distributed.models import ExecutionSpec, OutputVerificationPolicy, WorkloadSpec
from aidars.distributed.placement import compute_worker_throughput_score
from aidars.distributed.runtime import resolve_executable_path


BLENDER_FRAME_MANIFEST_POSTPASS_CODE = """
import hashlib
import json
import os
import bpy

def _aidar_write_frame_manifest():
    scene = bpy.context.scene
    candidates = []
    try:
        rpath = str(getattr(scene.render, "filepath", "") or "")
        if rpath:
            rdir = os.path.dirname(bpy.path.abspath(rpath))
            if rdir and os.path.isdir(rdir):
                candidates.append(rdir)
    except Exception:
        pass
    cwd_out = os.path.abspath("outputs")
    if cwd_out not in candidates and os.path.isdir(cwd_out):
        candidates.append(cwd_out)
    out_dir = candidates[0] if candidates else cwd_out
    os.makedirs(out_dir, exist_ok=True)
    manifest = {}
    for fn in sorted(os.listdir(out_dir)):
        if fn in ("frame_manifest.json", "bake_meta.json") or fn.endswith((".json", ".zip", ".tar")):
            continue
        full = os.path.join(out_dir, fn)
        if not os.path.isfile(full):
            continue
        h = hashlib.sha256()
        with open(full, "rb") as f:
            for chunk in iter(lambda: f.read(65536), b""):
                h.update(chunk)
        manifest[h.hexdigest()] = fn
    manifest_path = os.path.join(out_dir, "frame_manifest.json")
    with open(manifest_path, "w", encoding="utf-8") as mf:
        json.dump(manifest, mf, indent=2, sort_keys=True)

_aidar_write_frame_manifest()
""".strip()


@dataclass(frozen=True)
class BlenderDistributionPlan:
    """Selected decomposition strategy for a Blender job."""

    single_frame_mode: Optional[SingleFrameSplitMode] = None
    requires_fluid_bake: bool = False
    reason: str = ""


def choose_blender_distribution_plan(
    scene_meta: Dict[str, Any],
    total_frames: int,
    active_workers: Sequence[Any],
    single_frame_mode: Optional[str] = None,
    requires_gpu: bool = False,
) -> BlenderDistributionPlan:
    """Choose a hardware-adaptive Blender distribution plan without worker-name assumptions."""
    workers = list(active_workers or [])
    profiles = [_as_profile(w) for w in workers]
    lowest_free_ram_bytes = min(
        (int(p.ram_available_bytes or 0) for p in profiles),
        default=0,
    )
    estimated_ram_bytes = int(
        scene_meta.get("estimated_ram_bytes")
        or scene_meta.get("total_estimated_bvh_ram_bytes")
        or 0
    )
    width = int(scene_meta.get("width") or scene_meta.get("resolution_x") or 0)
    height = int(scene_meta.get("height") or scene_meta.get("resolution_y") or 0)
    samples = int(scene_meta.get("samples") or 0)

    unbaked_fluid = bool(scene_meta.get("has_unbaked_fluid", False))
    if not unbaked_fluid:
        for modifier in scene_meta.get("physics_modifiers", []) or []:
            modifier_type = str(
                modifier.get("type") or modifier.get("modifier_type") or ""
            ).upper()
            fluid_type = str(modifier.get("fluid_type") or "").upper()
            if modifier_type in ("FLUID", "CLOTH", "SOFT_BODY") and (
                modifier_type != "FLUID" or fluid_type == "DOMAIN"
            ):
                if not bool(modifier.get("is_baked", False)):
                    unbaked_fluid = True
                    break

    if total_frames >= max(1, len(workers)):
        return BlenderDistributionPlan(
            requires_fluid_bake=unbaked_fluid,
            reason="multi_frame_animation",
        )

    if single_frame_mode:
        try:
            mode = SingleFrameSplitMode(str(single_frame_mode))
        except ValueError:
            mode = None
        if mode is not None:
            return BlenderDistributionPlan(
                single_frame_mode=mode,
                requires_fluid_bake=unbaked_fluid,
                reason="explicit_single_frame_mode",
            )

    if lowest_free_ram_bytes > 0 and estimated_ram_bytes > 0.65 * lowest_free_ram_bytes:
        return BlenderDistributionPlan(
            single_frame_mode=SingleFrameSplitMode.RENDER_LAYER_COLLECTIONS,
            requires_fluid_bake=unbaked_fluid,
            reason="estimated_ram_exceeds_lowest_worker_budget",
        )

    if width * height >= 1920 * 1080:
        return BlenderDistributionPlan(
            single_frame_mode=SingleFrameSplitMode.SPATIAL_BORDER_TILES,
            requires_fluid_bake=unbaked_fluid,
            reason="high_resolution_single_frame",
        )

    if samples >= 64:
        return BlenderDistributionPlan(
            single_frame_mode=SingleFrameSplitMode.MONTE_CARLO_SAMPLES,
            requires_fluid_bake=unbaked_fluid,
            reason="high_sample_count_fit_in_ram",
        )

    if unbaked_fluid:
        return BlenderDistributionPlan(
            single_frame_mode=None,
            requires_fluid_bake=True,
            reason="bake_fluid_before_render",
        )

    return BlenderDistributionPlan(reason="default_single_frame_render")


BLENDER_UNIVERSAL_PREPASS_CODE = (
    "import bpy, os, sys\n"
    "scene = bpy.context.scene\n"
    "total_cpus = os.cpu_count() or 4\n"
    "cpu_threads = max(1, total_cpus - 2) if total_cpus >= 8 else max(1, total_cpus - 1)\n"
    "scene.render.threads_mode = 'FIXED'\n"
    "scene.render.threads = cpu_threads\n"
    "scene.render.use_persistent_data = False\n"
    "def _aidar_free_ram_gb():\n"
    "    try:\n"
    "        import psutil\n"
    "        return psutil.virtual_memory().available / float(1024**3)\n"
    "    except Exception:\n"
    "        pass\n"
    "    try:\n"
    "        if os.name == 'nt':\n"
    "            import ctypes\n"
    "            class _MEMSTAT(ctypes.Structure):\n"
    "                _fields_ = [\n"
    "                    ('dwLength', ctypes.c_ulong), ('dwMemoryLoad', ctypes.c_ulong),\n"
    "                    ('ullTotalPhys', ctypes.c_uint64), ('ullAvailPhys', ctypes.c_uint64),\n"
    "                    ('ullTotalPageFile', ctypes.c_uint64), ('ullAvailPageFile', ctypes.c_uint64),\n"
    "                    ('ullTotalVirtual', ctypes.c_uint64), ('ullAvailVirtual', ctypes.c_uint64),\n"
    "                    ('ullAvailExtendedVirtual', ctypes.c_uint64),\n"
    "                ]\n"
    "            ms = _MEMSTAT()\n"
    "            ms.dwLength = ctypes.sizeof(_MEMSTAT)\n"
    "            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(ms)):\n"
    "                return ms.ullAvailPhys / float(1024**3)\n"
    "        elif os.path.exists('/proc/meminfo'):\n"
    "            with open('/proc/meminfo', 'r') as _mf:\n"
    "                for _line in _mf:\n"
    "                    if _line.startswith('MemAvailable:'):\n"
    "                        return int(_line.split()[1]) / (1024.0 * 1024.0)\n"
    "    except Exception:\n"
    "        pass\n"
    "    return 8.0\n"
    "free_ram_gb = _aidar_free_ram_gb()\n"
    "adaptive_tile = 256 if free_ram_gb < 5.0 else (512 if free_ram_gb < 12.0 else 1024)\n"
    "if hasattr(scene, 'cycles'):\n"
    "    if hasattr(scene.cycles, 'use_auto_tile'):\n"
    "        scene.cycles.use_auto_tile = True\n"
    "    if hasattr(scene.cycles, 'tile_size'):\n"
    "        scene.cycles.tile_size = adaptive_tile\n"
    "scene.render.use_simplify = False\n"
    "if scene.render.resolution_x * (scene.render.resolution_percentage / 100.0) < 1024:\n"
    "    scene.render.resolution_percentage = 100\n"
    "if hasattr(scene.render, 'use_sequencer'):\n"
    "    scene.render.use_sequencer = False\n"
    "scene.render.image_settings.file_format = 'PNG'\n"
    "scene.render.use_file_extension = True\n"
    "if hasattr(scene, 'cycles') and hasattr(scene.cycles, 'denoising_prefilter'):\n"
    "    scene.cycles.denoising_prefilter = 'ACCURATE'\n"
    "if hasattr(scene, 'cycles') and hasattr(scene.cycles, 'use_light_tree'):\n"
    "    scene.cycles.use_light_tree = False\n"
    "if scene.world and hasattr(scene.world, 'cycles') and hasattr(scene.world.cycles, 'sampling_method'):\n"
    "    scene.world.cycles.sampling_method = 'NONE'\n"
    "if scene.world and scene.world.node_tree:\n"
    "    for node in scene.world.node_tree.nodes:\n"
    "        if node.type in ('TEX_IMAGE', 'TEX_ENVIRONMENT'):\n"
    "            img = getattr(node, 'image', None)\n"
    "            if img is None or img.size[0] == 0 or not getattr(img, 'has_data', True):\n"
    "                node.mute = True\n"
    "for obj in scene.objects:\n"
    "    if obj.type == 'MESH':\n"
    "        obj.visible_shadow = True\n"
    "        obj.visible_glossy = True\n"
    "        obj.visible_diffuse = True\n"
    "if hasattr(scene, 'cycles'):\n"
    "    rank = int(os.environ.get('AIDAR_SAMPLE_FUSION_RANK', -1))\n"
    "    scene.cycles.seed = (1001 + rank * 997) if rank >= 0 else 0\n"
    "    scene.cycles.use_animated_seed = False\n"
    "    orig_samples = getattr(scene.cycles, 'samples', 64)\n"
    "    scene.cycles.samples = min(orig_samples, 64) if orig_samples > 0 else 64\n"
    "    if hasattr(scene.cycles, 'use_adaptive_sampling'):\n"
    "        scene.cycles.use_adaptive_sampling = True\n"
    "    if hasattr(scene.cycles, 'adaptive_threshold'):\n"
    "        scene.cycles.adaptive_threshold = 0.02\n"
    "if scene.camera is None:\n"
    "    found_cam = next((s.camera for s in bpy.data.scenes if s.camera), None)\n"
    "    if not found_cam:\n"
    "        found_cam = next((obj for obj in bpy.data.objects if obj.type == 'CAMERA'), None)\n"
    "    if found_cam:\n"
    "        scene.camera = found_cam\n"
    "    else:\n"
    "        cam_data = bpy.data.cameras.new('FallbackCamera')\n"
    "        cam_obj = bpy.data.objects.new('FallbackCamera', cam_data)\n"
    "        scene.collection.objects.link(cam_obj)\n"
    "        scene.camera = cam_obj\n"
)


def prepare_self_contained_blend(blend_path: str, load_user_addons: bool = False) -> str:
    """Pack all external textures/dependencies into the .blend file for multi-PC CAS staging."""
    if not blend_path or not os.path.exists(blend_path) or not os.path.isfile(blend_path):
        return blend_path
    if not blend_path.lower().endswith(".blend"):
        return blend_path

    try:
        import bpy
        bpy.ops.wm.open_mainfile(filepath=blend_path)
        bpy.ops.file.make_paths_absolute()
        bpy.ops.object.make_local(type="ALL")
        bpy.ops.file.pack_all()
        packed_path = f"{os.path.splitext(blend_path)[0]}_packed.blend"
        bpy.ops.wm.save_as_mainfile(filepath=packed_path)
        return packed_path
    except Exception:
        pass

    try:
        blender_bin = resolve_executable_path("blender")
        if blender_bin and os.path.exists(blender_bin):
            packed_path = f"{os.path.splitext(blend_path)[0]}_packed.blend"
            shutil.copy2(blend_path, packed_path)
            cmd = [blender_bin]
            if not load_user_addons:
                cmd.append("--factory-startup")
            cmd.extend([
                "-b", packed_path,
                "--python-expr",
                "import bpy; bpy.ops.file.make_paths_absolute(); bpy.ops.object.make_local(type='ALL'); bpy.ops.file.pack_all(); bpy.ops.wm.save_mainfile()",
            ])
            subprocess.run(cmd, capture_output=True, timeout=60.0)
            if os.path.exists(packed_path) and os.path.getsize(packed_path) > 0:
                return packed_path
    except Exception:
        pass

    return blend_path


def _allocate_proportional_frame_ranges(
    frame_start: int,
    frame_end: int,
    workers: Sequence[Any],
    requires_gpu: bool = False,
) -> List[tuple[str, int, int, float]]:
    """Partition [frame_start, frame_end] contiguously across N workers by throughput score."""
    total_frames = frame_end - frame_start + 1
    profiles = [_as_profile(w) for w in workers]
    scores = [compute_worker_throughput_score(p, requires_gpu=requires_gpu) for p in profiles]
    total_score = sum(scores) or float(len(profiles))

    # Assign contiguous ranges only while frames remain (capped at total_frames workers).
    n_active = min(len(profiles), total_frames)
    if n_active < len(profiles):
        paired = sorted(zip(profiles, scores), key=lambda item: (-item[1], item[0].worker_id))
        profiles = [p for p, _ in paired[:n_active]]
        scores = [s for _, s in paired[:n_active]]
        total_score = sum(scores) or float(n_active)

    counts = [1] * n_active
    remaining = total_frames - n_active
    if remaining > 0:
        exact_extras = [remaining * (s / total_score) for s in scores]
        floored = [int(x) for x in exact_extras]
        for i, add in enumerate(floored):
            counts[i] += add
        leftover = remaining - sum(floored)
        remainders = sorted(
            range(n_active),
            key=lambda i: (-(exact_extras[i] - floored[i]), -scores[i], profiles[i].worker_id),
        )
        for i in remainders[:leftover]:
            counts[i] += 1

    allocations: List[tuple[str, int, int, float]] = []
    curr = frame_start
    for prof, score, count in zip(profiles, scores, counts):
        s_f = curr
        e_f = curr + count - 1
        curr = e_f + 1
        allocations.append((prof.worker_id, s_f, e_f, score))
    return allocations


class BlenderAdapter(ApplicationAdapter):
    """Blender adapter implementing proportional cluster & heavy single-frame distribution."""

    def __init__(self, asset_manager: Optional[AssetManager] = None) -> None:
        self.asset_manager = asset_manager

    def validate(self, request: dict) -> bool:
        """Validate Blender specific request."""
        return bool(request.get("input_path"))

    def evaluate_request(
        self,
        request: dict,
        active_workers: Optional[Sequence[Any]] = None,
    ) -> List[WorkloadSpec]:
        """Parse Blender request, discover dependencies, select distribution plan, and emit WorkloadSpecs."""
        input_path = request.get("input_path")
        frame_start = int(request.get("frame_start", 1))
        frame_end = int(request.get("frame_end", 250))
        worker_count_param = request.get("worker_count")
        chunk_count_param = request.get("chunk_count")
        requires_gpu = bool(request.get("requires_gpu", False))
        min_cpu_cores = int(request.get("min_cpu_cores", 1))
        estimated_frame_duration = float(request.get("estimated_frame_duration_seconds", 2.0))
        enable_aov_passes = bool(request.get("enable_aov_passes", False))

        resolved_workers: List[Any] = list(
            active_workers
            if active_workers is not None
            else (request.get("active_workers") or request.get("workers") or [])
        )

        if worker_count_param is None:
            effective_workers = len(resolved_workers) if resolved_workers else 2
            adaptive = False
        elif worker_count_param == "auto":
            effective_workers = max(1, len(resolved_workers)) if resolved_workers else 1
            adaptive = True
        else:
            effective_workers = max(1, int(worker_count_param))
            adaptive = False

        chunk_count = int(chunk_count_param) if chunk_count_param is not None else None
        if chunk_count_param is not None:
            adaptive = False

        engine = SceneEngine()
        source = engine.load_source(input_path)
        snapshot = engine.analyze(source)
        graph = engine.build_dependency_graph(snapshot)

        asset_records = engine.resolve_required_assets(snapshot, graph, input_path)
        resolved_paths_by_hash = {
            record.sha256: record.source_path
            for record in asset_records
            if record.sha256 and record.source_path
        }

        input_file_hash: Optional[str] = None
        staged_blend_path = input_path
        if input_path and os.path.exists(input_path) and os.path.isfile(input_path):
            if self.asset_manager is not None or bool(request.get("pack_external_assets", False)):
                staged_blend_path = prepare_self_contained_blend(
                    input_path,
                    load_user_addons=bool(request.get("load_user_addons", False)),
                )
            hasher = hashlib.sha256()
            with open(staged_blend_path, "rb") as f:
                while chunk_data := f.read(65536):
                    hasher.update(chunk_data)
            input_file_hash = hasher.hexdigest()
            resolved_paths_by_hash[input_file_hash] = staged_blend_path

        input_asset_hashes = set(resolved_paths_by_hash.keys())
        if self.asset_manager is not None:
            for sha256, source_path in resolved_paths_by_hash.items():
                self.asset_manager.upload_asset_file(source_path, sha256)

        total_asset_bytes = sum(record.size_bytes or 0 for record in asset_records)
        base_runtime_ram = 256 * 1024 * 1024
        evidenced_ram = int(base_runtime_ram + total_asset_bytes * 1.5)
        min_ram_bytes = request.get(
            "min_ram_bytes",
            evidenced_ram if total_asset_bytes > 0 else 256 * 1024 * 1024,
        )
        min_vram_bytes = request.get(
            "min_vram_bytes",
            2 * 1024 * 1024 * 1024 if requires_gpu else 0,
        )

        job_id = f"job-{uuid.uuid4().hex[:16]}"
        remap_script_hash_param = request.get("remap_script_hash")
        if remap_script_hash_param:
            input_asset_hashes.add(str(remap_script_hash_param))

        total_frames = max(1, frame_end - frame_start + 1)

        def _base_params() -> Dict[str, Any]:
            p: Dict[str, Any] = {
                "input_path": input_path,
                "job_frame_start": frame_start,
                "job_frame_end": frame_end,
            }
            if remap_script_hash_param:
                p["remap_script_hash"] = str(remap_script_hash_param)
            if "engine" in request:
                p["engine"] = request["engine"]
            if "blender_executable" in request:
                p["blender_executable"] = request["blender_executable"]
            if "load_user_addons" in request:
                p["load_user_addons"] = bool(request["load_user_addons"])
            if enable_aov_passes:
                p["enable_aov_passes"] = True
            if input_file_hash:
                p["input_file_hash"] = input_file_hash
                p["scene_file_hash"] = input_file_hash
            return p

        def _finalize_spec(
            workload_id: str,
            params: Dict[str, Any],
            est_duration: float,
            *,
            spec_min_ram: Optional[int] = None,
        ) -> WorkloadSpec:
            spec = WorkloadSpec(
                workload_id=workload_id,
                job_id=job_id,
                task_type="blender_render",
                input_asset_hashes=set(input_asset_hashes),
                min_cpu_cores=min_cpu_cores,
                min_ram_bytes=spec_min_ram if spec_min_ram is not None else min_ram_bytes,
                requires_gpu=requires_gpu,
                min_vram_bytes=min_vram_bytes,
                estimated_duration_seconds=max(0.1, est_duration),
                parameters=params,
            )
            if input_file_hash:
                try:
                    spec.execution_spec = self.build_execution_spec(spec)
                except ValueError:
                    pass
            return spec

        render_specs: List[WorkloadSpec] = []

        # Hardware-adaptive multi-PC dispatch when active_workers telemetry is provided
        if resolved_workers and chunk_count is None:
            scene_meta = dict(request.get("scene_meta") or {})
            snapshot_meta = getattr(snapshot, "metadata", None)
            if snapshot_meta is not None:
                scene_meta.setdefault("width", getattr(snapshot_meta, "resolution_x", 0) or 0)
                scene_meta.setdefault("height", getattr(snapshot_meta, "resolution_y", 0) or 0)
                scene_meta.setdefault("samples", getattr(snapshot_meta, "samples", 0) or 0)
            if "width" in request:
                scene_meta["width"] = int(request["width"])
            if "height" in request:
                scene_meta["height"] = int(request["height"])
            if "samples" in request:
                scene_meta["samples"] = int(request["samples"])
            if "estimated_ram_bytes" in request:
                scene_meta["estimated_ram_bytes"] = int(request["estimated_ram_bytes"])
            elif "estimated_ram_bytes" not in scene_meta and evidenced_ram > 0:
                scene_meta.setdefault("estimated_ram_bytes", evidenced_ram)
            if "physics_modifiers" in request and "physics_modifiers" not in scene_meta:
                scene_meta["physics_modifiers"] = request["physics_modifiers"]

            explicit_sf_mode = request.get("single_frame_mode")
            if not explicit_sf_mode and (
                request.get("cooperative_sample_fusion") is True
                or request.get("sample_fusion") is True
            ):
                explicit_sf_mode = SingleFrameSplitMode.MONTE_CARLO_SAMPLES.value

            plan = choose_blender_distribution_plan(
                scene_meta=scene_meta,
                total_frames=total_frames,
                active_workers=resolved_workers,
                single_frame_mode=explicit_sf_mode,
                requires_gpu=requires_gpu,
            )

            # Inspect collections/physics lazily if RENDER_LAYER_COLLECTIONS requested without explicit metadata
            inspected_meta: Optional[Dict[str, Any]] = None
            if (
                plan.single_frame_mode == SingleFrameSplitMode.RENDER_LAYER_COLLECTIONS
                and not (request.get("collections") or scene_meta.get("collections"))
                and staged_blend_path
                and str(staged_blend_path).lower().endswith(".blend")
                and os.path.exists(staged_blend_path)
            ):
                try:
                    inspected_meta = inspect_blender_collections_and_physics(
                        staged_blend_path,
                        blender_executable=request.get("blender_executable"),
                    )
                except Exception:
                    inspected_meta = None

            if plan.single_frame_mode == SingleFrameSplitMode.SPATIAL_BORDER_TILES:
                width = max(1, int(scene_meta.get("width") or 1920))
                height = max(1, int(scene_meta.get("height") or 1080))
                feather_px = int(request.get("feather_px", 0))
                tiles = partition_spatial_border_tiles(
                    width=width,
                    height=height,
                    workers=resolved_workers,
                    requires_gpu=requires_gpu,
                    feather_px=feather_px,
                    min_tiles=request.get("min_tiles"),
                )
                for tile in tiles:
                    params = _base_params()
                    params.update({
                        "frame_start": frame_start,
                        "frame_end": frame_end,
                        "chunk_index": tile.tile_index,
                        "single_frame_mode": SingleFrameSplitMode.SPATIAL_BORDER_TILES.value,
                        "tile_index": tile.tile_index,
                        "border_min_x": tile.render_min_x,
                        "border_max_x": tile.render_max_x,
                        "border_min_y": tile.render_min_y,
                        "border_max_y": tile.render_max_y,
                        "core_min_x": tile.min_x,
                        "core_max_x": tile.max_x,
                        "core_min_y": tile.min_y,
                        "core_max_y": tile.max_y,
                        "feather_px": tile.feather_px,
                        "seed": tile.seed,
                        "expected_output_count": total_frames,
                    })
                    render_specs.append(
                        _finalize_spec(f"{job_id}-tile-{tile.tile_index}", params, float(total_frames) * estimated_frame_duration)
                    )

            elif plan.single_frame_mode == SingleFrameSplitMode.RENDER_LAYER_COLLECTIONS:
                col_items = (
                    request.get("collections")
                    or scene_meta.get("collections")
                    or (inspected_meta or {}).get("collections")
                    or []
                )
                shared_lights = list(
                    request.get("shared_light_collections")
                    or scene_meta.get("shared_light_collections")
                    or (inspected_meta or {}).get("shared_light_collections")
                    or []
                )
                groups = partition_collections_by_ram(
                    col_items,
                    resolved_workers,
                    ram_fraction=float(request.get("ram_fraction", 0.65)),
                    requires_gpu=requires_gpu,
                )
                if not groups:
                    params = _base_params()
                    params.update({
                        "frame_start": frame_start,
                        "frame_end": frame_end,
                        "chunk_index": 0,
                        "single_frame_mode": SingleFrameSplitMode.RENDER_LAYER_COLLECTIONS.value,
                        "collection_names": [],
                        "shared_light_collections": shared_lights,
                        "expected_output_count": total_frames,
                    })
                    render_specs.append(_finalize_spec(f"{job_id}-layer-0", params, float(total_frames) * estimated_frame_duration))
                else:
                    for grp in groups:
                        params = _base_params()
                        params.update({
                            "frame_start": frame_start,
                            "frame_end": frame_end,
                            "chunk_index": grp.group_index,
                            "layer_index": grp.group_index,
                            "single_frame_mode": SingleFrameSplitMode.RENDER_LAYER_COLLECTIONS.value,
                            "collection_names": list(grp.collection_names),
                            "shared_light_collections": shared_lights,
                            "depth_order": grp.depth_order,
                            "expected_output_count": total_frames,
                        })
                        render_specs.append(
                            _finalize_spec(
                                f"{job_id}-layer-{grp.group_index}",
                                params,
                                float(total_frames) * estimated_frame_duration,
                                spec_min_ram=max(min_ram_bytes, grp.estimated_ram_bytes),
                            )
                        )

            elif plan.single_frame_mode == SingleFrameSplitMode.MONTE_CARLO_SAMPLES:
                total_samples = max(8, int(scene_meta.get("samples") or request.get("samples") or 64))
                allocs = partition_monte_carlo_samples(
                    total_samples=total_samples,
                    workers=resolved_workers,
                    requires_gpu=requires_gpu,
                )
                for alloc in allocs:
                    params = _base_params()
                    params.update({
                        "frame_start": frame_start,
                        "frame_end": frame_end,
                        "chunk_index": alloc.rank,
                        "single_frame_mode": SingleFrameSplitMode.MONTE_CARLO_SAMPLES.value,
                        "sample_fusion_rank": alloc.rank,
                        "sample_fusion_worker_count": len(allocs),
                        "samples": alloc.samples,
                        "seed": alloc.seed,
                        "sample_weight": alloc.weight,
                        "expected_output_count": total_frames,
                    })
                    render_specs.append(
                        _finalize_spec(f"{job_id}-chunk-{alloc.rank}", params, float(total_frames) * estimated_frame_duration)
                    )

            else:
                # Proportional multi-frame allocation across active workers
                allocs = _allocate_proportional_frame_ranges(
                    frame_start, frame_end, resolved_workers, requires_gpu=requires_gpu
                )
                for idx, (_, c_start, c_end, _) in enumerate(allocs):
                    c_frames = c_end - c_start + 1
                    params = _base_params()
                    params.update({
                        "frame_start": c_start,
                        "frame_end": c_end,
                        "chunk_index": idx,
                        "expected_output_count": c_frames,
                    })
                    render_specs.append(
                        _finalize_spec(f"{job_id}-chunk-{idx}", params, float(c_frames) * estimated_frame_duration)
                    )

            # Fix #23: Prepend Phase 1 Fluid Bake when unbaked fluid/physics domains exist
            if plan.requires_fluid_bake and input_file_hash:
                phys_src = inspected_meta or scene_meta
                phys_det = detect_physics_domains(phys_src)
                if phys_det.has_unbaked_physics or phys_det.has_unbaked_fluid_domain or plan.requires_fluid_bake:
                    bake_spec = build_phase1_bake_workload_spec(
                        job_id=job_id,
                        scene_hash=input_file_hash,
                        detection=phys_det,
                        workers=resolved_workers,
                        extra_input_hashes=input_asset_hashes - {input_file_hash},
                        frame_start=frame_start,
                        frame_end=frame_end,
                        requires_gpu=requires_gpu,
                    )
                    if request.get("blender_executable") and bake_spec.execution_spec is not None:
                        bake_spec.execution_spec.executable = str(request["blender_executable"])
                    updated_renders = [
                        attach_fluid_cache_to_render_spec(
                            rs,
                            bake_spec.workload_id,
                            fluid_cache_hash=request.get("fluid_cache_hash"),
                        )
                        for rs in render_specs
                    ]
                    return [bake_spec, *updated_renders]

            return render_specs

        # Legacy path when active_workers is omitted (preserves historical M8/M14/M20 behavior)
        scheduling_plan = engine.build_scheduling_plan(
            source,
            snapshot,
            graph,
            frame_start,
            frame_end,
            effective_workers,
            chunk_count=chunk_count,
            adaptive=adaptive,
            estimated_frame_duration_seconds=estimated_frame_duration,
        )
        cooperative_fusion = (
            request.get("cooperative_sample_fusion") is True
            or (request.get("sample_fusion") is True and effective_workers > 1)
            or (
                total_frames < effective_workers
                and effective_workers > 1
                and request.get("worker_count") is not None
                and not adaptive
            )
        )

        if cooperative_fusion:
            for rank in range(effective_workers):
                params = _base_params()
                params.update({
                    "frame_start": frame_start,
                    "frame_end": frame_end,
                    "chunk_index": rank,
                    "sample_fusion_rank": rank,
                    "sample_fusion_worker_count": effective_workers,
                    "expected_output_count": total_frames,
                })
                if input_file_hash:
                    params["command"] = (
                        f"blender -b inputs/{input_file_hash} "
                        f"-o //../outputs/frame_#### -s {frame_start} -e {frame_end} -a"
                    )
                render_specs.append(
                    _finalize_spec(f"{job_id}-chunk-{rank}", params, float(total_frames) * estimated_frame_duration)
                )
        else:
            for idx, chunk in enumerate(scheduling_plan.chunks):
                params = _base_params()
                params.update({
                    "frame_start": chunk.frame_start,
                    "frame_end": chunk.frame_end,
                    "chunk_index": idx,
                    "expected_output_count": chunk.frame_count,
                })
                if "min_ram_bytes" not in request and total_asset_bytes == 0:
                    params["resource_requirement_confidence"] = "unverified"
                    params["ram_requirement_state"] = "undeclared_unconstrained"
                if input_file_hash:
                    params["command"] = (
                        f"blender -b inputs/{input_file_hash} "
                        f"-o //../outputs/frame_#### -s {chunk.frame_start} -e {chunk.frame_end} -a"
                    )
                render_specs.append(
                    _finalize_spec(f"{job_id}-chunk-{idx}", params, float(chunk.frame_count) * estimated_frame_duration)
                )

        return render_specs

    def build_execution_spec(self, spec: WorkloadSpec) -> ExecutionSpec:
        params = spec.parameters or {}
        scene_hash = params.get("input_file_hash") or params.get("scene_hash")
        if not scene_hash:
            raise ValueError("Blender workload missing input_file_hash")

        start_frame = params.get("frame_start", 1)
        end_frame = params.get("frame_end", 1)
        blender_exec = (
            params.get("blender_executable")
            or os.environ.get("AIDAR_BLENDER_EXECUTABLE")
            or "blender"
        )
        remap_script_hash = params.get("remap_script_hash")
        engine = params.get("engine")

        args: List[str] = []
        if not bool(params.get("load_user_addons", False)):
            args.append("--factory-startup")
        args.extend(["-b", f"inputs/{scene_hash}"])
        if engine:
            args.extend(["-E", str(engine)])
        if remap_script_hash:
            args.extend(["--python", f"inputs/{remap_script_hash}"])
        args.extend(["--python-expr", BLENDER_UNIVERSAL_PREPASS_CODE])

        sf_mode = params.get("single_frame_mode")
        if sf_mode == SingleFrameSplitMode.SPATIAL_BORDER_TILES.value:
            border_expr = build_border_tile_script(
                border_min_x=float(params["border_min_x"]),
                border_max_x=float(params["border_max_x"]),
                border_min_y=float(params["border_min_y"]),
                border_max_y=float(params["border_max_y"]),
                seed=int(params.get("seed", 0)),
            )
            args.extend(["--python-expr", border_expr])
        elif sf_mode == SingleFrameSplitMode.RENDER_LAYER_COLLECTIONS.value:
            coll_expr = build_collection_isolation_script(
                assigned_collections=params.get("collection_names") or [],
                shared_light_collections=params.get("shared_light_collections") or [],
                enable_aov_passes=bool(params.get("enable_aov_passes", False)),
                layer_index=int(params.get("layer_index", params.get("chunk_index", 0))),
            )
            args.extend(["--python-expr", coll_expr])
        elif sf_mode == SingleFrameSplitMode.MONTE_CARLO_SAMPLES.value and "samples" in params:
            mc_expr = build_monte_carlo_sample_script(
                samples=int(params["samples"]),
                seed=int(params.get("seed", 1001)),
                disable_worker_denoising=True,
            )
            args.extend(["--python-expr", mc_expr])

        if params.get("enable_aov_passes") and sf_mode != SingleFrameSplitMode.RENDER_LAYER_COLLECTIONS.value:
            args.extend(["--python-expr", build_aov_multilayer_script()])

        args.extend([
            "-o", "//../outputs/frame_######",
            "-s", str(start_frame),
            "-e", str(end_frame),
            "-a",
            "--python-expr", BLENDER_FRAME_MANIFEST_POSTPASS_CODE,
        ])

        env: Dict[str, str] = {}
        if "sample_fusion_rank" in params:
            env["AIDAR_SAMPLE_FUSION_RANK"] = str(params["sample_fusion_rank"])

        timeout_seconds = float(params.get("timeout_seconds", 14400.0)) if "timeout_seconds" in params else 14400.0
        return ExecutionSpec(
            command=str(blender_exec),
            executable=str(blender_exec),
            args=args,
            env=env,
            cwd=None,
            timeout_seconds=timeout_seconds,
        )

    def describe_expected_outputs(self, workload: WorkloadSpec) -> OutputVerificationPolicy:
        return OutputVerificationPolicy(
            expected_output_count=workload.parameters.get("expected_output_count")
        )
