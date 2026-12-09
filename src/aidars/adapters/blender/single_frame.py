from __future__ import annotations

import json
import logging
import math
import os
import shutil
import subprocess
import tempfile
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union

import numpy as np

from aidars.distributed.models import WorkerResourceProfile
from aidars.distributed.placement import compute_worker_throughput_score
from aidars.distributed.runtime import resolve_executable_path as _runtime_resolve_executable

logger = logging.getLogger(__name__)


class SingleFrameSplitMode(str, Enum):
    """Execution decomposition strategies for single-frame or sub-cluster Blender jobs."""

    MONTE_CARLO_SAMPLES = "monte_carlo_samples"
    SPATIAL_BORDER_TILES = "spatial_border_tiles"
    RENDER_LAYER_COLLECTIONS = "render_layer_collections"


@dataclass(slots=True)
class SampleChunkAllocation:
    """Per-worker Monte Carlo sample allocation and deterministic seed metadata."""

    worker_id: str
    rank: int
    samples: int
    seed: int
    weight: float
    throughput_score: float


@dataclass(slots=True)
class BorderTileAllocation:
    """Per-tile normalized Blender border coordinates ([0.0, 1.0]^2, Y=0 bottom)."""

    worker_id: str
    tile_index: int
    min_x: float
    max_x: float
    min_y: float
    max_y: float
    render_min_x: float
    render_max_x: float
    render_min_y: float
    render_max_y: float
    feather_px: int = 0
    seed: int = 0
    throughput_score: float = 1.0

    @property
    def area_fraction(self) -> float:
        return max(0.0, self.max_x - self.min_x) * max(0.0, self.max_y - self.min_y)


@dataclass(slots=True)
class CollectionInfo:
    """Inspected Blender scene collection geometry, depth, and BVH RAM metadata."""

    name: str
    poly_count: int
    depth_order: float
    estimated_bvh_ram_bytes: int
    object_count: int = 0
    light_count: int = 0
    has_physics: bool = False
    is_light_only: bool = False


@dataclass(slots=True)
class CollectionGroupAllocation:
    """RAM-bounded collection group assigned to a single render worker."""

    worker_id: str
    group_index: int
    collection_names: List[str] = field(default_factory=list)
    total_poly_count: int = 0
    estimated_ram_bytes: int = 0
    depth_order: float = 0.0
    worker_ram_budget_bytes: int = 0


def _as_profile(worker: Any) -> WorkerResourceProfile:
    """Normalize WorkerResourceProfile, WorkerInfo, wrapper, or Mapping to WorkerResourceProfile."""
    if isinstance(worker, WorkerResourceProfile):
        return worker
    if isinstance(worker, Mapping):
        return WorkerResourceProfile.model_validate(dict(worker))
    resource_profile = getattr(worker, "resource_profile", None)
    if isinstance(resource_profile, WorkerResourceProfile):
        return resource_profile
    nested_profile = getattr(worker, "profile", None)
    if isinstance(nested_profile, WorkerResourceProfile):
        return nested_profile
    if hasattr(worker, "worker_id") and hasattr(worker, "ram_available_bytes"):
        return WorkerResourceProfile(
            worker_id=str(getattr(worker, "worker_id")),
            endpoint_url=str(getattr(worker, "endpoint_url", "http://127.0.0.1:8000")),
            ip_address=str(getattr(worker, "ip_address", "127.0.0.1")),
            cpu_cores_total=int(getattr(worker, "cpu_cores_total", 4) or 4),
            cpu_cores_logical=int(getattr(worker, "cpu_cores_logical", getattr(worker, "cpu_cores_total", 4)) or 4),
            cpu_cores_physical=int(getattr(worker, "cpu_cores_physical", 2) or 2),
            cpu_freq_mhz=float(getattr(worker, "cpu_freq_mhz", 3000.0) or 3000.0),
            cpu_utilization_percent=float(getattr(worker, "cpu_utilization_percent", 0.0) or 0.0),
            ram_total_bytes=int(getattr(worker, "ram_total_bytes", getattr(worker, "ram_available_bytes", 1)) or 1),
            ram_available_bytes=int(getattr(worker, "ram_available_bytes", 0) or 0),
            gpu_available=bool(getattr(worker, "gpu_available", getattr(worker, "has_gpu", False))),
            vram_total_bytes=int(getattr(worker, "vram_total_bytes", 0) or 0),
            vram_available_bytes=int(getattr(worker, "vram_available_bytes", 0) or 0),
            can_execute_workloads=bool(getattr(worker, "can_execute_workloads", True)),
        )
    caps = getattr(worker, "capabilities", None)
    if caps is not None and hasattr(worker, "worker_id"):
        ram_bytes = int(getattr(caps, "ram_bytes", 4 * 1024**3) or 4 * 1024**3)
        cpu_cores = int(getattr(caps, "cpu_cores", 4) or 4)
        vram_bytes = int(getattr(caps, "vram_bytes", 0) or 0)
        return WorkerResourceProfile(
            worker_id=str(getattr(worker, "worker_id")),
            endpoint_url=str(getattr(worker, "endpoint_url", "http://127.0.0.1:8000")),
            ip_address=str(getattr(worker, "ip_address", "127.0.0.1")),
            cpu_cores_total=cpu_cores,
            cpu_cores_logical=cpu_cores,
            cpu_cores_physical=max(1, cpu_cores // 2),
            cpu_freq_mhz=3000.0,
            cpu_utilization_percent=0.0,
            ram_total_bytes=max(1, ram_bytes),
            ram_available_bytes=max(0, ram_bytes),
            gpu_available=bool(getattr(caps, "gpu_available", False)),
            vram_total_bytes=vram_bytes,
            vram_available_bytes=vram_bytes,
            can_execute_workloads=bool(getattr(worker, "can_execute_workloads", True)),
        )
    raise TypeError(f"Unsupported worker profile type: {type(worker)!r}")


coerce_worker_profile = _as_profile


def _compute_score(profile: WorkerResourceProfile, requires_gpu: bool = False) -> float:
    return float(compute_worker_throughput_score(profile, requires_gpu=requires_gpu))


def _resolve_blender_bin(blender_executable: Optional[str] = None) -> Optional[str]:
    if blender_executable:
        if os.path.exists(blender_executable):
            return blender_executable
        found = shutil.which(blender_executable)
        if found:
            return found
        if not os.path.dirname(blender_executable) and _runtime_resolve_executable is not None:
            resolved = _runtime_resolve_executable(blender_executable)
            if resolved and (os.path.exists(resolved) or shutil.which(resolved)):
                return resolved
        return None
    if _runtime_resolve_executable is not None:
        resolved = _runtime_resolve_executable("blender")
        if resolved and (os.path.exists(resolved) or shutil.which(resolved)):
            return resolved
    env_bin = os.environ.get("AIDAR_BLENDER_EXECUTABLE", "").strip()
    if env_bin and os.path.exists(env_bin):
        return env_bin
    return shutil.which("blender")


def _import_pil_image() -> Any:
    try:
        from PIL import Image  # type: ignore

        return Image
    except ImportError as exc:  # pragma: no cover
        raise ImportError(
            "Pillow (PIL) is required for PNG/image buffer loading and saving in aidars.adapters.blender.single_frame"
        ) from exc


def _to_rgba_float32(arr: np.ndarray) -> np.ndarray:
    arr = np.asarray(arr, dtype=np.float32)
    if arr.ndim == 2:
        rgba = np.ones((arr.shape[0], arr.shape[1], 4), dtype=np.float32)
        rgba[..., 0] = arr
        rgba[..., 1] = arr
        rgba[..., 2] = arr
        return rgba
    if arr.ndim != 3:
        raise ValueError(f"Expected 2D or 3D image array, got shape {arr.shape}")
    channels = arr.shape[2]
    if channels == 4:
        return arr
    if channels == 3:
        alpha = np.ones((arr.shape[0], arr.shape[1], 1), dtype=np.float32)
        return np.concatenate([arr, alpha], axis=2)
    if channels == 1:
        rgb = np.repeat(arr, 3, axis=2)
        alpha = np.ones((arr.shape[0], arr.shape[1], 1), dtype=np.float32)
        return np.concatenate([rgb, alpha], axis=2)
    raise ValueError(f"Unsupported channel count {channels}; expected 1, 3, or 4")


def _load_exr_via_blender(exr_paths: Sequence[Path], blender_executable: Optional[str] = None) -> List[np.ndarray]:
    exe = _resolve_blender_bin(blender_executable)
    if not exe:
        raise RuntimeError("Blender executable is required to read OpenEXR (.exr) files but was not found")

    with tempfile.TemporaryDirectory(prefix="aidar_exr_read_") as tmp_dir:
        tmp = Path(tmp_dir)
        out_files = [tmp / f"buf_{idx}.npy" for idx in range(len(exr_paths))]
        cfg_path = tmp / "cfg.json"
        cfg_path.write_text(
            json.dumps({"inputs": [str(p) for p in exr_paths], "outputs": [str(o) for o in out_files]}),
            encoding="utf-8",
        )
        script = (
            "import json, os, bpy, numpy as np\n"
            "cfg = json.load(open(os.environ['AIDAR_EXR_CFG'], 'r', encoding='utf-8'))\n"
            "for src, dst in zip(cfg['inputs'], cfg['outputs']):\n"
            "    img = bpy.data.images.load(src, check_existing=False)\n"
            "    w, h = img.size[0], img.size[1]\n"
            "    buf = np.empty((h * w * 4,), dtype=np.float32)\n"
            "    img.pixels.foreach_get(buf)\n"
            "    arr = np.flipud(buf.reshape((h, w, 4))).astype(np.float32)\n"
            "    np.save(dst, arr)\n"
        )
        env = os.environ.copy()
        env["AIDAR_EXR_CFG"] = str(cfg_path)
        proc = subprocess.run(
            [exe, "--factory-startup", "-b", "--python-expr", script],
            env=env,
            capture_output=True,
            text=True,
            timeout=120.0,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"Blender failed reading EXR ({proc.returncode}): {proc.stderr[-1000:]}")
        return [np.load(o).astype(np.float32) for o in out_files]


def _save_exr_via_blender(arr: np.ndarray, output_path: Path, blender_executable: Optional[str] = None) -> None:
    exe = _resolve_blender_bin(blender_executable)
    if not exe:
        raise RuntimeError("Blender executable is required to write OpenEXR (.exr) files but was not found")

    rgba = _to_rgba_float32(arr)
    bottom_up = np.flipud(rgba).astype(np.float32)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="aidar_exr_write_") as tmp_dir:
        tmp = Path(tmp_dir)
        npy_path = tmp / "in.npy"
        np.save(npy_path, bottom_up)
        cfg_path = tmp / "cfg.json"
        cfg_path.write_text(
            json.dumps({"npy": str(npy_path), "out": str(output_path)}),
            encoding="utf-8",
        )
        script = (
            "import json, os, bpy, numpy as np\n"
            "cfg = json.load(open(os.environ['AIDAR_EXR_CFG'], 'r', encoding='utf-8'))\n"
            "arr = np.load(cfg['npy']).astype(np.float32)\n"
            "h, w, _ = arr.shape\n"
            "img = bpy.data.images.new('AidarExrOut', width=w, height=h, alpha=True, float_buffer=True)\n"
            "img.pixels.foreach_set(arr.ravel())\n"
            "scene = bpy.context.scene\n"
            "scene.render.image_settings.file_format = 'OPEN_EXR'\n"
            "scene.render.image_settings.color_mode = 'RGBA'\n"
            "scene.render.image_settings.color_depth = '32'\n"
            "img.save_render(cfg['out'], scene=scene)\n"
        )
        env = os.environ.copy()
        env["AIDAR_EXR_CFG"] = str(cfg_path)
        proc = subprocess.run(
            [exe, "--factory-startup", "-b", "--python-expr", script],
            env=env,
            capture_output=True,
            text=True,
            timeout=120.0,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"Blender failed writing EXR ({proc.returncode}): {proc.stderr[-1000:]}")


def _save_png_array(arr: np.ndarray, output_path: Path) -> None:
    Image = _import_pil_image()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if arr.dtype == np.uint8:
        uint8_arr = arr
    else:
        f_arr = np.asarray(arr, dtype=np.float32)
        uint8_arr = (np.clip(f_arr, 0.0, 1.0) * 255.0).round().astype(np.uint8)
    if uint8_arr.ndim == 2:
        Image.fromarray(uint8_arr, mode="L").save(output_path)
    elif uint8_arr.shape[2] == 3:
        Image.fromarray(uint8_arr, mode="RGB").save(output_path)
    elif uint8_arr.shape[2] == 4:
        Image.fromarray(uint8_arr, mode="RGBA").save(output_path)
    else:
        raise ValueError(f"Cannot save image with shape {uint8_arr.shape} to PNG")


# =============================================================================
# Fix #20: Cooperative Monte Carlo Sample Partition & Buffer Fusion
# =============================================================================


def partition_monte_carlo_samples(
    total_samples: int,
    workers: Sequence[Any],
    requires_gpu: bool = False,
) -> List[SampleChunkAllocation]:
    """Allocate Cycles samples proportionally across N workers with distinct seeds."""
    if not workers:
        raise ValueError("workers must not be empty")
    if int(total_samples) < 1:
        raise ValueError(f"total_samples must be >= 1, got {total_samples}")

    profiles = [_as_profile(w) for w in workers]
    scores = [_compute_score(p, requires_gpu=requires_gpu) for p in profiles]
    total_score = sum(scores)
    if total_score <= 0.0:
        raise ValueError("Total worker throughput score must be positive")

    raw_allocs: List[Tuple[WorkerResourceProfile, int, int, int, float]] = []
    for rank, (profile, score) in enumerate(zip(profiles, scores)):
        samples_i = max(8, int(round(int(total_samples) * (score / total_score))))
        seed_i = 1001 + rank * 997
        raw_allocs.append((profile, rank, samples_i, seed_i, score))

    effective_total = sum(item[2] for item in raw_allocs)
    return [
        SampleChunkAllocation(
            worker_id=profile.worker_id,
            rank=rank,
            samples=samples_i,
            seed=seed_i,
            weight=samples_i / effective_total,
            throughput_score=score,
        )
        for profile, rank, samples_i, seed_i, score in raw_allocs
    ]


def _fuse_via_blender(
    buffers_and_weights: Sequence[Tuple[Union[np.ndarray, str, Path], float]],
    normalized_weights: Sequence[float],
    *,
    output_path: Optional[Path],
    apply_oidn: bool,
    blender_executable: str,
) -> np.ndarray:
    Image = None
    with tempfile.TemporaryDirectory(prefix="aidar_mc_fuse_") as tmp_dir:
        tmp = Path(tmp_dir)
        input_entries: List[Dict[str, Any]] = []
        expected_shape: Optional[Tuple[int, int]] = None

        for idx, ((buf, _), weight) in enumerate(zip(buffers_and_weights, normalized_weights)):
            if isinstance(buf, (str, Path)):
                p = Path(buf)
                if not p.exists():
                    raise FileNotFoundError(f"Buffer file not found: {p}")
                if p.suffix.lower() == ".exr":
                    input_entries.append({"kind": "exr", "path": str(p), "weight": float(weight)})
                else:
                    if Image is None:
                        Image = _import_pil_image()
                    with Image.open(p) as im:
                        rgba = np.asarray(im.convert("RGBA"), dtype=np.float32) / 255.0
                    if expected_shape is None:
                        expected_shape = (rgba.shape[0], rgba.shape[1])
                    elif (rgba.shape[0], rgba.shape[1]) != expected_shape:
                        raise ValueError("All sample buffers must have identical spatial dimensions")
                    npy_path = tmp / f"in_{idx}.npy"
                    np.save(npy_path, np.flipud(rgba).astype(np.float32))
                    input_entries.append({"kind": "npy", "path": str(npy_path), "weight": float(weight)})
            else:
                rgba = _to_rgba_float32(np.asarray(buf))
                if expected_shape is None:
                    expected_shape = (rgba.shape[0], rgba.shape[1])
                elif (rgba.shape[0], rgba.shape[1]) != expected_shape:
                    raise ValueError("All sample buffers must have identical spatial dimensions")
                npy_path = tmp / f"in_{idx}.npy"
                np.save(npy_path, np.flipud(rgba).astype(np.float32))
                input_entries.append({"kind": "npy", "path": str(npy_path), "weight": float(weight)})

        out_npy = tmp / "fused_out.npy"
        out_exr = str(output_path) if (output_path is not None and output_path.suffix.lower() == ".exr") else None
        if out_exr is not None:
            Path(out_exr).parent.mkdir(parents=True, exist_ok=True)
        tmp_oidn_exr = str(tmp / "oidn_pass.exr")
        cfg_path = tmp / "fuse_cfg.json"
        cfg_path.write_text(
            json.dumps(
                {
                    "inputs": input_entries,
                    "apply_oidn": bool(apply_oidn),
                    "out_npy": str(out_npy),
                    "out_exr": out_exr,
                    "tmp_oidn_exr": tmp_oidn_exr,
                }
            ),
            encoding="utf-8",
        )
        script = (
            "import json, os, bpy, numpy as np\n"
            "cfg = json.load(open(os.environ['AIDAR_FUSE_CFG'], 'r', encoding='utf-8'))\n"
            "fused = None\n"
            "base_shape = None\n"
            "for entry in cfg['inputs']:\n"
            "    if entry['kind'] == 'exr':\n"
            "        img = bpy.data.images.load(entry['path'], check_existing=False)\n"
            "        w, h = img.size[0], img.size[1]\n"
            "        buf = np.empty((h * w * 4,), dtype=np.float32)\n"
            "        img.pixels.foreach_get(buf)\n"
            "        arr = buf.reshape((h, w, 4)).astype(np.float32)\n"
            "    else:\n"
            "        arr = np.load(entry['path']).astype(np.float32)\n"
            "    if base_shape is None:\n"
            "        base_shape = arr.shape\n"
            "        fused = np.zeros(base_shape, dtype=np.float32)\n"
            "    elif arr.shape != base_shape:\n"
            "        raise ValueError(f'Shape mismatch: {arr.shape} vs {base_shape}')\n"
            "    fused += arr * float(entry['weight'])\n"
            "h, w, _ = base_shape\n"
            "scene = bpy.context.scene\n"
            "if cfg['apply_oidn']:\n"
            "    in_img = bpy.data.images.new('AidarFuseIn', width=w, height=h, alpha=True, float_buffer=True)\n"
            "    in_img.pixels.foreach_set(fused.ravel())\n"
            "    scene.use_nodes = True\n"
            "    tree = scene.node_tree\n"
            "    tree.nodes.clear()\n"
            "    n_img = tree.nodes.new('CompositorNodeImage')\n"
            "    n_img.image = in_img\n"
            "    n_denoise = tree.nodes.new('CompositorNodeDenoise')\n"
            "    n_denoise.prefilter = 'ACCURATE'\n"
            "    n_denoise.use_hdr = True\n"
            "    n_comp = tree.nodes.new('CompositorNodeComposite')\n"
            "    tree.links.new(n_img.outputs['Image'], n_denoise.inputs['Image'])\n"
            "    tree.links.new(n_denoise.outputs['Image'], n_comp.inputs['Image'])\n"
            "    scene.render.resolution_x = w\n"
            "    scene.render.resolution_y = h\n"
            "    scene.render.resolution_percentage = 100\n"
            "    scene.render.use_sequencer = False\n"
            "    scene.render.image_settings.file_format = 'OPEN_EXR'\n"
            "    scene.render.image_settings.color_mode = 'RGBA'\n"
            "    scene.render.image_settings.color_depth = '32'\n"
            "    scene.render.filepath = cfg['tmp_oidn_exr']\n"
            "    bpy.ops.render.render(write_still=True)\n"
            "    den_img = bpy.data.images.load(cfg['tmp_oidn_exr'], check_existing=False)\n"
            "    den_buf = np.empty((h * w * 4,), dtype=np.float32)\n"
            "    den_img.pixels.foreach_get(den_buf)\n"
            "    fused = den_buf.reshape((h, w, 4)).astype(np.float32)\n"
            "if cfg['out_exr']:\n"
            "    out_img = bpy.data.images.new('AidarFuseOut', width=w, height=h, alpha=True, float_buffer=True)\n"
            "    out_img.pixels.foreach_set(fused.ravel())\n"
            "    scene.render.image_settings.file_format = 'OPEN_EXR'\n"
            "    scene.render.image_settings.color_mode = 'RGBA'\n"
            "    scene.render.image_settings.color_depth = '32'\n"
            "    out_img.save_render(cfg['out_exr'], scene=scene)\n"
            "np.save(cfg['out_npy'], np.flipud(fused).astype(np.float32))\n"
        )
        env = os.environ.copy()
        env["AIDAR_FUSE_CFG"] = str(cfg_path)
        proc = subprocess.run(
            [blender_executable, "--factory-startup", "-b", "--python-expr", script],
            env=env,
            capture_output=True,
            text=True,
            timeout=180.0,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"Blender sample fusion failed ({proc.returncode}): {proc.stderr[-1000:]}")
        fused_top_down = np.load(out_npy).astype(np.float32)

    if output_path is not None and output_path.suffix.lower() != ".exr":
        _save_png_array(fused_top_down, output_path)
    return fused_top_down


def fuse_sample_buffers(
    buffers_and_weights: Sequence[Tuple[Union[np.ndarray, str, Path], float]],
    output_path: Optional[Union[str, Path]] = None,
    apply_oidn: bool = True,
    blender_executable: Optional[str] = None,
    use_blender_oidn: Optional[bool] = None,
) -> np.ndarray:
    """Fuse weighted Monte Carlo render buffers and optionally apply a single final OIDN pass."""
    if not buffers_and_weights:
        raise ValueError("buffers_and_weights must not be empty")

    weights = [float(w) for _, w in buffers_and_weights]
    if any(w < 0.0 for w in weights):
        raise ValueError("Sample buffer weights must be non-negative")
    total_weight = sum(weights)
    if total_weight <= 0.0:
        raise ValueError("Sum of sample buffer weights must be positive")
    normalized_weights = [w / total_weight for w in weights]

    out_path = Path(output_path) if output_path is not None else None
    has_exr_input = any(
        isinstance(buf, (str, Path)) and Path(buf).suffix.lower() == ".exr"
        for buf, _ in buffers_and_weights
    )
    has_exr_output = out_path is not None and out_path.suffix.lower() == ".exr"
    invoke_blender = has_exr_input or has_exr_output or (
        apply_oidn and (use_blender_oidn is True or blender_executable is not None)
    )

    if invoke_blender:
        exe = _resolve_blender_bin(blender_executable)
        if exe:
            try:
                return _fuse_via_blender(
                    buffers_and_weights,
                    normalized_weights,
                    output_path=out_path,
                    apply_oidn=apply_oidn,
                    blender_executable=exe,
                )
            except Exception as exc:
                if has_exr_input or has_exr_output or use_blender_oidn is True:
                    raise
                logger.warning("Blender OIDN fusion failed (%s); falling back to numpy linear fusion", exc)
        elif has_exr_input or has_exr_output:
            raise RuntimeError("Blender executable is required for OpenEXR sample fusion but was not found")

    Image = None
    loaded_arrays: List[np.ndarray] = []
    for buf, _ in buffers_and_weights:
        if isinstance(buf, (str, Path)):
            p = Path(buf)
            if not p.exists():
                raise FileNotFoundError(f"Buffer file not found: {p}")
            if Image is None:
                Image = _import_pil_image()
            with Image.open(p) as im:
                arr = np.asarray(im.convert("RGBA"), dtype=np.float32) / 255.0
            loaded_arrays.append(arr)
        else:
            loaded_arrays.append(np.asarray(buf, dtype=np.float32))

    # Align channels if mixing 3-channel and 4-channel numpy arrays
    ndims = {a.ndim for a in loaded_arrays}
    if len(ndims) > 1 or (3 in ndims and len({a.shape[2] for a in loaded_arrays if a.ndim == 3}) > 1):
        loaded_arrays = [_to_rgba_float32(a) for a in loaded_arrays]

    base_shape = loaded_arrays[0].shape
    for arr in loaded_arrays[1:]:
        if arr.shape != base_shape:
            raise ValueError(f"All sample buffers must share the same shape; got {arr.shape} vs {base_shape}")

    fused = np.zeros(base_shape, dtype=np.float32)
    for arr, w in zip(loaded_arrays, normalized_weights):
        fused += arr * float(w)

    if out_path is not None:
        _save_png_array(fused, out_path)

    return fused


# =============================================================================
# Fix #21: Spatial Border Tiles & Stitching
# =============================================================================


def _split_bsp_group(
    x0: int,
    x1: int,
    y0: int,
    y1: int,
    group: Sequence[Tuple[WorkerResourceProfile, float]],
    out: List[Tuple[WorkerResourceProfile, float, int, int, int, int]],
) -> None:
    k = len(group)
    if k == 1:
        profile, score = group[0]
        out.append((profile, score, x0, x1, y0, y1))
        return

    mid = k // 2
    g_a = group[:mid]
    g_b = group[mid:]
    score_a = sum(s for _, s in g_a)
    score_b = sum(s for _, s in g_b)
    ratio = score_a / (score_a + score_b)

    span_x = x1 - x0
    span_y = y1 - y0
    k_a = len(g_a)
    k_b = len(g_b)

    def _can_split_x() -> Optional[int]:
        if span_x < 2:
            return None
        min_left = max(1, math.ceil(k_a / span_y))
        max_left = min(span_x - 1, span_x - math.ceil(k_b / span_y))
        if min_left > max_left:
            return None
        left_w = max(min_left, min(max_left, int(round(span_x * ratio))))
        return x0 + left_w

    def _can_split_y() -> Optional[int]:
        if span_y < 2:
            return None
        min_bot = max(1, math.ceil(k_a / span_x))
        max_bot = min(span_y - 1, span_y - math.ceil(k_b / span_x))
        if min_bot > max_bot:
            return None
        bot_h = max(min_bot, min(max_bot, int(round(span_y * ratio))))
        return y0 + bot_h

    if span_x >= span_y:
        sx = _can_split_x()
        if sx is not None:
            _split_bsp_group(x0, sx, y0, y1, g_a, out)
            _split_bsp_group(sx, x1, y0, y1, g_b, out)
            return
        sy = _can_split_y()
        if sy is not None:
            _split_bsp_group(x0, x1, y0, sy, g_a, out)
            _split_bsp_group(x0, x1, sy, y1, g_b, out)
            return
    else:
        sy = _can_split_y()
        if sy is not None:
            _split_bsp_group(x0, x1, y0, sy, g_a, out)
            _split_bsp_group(x0, x1, sy, y1, g_b, out)
            return
        sx = _can_split_x()
        if sx is not None:
            _split_bsp_group(x0, sx, y0, y1, g_a, out)
            _split_bsp_group(sx, x1, y0, y1, g_b, out)
            return

    raise ValueError(
        f"Cannot partition {span_x}x{span_y} region across {k} workers without empty tiles"
    )


def partition_spatial_border_tiles(
    width: int,
    height: int,
    workers: Sequence[Any],
    requires_gpu: bool = False,
    feather_px: int = 0,
    min_tiles: Optional[int] = None,
) -> List[BorderTileAllocation]:
    """Partition [0.0, 1.0]^2 into M >= N pixel-snapped non-overlapping border tiles."""
    if int(width) < 1 or int(height) < 1:
        raise ValueError(f"width and height must be >= 1, got {width}x{height}")
    if not workers:
        raise ValueError("workers must not be empty")
    if int(feather_px) < 0:
        raise ValueError(f"feather_px must be >= 0, got {feather_px}")

    w_px = int(width)
    h_px = int(height)
    feather = int(feather_px)
    target_tiles = max(len(workers), int(min_tiles) if min_tiles is not None else len(workers))
    if w_px * h_px < target_tiles:
        raise ValueError(f"Image resolution {w_px}x{h_px} is too small for {target_tiles} tiles")

    scored = [(_as_profile(w), 0.0) for w in workers]
    scored = [(p, _compute_score(p, requires_gpu=requires_gpu)) for p, _ in scored]
    scored.sort(key=lambda item: (-item[1], item[0].worker_id))

    rects: List[Tuple[WorkerResourceProfile, float, int, int, int, int]] = []
    _split_bsp_group(0, w_px, 0, h_px, scored, rects)

    # If caller requests M > N tiles, split largest splittable rectangles round-robin
    while len(rects) < target_tiles:
        best_idx = -1
        best_area = -1
        for idx, (_, _, rx0, rx1, ry0, ry1) in enumerate(rects):
            span_x = rx1 - rx0
            span_y = ry1 - ry0
            if span_x >= 2 or span_y >= 2:
                area = span_x * span_y
                if area > best_area:
                    best_area = area
                    best_idx = idx
        if best_idx < 0:
            break
        prof, score, rx0, rx1, ry0, ry1 = rects.pop(best_idx)
        span_x = rx1 - rx0
        span_y = ry1 - ry0
        if span_x >= span_y and span_x >= 2:
            mid_x = rx0 + (span_x // 2)
            rects.append((prof, score, rx0, mid_x, ry0, ry1))
            rects.append((prof, score, mid_x, rx1, ry0, ry1))
        else:
            mid_y = ry0 + (span_y // 2)
            rects.append((prof, score, rx0, rx1, ry0, mid_y))
            rects.append((prof, score, rx0, rx1, mid_y, ry1))

    allocations: List[BorderTileAllocation] = []
    for tile_idx, (prof, score, x0, x1, y0, y1) in enumerate(rects):
        fx0 = max(0, x0 - feather) if x0 > 0 else 0
        fx1 = min(w_px, x1 + feather) if x1 < w_px else w_px
        fy0 = max(0, y0 - feather) if y0 > 0 else 0
        fy1 = min(h_px, y1 + feather) if y1 < h_px else h_px
        allocations.append(
            BorderTileAllocation(
                worker_id=prof.worker_id,
                tile_index=tile_idx,
                min_x=x0 / w_px,
                max_x=x1 / w_px,
                min_y=y0 / h_px,
                max_y=y1 / h_px,
                render_min_x=fx0 / w_px,
                render_max_x=fx1 / w_px,
                render_min_y=fy0 / h_px,
                render_max_y=fy1 / h_px,
                feather_px=feather,
                seed=0,
                throughput_score=score,
            )
        )
    return allocations


def _ramp_1d(
    tile_start: int,
    tile_end: int,
    core_start: int,
    core_end: int,
) -> np.ndarray:
    length = tile_end - tile_start
    weights = np.ones((length,), dtype=np.float32)

    left_apron = core_start - tile_start
    if left_apron > 0:
        span = 2 * left_apron
        overlap_end = min(length, left_apron * 2)
        for idx in range(overlap_end):
            weights[idx] = min(weights[idx], (idx + 0.5) / span)

    right_apron = tile_end - core_end
    if right_apron > 0:
        span = 2 * right_apron
        overlap_start = max(0, length - 2 * right_apron)
        for idx in range(overlap_start, length):
            dist_from_right = length - 1 - idx
            weights[idx] = min(weights[idx], (dist_from_right + 0.5) / span)

    return weights


def stitch_border_tiles(
    tiles: Sequence[Tuple[BorderTileAllocation, Union[np.ndarray, str, Path]]],
    width: int,
    height: int,
    output_path: Optional[Union[str, Path]] = None,
    blender_executable: Optional[str] = None,
) -> np.ndarray:
    """Stitch cropped or full-frame Blender border tiles into a full (height, width, C) image."""
    if not tiles:
        raise ValueError("tiles must not be empty")
    w_px = int(width)
    h_px = int(height)
    if w_px < 1 or h_px < 1:
        raise ValueError(f"width and height must be >= 1, got {width}x{height}")

    exr_indices: List[int] = []
    exr_paths: List[Path] = []
    for idx, (_, buf) in enumerate(tiles):
        if isinstance(buf, (str, Path)) and Path(buf).suffix.lower() == ".exr":
            p = Path(buf)
            if not p.exists():
                raise FileNotFoundError(f"Tile EXR file not found: {p}")
            exr_indices.append(idx)
            exr_paths.append(p)

    loaded_exrs: Dict[int, np.ndarray] = {}
    if exr_paths:
        exr_arrays = _load_exr_via_blender(exr_paths, blender_executable=blender_executable)
        for idx, arr in zip(exr_indices, exr_arrays):
            loaded_exrs[idx] = arr

    Image = None
    raw_buffers: List[np.ndarray] = []
    all_uint8 = True

    for idx, (_, buf) in enumerate(tiles):
        if idx in loaded_exrs:
            arr = loaded_exrs[idx]
            all_uint8 = False
        elif isinstance(buf, (str, Path)):
            p = Path(buf)
            if not p.exists():
                raise FileNotFoundError(f"Tile image file not found: {p}")
            if Image is None:
                Image = _import_pil_image()
            with Image.open(p) as im:
                arr = np.asarray(im)
            if arr.dtype != np.uint8:
                all_uint8 = False
        else:
            arr = np.asarray(buf)
            if arr.dtype != np.uint8:
                all_uint8 = False
        raw_buffers.append(arr)

    channels_set = {1 if a.ndim == 2 else a.shape[2] for a in raw_buffers}
    target_channels = max(channels_set)
    if target_channels not in (1, 3, 4):
        raise ValueError(f"Unsupported tile channel count: {target_channels}")

    def _align_channels(arr: np.ndarray) -> np.ndarray:
        if arr.ndim == 2:
            if target_channels == 1:
                return arr[..., None]
            return _to_rgba_float32(arr)[..., :target_channels]
        if arr.shape[2] == target_channels:
            return arr
        return _to_rgba_float32(arr)[..., :target_channels]

    canvas = np.zeros((h_px, w_px, target_channels), dtype=np.float32)
    weight_map = np.zeros((h_px, w_px), dtype=np.float32)

    for (tile, _), raw_arr in zip(tiles, raw_buffers):
        col_start = int(round(tile.render_min_x * w_px))
        col_end = int(round(tile.render_max_x * w_px))
        row_start = int(round((1.0 - tile.render_max_y) * h_px))
        row_end = int(round((1.0 - tile.render_min_y) * h_px))

        core_c0 = int(round(tile.min_x * w_px))
        core_c1 = int(round(tile.max_x * w_px))
        core_r0 = int(round((1.0 - tile.max_y) * h_px))
        core_r1 = int(round((1.0 - tile.min_y) * h_px))

        exp_h = row_end - row_start
        exp_w = col_end - col_start
        if exp_h <= 0 or exp_w <= 0:
            continue

        arr = _align_channels(raw_arr).astype(np.float32)
        if arr.shape[0] == h_px and arr.shape[1] == w_px and (exp_h != h_px or exp_w != w_px):
            arr = arr[row_start:row_end, col_start:col_end]
        elif arr.shape[0] != exp_h or arr.shape[1] != exp_w:
            raise ValueError(
                f"Tile {tile.tile_index} shape {arr.shape[:2]} does not match expected {(exp_h, exp_w)}"
            )

        wx = _ramp_1d(col_start, col_end, core_c0, core_c1)
        wy = _ramp_1d(row_start, row_end, core_r0, core_r1)
        mask = wy[:, None] * wx[None, :]

        canvas[row_start:row_end, col_start:col_end] += arr * mask[..., None]
        weight_map[row_start:row_end, col_start:col_end] += mask

    valid = weight_map > 1e-6
    canvas[valid] /= weight_map[valid, None]

    if target_channels == 1 and all(a.ndim == 2 for a in raw_buffers):
        result_arr: np.ndarray = canvas[..., 0]
    else:
        result_arr = canvas

    if all_uint8:
        final_arr: np.ndarray = np.clip(result_arr, 0.0, 255.0).round().astype(np.uint8)
    else:
        final_arr = result_arr.astype(np.float32)

    if output_path is not None:
        out_p = Path(output_path)
        if out_p.suffix.lower() == ".exr":
            _save_exr_via_blender(final_arr, out_p, blender_executable=blender_executable)
        else:
            _save_png_array(final_arr, out_p)

    return final_arr


# =============================================================================
# Fix #22: RAM-Bounded Render Layer Collections & Alpha-Over Compositing
# =============================================================================


def estimate_collection_bvh_ram_bytes(
    poly_count: int,
    texture_bytes: int = 0,
    bytes_per_poly: int = 512,
) -> int:
    """Estimate Cycles BVH + geometry memory footprint for a collection."""
    return max(0, int(poly_count)) * max(1, int(bytes_per_poly)) + max(0, int(texture_bytes))


def inspect_blender_collections_and_physics(
    blend_path: Union[str, Path],
    blender_executable: Optional[str] = None,
    timeout_seconds: float = 60.0,
) -> Dict[str, Any]:
    """Run a lightweight background Blender pass to inspect collections, BVH RAM, and physics."""
    bpath = Path(blend_path)
    if not bpath.exists():
        raise FileNotFoundError(f"Blend file not found: {bpath}")

    exe = _resolve_blender_bin(blender_executable)
    if not exe:
        raise RuntimeError("Blender executable is required for .blend inspection but was not found")

    script = (
        "import json, os, bpy\n"
        "from mathutils import Vector\n"
        "scene = bpy.context.scene\n"
        "depsgraph = bpy.context.evaluated_depsgraph_get()\n"
        "cam = scene.camera\n"
        "if cam is not None:\n"
        "    cam_pos = cam.matrix_world.translation.copy()\n"
        "    cam_fwd = (cam.matrix_world.to_3x3() @ Vector((0.0, 0.0, -1.0))).normalized()\n"
        "else:\n"
        "    cam_pos = Vector((0.0, 0.0, 0.0))\n"
        "    cam_fwd = Vector((0.0, 1.0, 0.0))\n"
        "collections_out = []\n"
        "shared_lights = []\n"
        "physics_mods = []\n"
        "seen_phys = set()\n"
        "for lc in bpy.context.view_layer.layer_collection.children:\n"
        "    col = lc.collection\n"
        "    eval_polys = 0\n"
        "    base_polys = 0\n"
        "    obj_count = 0\n"
        "    light_count = 0\n"
        "    has_phys = False\n"
        "    centroids = []\n"
        "    for obj in col.all_objects:\n"
        "        obj_count += 1\n"
        "        if obj.type == 'LIGHT':\n"
        "            light_count += 1\n"
        "        if obj.type == 'MESH' and obj.data is not None:\n"
        "            base_polys += len(obj.data.polygons)\n"
        "            eval_obj = obj.evaluated_get(depsgraph)\n"
        "            mesh = None\n"
        "            try:\n"
        "                mesh = eval_obj.to_mesh()\n"
        "                if mesh is not None:\n"
        "                    eval_polys += len(mesh.polygons)\n"
        "                else:\n"
        "                    eval_polys += len(obj.data.polygons)\n"
        "            except Exception:\n"
        "                eval_polys += len(obj.data.polygons)\n"
        "            finally:\n"
        "                if mesh is not None:\n"
        "                    eval_obj.to_mesh_clear()\n"
        "            if obj.bound_box:\n"
        "                pts = [obj.matrix_world @ Vector(c) for c in obj.bound_box]\n"
        "                c_pt = sum(pts, Vector((0.0, 0.0, 0.0))) / len(pts)\n"
        "                centroids.append(c_pt)\n"
        "            else:\n"
        "                centroids.append(obj.matrix_world.translation.copy())\n"
        "        if str(getattr(obj, 'modifiers', None) and any(str(getattr(m, 'type', '')) in ('FLUID', 'CLOTH', 'SOFT_BODY', 'DYNAMIC_PAINT') for m in obj.modifiers)) == 'True':\n"
        "            has_phys = True\n"
        "    if centroids:\n"
        "        col_center = sum(centroids, Vector((0.0, 0.0, 0.0))) / len(centroids)\n"
        "        depth = float((col_center - cam_pos).dot(cam_fwd))\n"
        "    else:\n"
        "        depth = 0.0\n"
        "    is_light_only = (eval_polys == 0 and light_count > 0)\n"
        "    if is_light_only:\n"
        "        shared_lights.append(col.name)\n"
        "    collections_out.append({\n"
        "        'name': col.name,\n"
        "        'poly_count': int(eval_polys),\n"
        "        'base_poly_count': int(base_polys),\n"
        "        'depth_order': depth,\n"
        "        'estimated_bvh_ram_bytes': int(max(0, eval_polys) * 512),\n"
        "        'object_count': int(obj_count),\n"
        "        'light_count': int(light_count),\n"
        "        'has_physics': bool(has_phys),\n"
        "        'is_light_only': bool(is_light_only),\n"
        "    })\n"
        "for obj in scene.objects:\n"
        "    for mod in getattr(obj, 'modifiers', []):\n"
        "        mtype = str(getattr(mod, 'type', ''))\n"
        "        if mtype in ('FLUID', 'CLOTH', 'SOFT_BODY', 'DYNAMIC_PAINT'):\n"
        "            key = (obj.name, mod.name, mtype)\n"
        "            if key not in seen_phys:\n"
        "                seen_phys.add(key)\n"
        "                entry = {'object_name': obj.name, 'modifier_name': mod.name, 'modifier_type': mtype, 'frame_start': int(scene.frame_start), 'frame_end': int(scene.frame_end)}\n"
        "                if mtype == 'FLUID':\n"
        "                    ftype = str(getattr(mod, 'fluid_type', ''))\n"
        "                    entry['fluid_type'] = ftype\n"
        "                    ds = getattr(mod, 'domain_settings', None)\n"
        "                    if ds is not None:\n"
        "                        cdir = str(getattr(ds, 'cache_directory', '') or '')\n"
        "                        ctype = str(getattr(ds, 'cache_type', '')).upper()\n"
        "                        entry['domain_type'] = str(getattr(ds, 'domain_type', ''))\n"
        "                        entry['cache_directory'] = cdir\n"
        "                        entry['cache_type'] = ctype\n"
        "                        entry['cache_data_format'] = str(getattr(ds, 'cache_data_format', ''))\n"
        "                        entry['frame_start'] = int(getattr(ds, 'cache_frame_start', scene.frame_start))\n"
        "                        entry['frame_end'] = int(getattr(ds, 'cache_frame_end', scene.frame_end))\n"
        "                        abs_cdir = bpy.path.abspath(cdir) if cdir else ''\n"
        "                        has_vdb = bool(abs_cdir and os.path.isdir(abs_cdir) and any(fn.endswith('.vdb') or fn.endswith('.uni') for _, _, fns in os.walk(abs_cdir) for fn in fns))\n"
        "                        baked_flag = bool(getattr(ds, 'has_cache_baked_data', False) or getattr(ds, 'has_cache_baked_any', False))\n"
        "                        entry['is_baked'] = baked_flag or (ctype in ('MODULAR', 'ALL') and has_vdb)\n"
        "                elif hasattr(mod, 'point_cache') and mod.point_cache is not None:\n"
        "                    pc = mod.point_cache\n"
        "                    entry['is_baked'] = bool(getattr(pc, 'is_baked', False))\n"
        "                    entry['cache_directory'] = str(getattr(pc, 'filepath', '') or '')\n"
        "                    entry['frame_start'] = int(getattr(pc, 'frame_start', scene.frame_start))\n"
        "                    entry['frame_end'] = int(getattr(pc, 'frame_end', scene.frame_end))\n"
        "                physics_mods.append(entry)\n"
        "payload = {\n"
        "    'collections': collections_out,\n"
        "    'shared_light_collections': shared_lights,\n"
        "    'physics_modifiers': physics_mods,\n"
        "    'has_fluid_domain': any(m.get('modifier_type') == 'FLUID' and m.get('fluid_type') == 'DOMAIN' for m in physics_mods),\n"
        "    'has_unbaked_fluid': any(m.get('modifier_type') == 'FLUID' and m.get('fluid_type') == 'DOMAIN' and not m.get('is_baked', False) for m in physics_mods),\n"
        "    'total_poly_count': sum(c['poly_count'] for c in collections_out),\n"
        "    'total_estimated_bvh_ram_bytes': sum(c['estimated_bvh_ram_bytes'] for c in collections_out),\n"
        "    'resolution_x': int(scene.render.resolution_x),\n"
        "    'resolution_y': int(scene.render.resolution_y),\n"
        "    'samples': int(getattr(scene.cycles, 'samples', 128)),\n"
        "    'frame_start': int(scene.frame_start),\n"
        "    'frame_end': int(scene.frame_end),\n"
        "}\n"
        "print('AIDAR_INSPECT_JSON_START')\n"
        "print(json.dumps(payload))\n"
        "print('AIDAR_INSPECT_JSON_END')\n"
    )
    proc = subprocess.run(
        [exe, "--factory-startup", "-b", str(bpath), "--python-expr", script],
        capture_output=True,
        text=True,
        timeout=timeout_seconds,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Blender inspection failed ({proc.returncode}): {proc.stderr[-1500:]}")

    stdout = proc.stdout or ""
    start_marker = "AIDAR_INSPECT_JSON_START"
    end_marker = "AIDAR_INSPECT_JSON_END"
    s_idx = stdout.find(start_marker)
    e_idx = stdout.find(end_marker)
    if s_idx == -1 or e_idx == -1 or e_idx <= s_idx:
        raise RuntimeError(f"Blender inspection output missing JSON markers:\n{stdout[-1000:]}")

    raw_json = stdout[s_idx + len(start_marker) : e_idx].strip()
    return json.loads(raw_json)


def _normalize_collection_info(item: Union[CollectionInfo, Mapping[str, Any]]) -> CollectionInfo:
    if isinstance(item, CollectionInfo):
        return item
    if isinstance(item, Mapping):
        poly_count = int(item.get("poly_count", 0) or 0)
        bvh_ram = item.get("estimated_bvh_ram_bytes")
        if bvh_ram is None:
            bvh_ram = estimate_collection_bvh_ram_bytes(poly_count)
        return CollectionInfo(
            name=str(item["name"]),
            poly_count=poly_count,
            depth_order=float(item.get("depth_order", 0.0) or 0.0),
            estimated_bvh_ram_bytes=int(bvh_ram),
            object_count=int(item.get("object_count", 0) or 0),
            light_count=int(item.get("light_count", 0) or 0),
            has_physics=bool(item.get("has_physics", False)),
            is_light_only=bool(item.get("is_light_only", False)),
        )
    raise TypeError(f"Unsupported collection metadata type: {type(item)!r}")


def partition_collections_by_ram(
    collections: Sequence[Union[CollectionInfo, Mapping[str, Any]]],
    workers: Sequence[Any],
    ram_fraction: float = 0.65,
    requires_gpu: bool = False,
) -> List[CollectionGroupAllocation]:
    """Bin-pack collections across N workers keeping each bin <= ram_fraction * ram_available_bytes."""
    if not workers:
        raise ValueError("workers must not be empty")
    if not (0.0 < float(ram_fraction) <= 1.0):
        raise ValueError(f"ram_fraction must be in (0.0, 1.0], got {ram_fraction}")
    if not collections:
        return []

    profiles = [_as_profile(w) for w in workers]
    scores = [_compute_score(p, requires_gpu=requires_gpu) for p in profiles]
    budgets = [int(p.ram_available_bytes * float(ram_fraction)) for p in profiles]
    max_budget = max(budgets)

    items = [_normalize_collection_info(c) for c in collections]
    for col in items:
        if col.estimated_bvh_ram_bytes > max_budget:
            raise ValueError(
                f"Collection '{col.name}' requires {col.estimated_bvh_ram_bytes} bytes, "
                f"exceeding maximum worker RAM budget ({max_budget} bytes)"
            )

    sorted_items = sorted(
        items,
        key=lambda c: (-c.estimated_bvh_ram_bytes, c.depth_order, c.name),
    )

    def _pack(best_fit: bool) -> Optional[List[List[CollectionInfo]]]:
        bins: List[List[CollectionInfo]] = [[] for _ in profiles]
        used_ram = [0 for _ in profiles]
        for col in sorted_items:
            eligible = [
                idx for idx, budget in enumerate(budgets)
                if used_ram[idx] + col.estimated_bvh_ram_bytes <= budget
            ]
            if not eligible:
                return None
            if best_fit:
                chosen_idx = min(
                    eligible,
                    key=lambda idx: (budgets[idx] - (used_ram[idx] + col.estimated_bvh_ram_bytes), idx),
                )
            else:
                chosen_idx = min(
                    eligible,
                    key=lambda idx: (used_ram[idx] / scores[idx], used_ram[idx], idx),
                )
            bins[chosen_idx].append(col)
            used_ram[chosen_idx] += col.estimated_bvh_ram_bytes
        return bins

    bins = _pack(best_fit=False)
    if bins is None:
        bins = _pack(best_fit=True)
    if bins is None:
        total_req = sum(c.estimated_bvh_ram_bytes for c in items)
        raise ValueError(
            f"Unable to pack {len(items)} collections (total {total_req} bytes) within worker RAM budgets {budgets}"
        )

    allocations: List[CollectionGroupAllocation] = []
    group_idx = 0
    for profile, budget, col_list in zip(profiles, budgets, bins):
        if not col_list:
            continue
        mean_depth = sum(c.depth_order for c in col_list) / len(col_list)
        allocations.append(
            CollectionGroupAllocation(
                worker_id=profile.worker_id,
                group_index=group_idx,
                collection_names=[c.name for c in col_list],
                total_poly_count=sum(c.poly_count for c in col_list),
                estimated_ram_bytes=sum(c.estimated_bvh_ram_bytes for c in col_list),
                depth_order=mean_depth,
                worker_ram_budget_bytes=budget,
            )
        )
        group_idx += 1
    return allocations


def _extract_layer_depth(meta: Any) -> float:
    if isinstance(meta, CollectionGroupAllocation):
        return float(meta.depth_order)
    if isinstance(meta, Mapping):
        if "depth_order" in meta:
            return float(meta["depth_order"])
        if "z_depth" in meta:
            return float(meta["z_depth"])
    if hasattr(meta, "depth_order"):
        return float(getattr(meta, "depth_order"))
    if isinstance(meta, (int, float)):
        return float(meta)
    raise TypeError(f"Cannot extract layer depth from {meta!r}")


def composite_render_layers(
    layers: Sequence[Tuple[Any, Union[np.ndarray, str, Path]]],
    width: int,
    height: int,
    output_path: Optional[Union[str, Path]] = None,
    premultiplied: bool = True,
    blender_executable: Optional[str] = None,
) -> np.ndarray:
    """Sort layers back-to-front by depth_order/z_depth and apply premultiplied Alpha Over."""
    if not layers:
        raise ValueError("layers must not be empty")
    w_px = int(width)
    h_px = int(height)
    if w_px < 1 or h_px < 1:
        raise ValueError(f"width and height must be >= 1, got {width}x{height}")

    exr_indices: List[int] = []
    exr_paths: List[Path] = []
    for idx, (_, buf) in enumerate(layers):
        if isinstance(buf, (str, Path)) and Path(buf).suffix.lower() == ".exr":
            p = Path(buf)
            if not p.exists():
                raise FileNotFoundError(f"Layer EXR file not found: {p}")
            exr_indices.append(idx)
            exr_paths.append(p)

    loaded_exrs: Dict[int, np.ndarray] = {}
    if exr_paths:
        exr_arrays = _load_exr_via_blender(exr_paths, blender_executable=blender_executable)
        for idx, arr in zip(exr_indices, exr_arrays):
            loaded_exrs[idx] = arr

    Image = None
    indexed_layers: List[Tuple[float, int, np.ndarray]] = []
    for idx, (meta, buf) in enumerate(layers):
        depth = _extract_layer_depth(meta)
        if idx in loaded_exrs:
            rgba = _to_rgba_float32(loaded_exrs[idx])
        elif isinstance(buf, (str, Path)):
            p = Path(buf)
            if not p.exists():
                raise FileNotFoundError(f"Layer image file not found: {p}")
            if Image is None:
                Image = _import_pil_image()
            with Image.open(p) as im:
                arr = np.asarray(im.convert("RGBA"), dtype=np.float32) / 255.0
            rgba = _to_rgba_float32(arr)
        else:
            rgba = _to_rgba_float32(np.asarray(buf))

        if rgba.shape[:2] != (h_px, w_px):
            raise ValueError(f"Layer {idx} shape {rgba.shape[:2]} does not match expected {(h_px, w_px)}")
        if not premultiplied:
            rgba = rgba.copy()
            rgba[..., :3] *= rgba[..., 3:4]
        indexed_layers.append((depth, idx, rgba))

    # Back-to-front: larger depth_order is farther from camera
    indexed_layers.sort(key=lambda item: (-item[0], item[1]))

    canvas = np.zeros((h_px, w_px, 4), dtype=np.float32)
    for _, _, fg in indexed_layers:
        alpha_fg = fg[..., 3:4]
        canvas = fg + canvas * (1.0 - alpha_fg)

    if output_path is not None:
        out_p = Path(output_path)
        if out_p.suffix.lower() == ".exr":
            _save_exr_via_blender(canvas, out_p, blender_executable=blender_executable)
        else:
            _save_png_array(canvas, out_p)

    return canvas


AOV_PASS_ATTRIBUTES: Tuple[str, ...] = (
    "use_pass_combined",
    "use_pass_z",
    "use_pass_mist",
    "use_pass_diffuse_direct",
    "use_pass_diffuse_indirect",
    "use_pass_diffuse_color",
    "use_pass_glossy_direct",
    "use_pass_glossy_indirect",
    "use_pass_transmission_direct",
    "use_pass_transmission_indirect",
    "use_pass_shadow",
    "use_pass_cryptomatte_object",
    "use_pass_cryptomatte_material",
)


def build_aov_multilayer_script() -> str:
    """Build Blender Python snippet enabling 16-bit ZIP Multi-Layer EXR and studio AOV passes."""
    lines = [
        "import bpy",
        "scene = bpy.context.scene",
        "scene.render.image_settings.file_format = 'OPEN_EXR_MULTILAYER'",
        "scene.render.image_settings.color_mode = 'RGBA'",
        "scene.render.image_settings.color_depth = '16'",
        "scene.render.image_settings.exr_codec = 'ZIP'",
        "scene.render.use_file_extension = True",
        "view_layer = bpy.context.view_layer",
    ]
    for attr in AOV_PASS_ATTRIBUTES:
        lines.append(f"if hasattr(view_layer, {attr!r}): setattr(view_layer, {attr!r}, True)")
    return "\n".join(lines)


def build_border_tile_script(
    border_min_x: float,
    border_max_x: float,
    border_min_y: float,
    border_max_y: float,
    seed: int = 0,
) -> str:
    """Build Blender Python snippet configuring cropped viewport border rendering."""
    return "\n".join([
        "import bpy",
        "scene = bpy.context.scene",
        "scene.render.use_border = True",
        "scene.render.use_crop_to_border = True",
        f"scene.render.border_min_x = {float(border_min_x)}",
        f"scene.render.border_max_x = {float(border_max_x)}",
        f"scene.render.border_min_y = {float(border_min_y)}",
        f"scene.render.border_max_y = {float(border_max_y)}",
        "if hasattr(scene, 'cycles'):",
        f"    scene.cycles.seed = {int(seed)}",
        "    scene.cycles.use_animated_seed = False",
    ])


def build_collection_isolation_script(
    assigned_collections: Sequence[str],
    shared_light_collections: Sequence[str] = (),
    enable_aov_passes: bool = False,
    layer_index: int = 0,
) -> str:
    """Build Blender Python snippet isolating assigned collections with transparent RGBA / AOV output."""
    keep_names = list(dict.fromkeys([*assigned_collections, *shared_light_collections]))
    transparent_flag = bool(int(layer_index) > 0)
    lines = [
        "import bpy",
        "scene = bpy.context.scene",
        "scene.use_nodes = False",
        f"scene.render.film_transparent = {transparent_flag!r}",
        "scene.render.image_settings.color_mode = 'RGBA'",
        f"_keep = set({keep_names!r})",
        "view_layer = bpy.context.view_layer",
        "if hasattr(view_layer, 'use_pass_z'):",
        "    view_layer.use_pass_z = True",
        "for lc in view_layer.layer_collection.children:",
        "    lc.exclude = (lc.name not in _keep)",
    ]
    if enable_aov_passes:
        lines.append(build_aov_multilayer_script())
    return "\n".join(lines)


def build_monte_carlo_sample_script(
    samples: int,
    seed: int,
    disable_worker_denoising: bool = True,
) -> str:
    """Build Blender Python snippet configuring independent Monte Carlo sub-sample rendering."""
    lines = [
        "import bpy",
        "scene = bpy.context.scene",
        "if hasattr(scene, 'cycles'):",
        f"    scene.cycles.samples = {max(1, int(samples))}",
        f"    scene.cycles.seed = {int(seed)}",
        "    scene.cycles.use_animated_seed = False",
    ]
    if disable_worker_denoising:
        lines.append("    if hasattr(scene.cycles, 'use_denoising'):")
        lines.append("        scene.cycles.use_denoising = False")
    return "\n".join(lines)
