from __future__ import annotations

import json
import os
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple, Union

from aidars.adapters.blender.single_frame import _as_profile, _compute_score, _resolve_blender_bin
from aidars.distributed.models import ExecutionSpec, WorkerResourceProfile, WorkerStatus, WorkloadSpec

_PHYSICS_MODIFIER_TYPES = {"FLUID", "CLOTH", "SOFT_BODY"}


@dataclass(slots=True)
class PhysicsModifierInfo:
    """Metadata describing a single Blender physics/simulation modifier."""

    object_name: str
    modifier_name: str
    modifier_type: str
    fluid_type: Optional[str] = None
    domain_type: Optional[str] = None
    cache_directory: Optional[str] = None
    cache_type: Optional[str] = None
    cache_data_format: Optional[str] = None
    is_baked: bool = False
    frame_start: int = 1
    frame_end: int = 250


@dataclass(slots=True)
class PhysicsDetectionResult:
    """Summary of detected fluid domains and cloth/soft-body physics modifiers."""

    has_physics: bool
    has_fluid_domain: bool
    has_unbaked_fluid_domain: bool
    has_unbaked_physics: bool
    modifiers: List[PhysicsModifierInfo] = field(default_factory=list)
    fluid_domains: List[PhysicsModifierInfo] = field(default_factory=list)
    cloth_softbody_modifiers: List[PhysicsModifierInfo] = field(default_factory=list)
    recommended_bake_frames: Tuple[int, int] = (1, 250)


def inspect_blend_physics(
    blend_path: Union[str, Path],
    blender_executable: Optional[str] = None,
    timeout_seconds: float = 60.0,
) -> Dict[str, Any]:
    """Run a lightweight Blender background pass to inspect fluid/cloth/soft-body modifiers."""
    bpath = Path(blend_path)
    if not bpath.exists():
        raise FileNotFoundError(f"Blend file not found: {bpath}")

    exe = _resolve_blender_bin(blender_executable)
    if not exe:
        raise RuntimeError("Blender executable is required for .blend physics inspection but was not found")

    script = (
        "import json, os, bpy\n"
        "scene = bpy.context.scene\n"
        "mods = []\n"
        "for obj in scene.objects:\n"
        "    for mod in getattr(obj, 'modifiers', []):\n"
        "        mtype = str(getattr(mod, 'type', '')).upper()\n"
        "        if mtype not in ('FLUID', 'CLOTH', 'SOFT_BODY'):\n"
        "            continue\n"
        "        entry = {\n"
        "            'object_name': obj.name,\n"
        "            'modifier_name': mod.name,\n"
        "            'modifier_type': mtype,\n"
        "            'frame_start': int(scene.frame_start),\n"
        "            'frame_end': int(scene.frame_end),\n"
        "        }\n"
        "        if mtype == 'FLUID':\n"
        "            ftype = str(getattr(mod, 'fluid_type', '')).upper()\n"
        "            entry['fluid_type'] = ftype\n"
        "            ds = getattr(mod, 'domain_settings', None)\n"
        "            if ds is not None:\n"
        "                cdir = str(getattr(ds, 'cache_directory', '') or '')\n"
        "                ctype = str(getattr(ds, 'cache_type', '')).upper()\n"
        "                entry['domain_type'] = str(getattr(ds, 'domain_type', '')).upper()\n"
        "                entry['cache_directory'] = cdir\n"
        "                entry['cache_type'] = ctype\n"
        "                entry['cache_data_format'] = str(getattr(ds, 'cache_data_format', '')).upper()\n"
        "                entry['frame_start'] = int(getattr(ds, 'cache_frame_start', scene.frame_start))\n"
        "                entry['frame_end'] = int(getattr(ds, 'cache_frame_end', scene.frame_end))\n"
        "                abs_dir = bpy.path.abspath(cdir) if cdir else ''\n"
        "                has_vdb = bool(abs_dir and os.path.isdir(abs_dir) and any(fn.endswith(('.vdb', '.uni', '.bobj.gz')) for _, _, fns in os.walk(abs_dir) for fn in fns))\n"
        "                baked_flag = bool(getattr(ds, 'has_cache_baked_data', False) or getattr(ds, 'has_cache_baked_any', False))\n"
        "                entry['is_baked'] = baked_flag or (ctype in ('MODULAR', 'ALL') and has_vdb)\n"
        "            else:\n"
        "                entry['is_baked'] = False\n"
        "        else:\n"
        "            pc = getattr(mod, 'point_cache', None)\n"
        "            if pc is not None:\n"
        "                cdir = str(getattr(pc, 'filepath', '') or '')\n"
        "                entry['cache_directory'] = cdir\n"
        "                entry['frame_start'] = int(getattr(pc, 'frame_start', scene.frame_start))\n"
        "                entry['frame_end'] = int(getattr(pc, 'frame_end', scene.frame_end))\n"
        "                abs_dir = bpy.path.abspath(cdir) if cdir else ''\n"
        "                has_bphys = bool(abs_dir and os.path.isdir(abs_dir) and any(fn.endswith('.bphys') for _, _, fns in os.walk(abs_dir) for fn in fns))\n"
        "                entry['is_baked'] = bool(getattr(pc, 'is_baked', False)) or has_bphys\n"
        "            else:\n"
        "                entry['is_baked'] = False\n"
        "        mods.append(entry)\n"
        "payload = {\n"
        "    'frame_start': int(scene.frame_start),\n"
        "    'frame_end': int(scene.frame_end),\n"
        "    'physics_modifiers': mods,\n"
        "}\n"
        "print('AIDAR_PHYSICS_JSON_START')\n"
        "print(json.dumps(payload))\n"
        "print('AIDAR_PHYSICS_JSON_END')\n"
    )
    proc = subprocess.run(
        [exe, "-b", "--factory-startup", str(bpath), "--python-expr", script],
        capture_output=True,
        text=True,
        timeout=timeout_seconds,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Blender physics inspection failed ({proc.returncode}): {proc.stderr[-1500:]}")

    stdout = proc.stdout or ""
    s_marker = "AIDAR_PHYSICS_JSON_START"
    e_marker = "AIDAR_PHYSICS_JSON_END"
    s_idx = stdout.find(s_marker)
    e_idx = stdout.find(e_marker)
    if s_idx == -1 or e_idx == -1 or e_idx <= s_idx:
        raise RuntimeError(f"Blender physics inspection output missing JSON markers:\n{stdout[-1000:]}")
    return json.loads(stdout[s_idx + len(s_marker) : e_idx].strip())


def _dir_has_cache_files(cache_dir: Optional[str], extensions: Tuple[str, ...]) -> bool:
    if not cache_dir:
        return False
    p = Path(cache_dir)
    if not p.is_dir():
        return False
    for _, _, filenames in os.walk(p):
        for name in filenames:
            if name.lower().endswith(extensions):
                return True
    return False


def _modifier_from_mapping(
    raw: Mapping[str, Any],
    *,
    default_obj_name: str = "Unknown",
    default_start: int = 1,
    default_end: int = 250,
) -> Optional[PhysicsModifierInfo]:
    mtype = str(raw.get("modifier_type") or raw.get("type") or "").upper()
    if mtype not in _PHYSICS_MODIFIER_TYPES:
        return None

    settings = raw.get("settings") if isinstance(raw.get("settings"), Mapping) else {}
    domain_settings = raw.get("domain_settings") if isinstance(raw.get("domain_settings"), Mapping) else settings
    point_cache = raw.get("point_cache") if isinstance(raw.get("point_cache"), Mapping) else settings

    fluid_type_raw = raw.get("fluid_type") or raw.get("subtype") or settings.get("fluid_type")
    fluid_type = str(fluid_type_raw).upper() if fluid_type_raw else None
    domain_type_raw = raw.get("domain_type") or domain_settings.get("domain_type")
    domain_type = str(domain_type_raw).upper() if domain_type_raw else None

    cache_directory = (
        raw.get("cache_directory")
        or domain_settings.get("cache_directory")
        or point_cache.get("filepath")
    )
    cache_directory_str = str(cache_directory) if cache_directory else None
    cache_type = raw.get("cache_type") or domain_settings.get("cache_type")
    cache_type_str = str(cache_type).strip().upper() if cache_type else None
    cache_data_format = raw.get("cache_data_format") or domain_settings.get("cache_data_format")

    f_start = int(raw.get("frame_start") or domain_settings.get("cache_frame_start") or point_cache.get("frame_start") or default_start)
    f_end = int(raw.get("frame_end") or domain_settings.get("cache_frame_end") or point_cache.get("frame_end") or default_end)

    is_baked_explicit = raw.get("is_baked")
    if is_baked_explicit is None and isinstance(point_cache, Mapping):
        is_baked_explicit = point_cache.get("is_baked")

    if is_baked_explicit is not None:
        is_baked = bool(is_baked_explicit)
    elif mtype == "FLUID" and fluid_type == "DOMAIN":
        if cache_type_str is None or cache_type_str in ("MODULAR", "ALL"):
            is_baked = _dir_has_cache_files(cache_directory_str, (".vdb", ".uni", ".bobj.gz"))
        else:
            is_baked = False
    elif mtype in ("CLOTH", "SOFT_BODY"):
        is_baked = _dir_has_cache_files(cache_directory_str, (".bphys",))
    else:
        is_baked = False

    return PhysicsModifierInfo(
        object_name=str(raw.get("object_name") or default_obj_name),
        modifier_name=str(raw.get("modifier_name") or raw.get("name") or mtype),
        modifier_type=mtype,
        fluid_type=fluid_type,
        domain_type=domain_type,
        cache_directory=cache_directory_str,
        cache_type=cache_type_str,
        cache_data_format=str(cache_data_format).upper() if cache_data_format else None,
        is_baked=is_baked,
        frame_start=f_start,
        frame_end=f_end,
    )


def detect_physics_domains(
    blend_path_or_meta: Union[str, Path, Mapping[str, Any], PhysicsDetectionResult, Any],
    blender_executable: Optional[str] = None,
) -> PhysicsDetectionResult:
    """Detect FLUID (DOMAIN), CLOTH, and SOFT_BODY physics modifiers from a .blend or metadata."""
    if isinstance(blend_path_or_meta, PhysicsDetectionResult):
        return blend_path_or_meta

    payload: Mapping[str, Any]
    if isinstance(blend_path_or_meta, (str, Path)):
        p = Path(blend_path_or_meta)
        if not p.exists():
            raise FileNotFoundError(f"Physics source path not found: {p}")
        if p.suffix.lower() == ".json":
            payload = json.loads(p.read_text(encoding="utf-8"))
        elif p.suffix.lower() == ".blend":
            payload = inspect_blend_physics(p, blender_executable=blender_executable)
        else:
            raise ValueError(f"Unsupported physics inspection path suffix: {p.suffix}")
    elif isinstance(blend_path_or_meta, Mapping):
        payload = blend_path_or_meta
    elif hasattr(blend_path_or_meta, "raw") and isinstance(getattr(blend_path_or_meta, "raw"), Mapping):
        payload = getattr(blend_path_or_meta, "raw")
    elif hasattr(blend_path_or_meta, "objects"):
        # Duck-typed SceneSnapshot / SceneData
        objs_payload = []
        for obj in getattr(blend_path_or_meta, "objects", []) or []:
            mods_list = []
            for mod in getattr(obj, "modifiers", []) or []:
                mods_list.append(
                    {
                        "name": getattr(mod, "name", ""),
                        "type": getattr(mod, "type", ""),
                        "subtype": getattr(mod, "subtype", None),
                        "settings": getattr(mod, "settings", {}) or {},
                    }
                )
            objs_payload.append({"name": getattr(obj, "name", "Unknown"), "modifiers": mods_list})
        payload = {"objects": objs_payload}
    else:
        raise TypeError(f"Unsupported input for detect_physics_domains: {type(blend_path_or_meta)!r}")

    meta = payload.get("metadata") if isinstance(payload.get("metadata"), Mapping) else {}
    default_start = int(payload.get("frame_start") or meta.get("frame_start") or 1)
    default_end = int(payload.get("frame_end") or meta.get("frame_end") or 250)

    modifiers: List[PhysicsModifierInfo] = []
    seen_keys: Set[Tuple[str, str, str]] = set()

    def _add_mod(info: Optional[PhysicsModifierInfo]) -> None:
        if info is None:
            return
        key = (info.object_name, info.modifier_name, info.modifier_type)
        if key not in seen_keys:
            seen_keys.add(key)
            modifiers.append(info)

    for raw_mod in payload.get("physics_modifiers") or []:
        if isinstance(raw_mod, PhysicsModifierInfo):
            _add_mod(raw_mod)
        elif isinstance(raw_mod, Mapping):
            _add_mod(_modifier_from_mapping(raw_mod, default_start=default_start, default_end=default_end))

    for raw_domain in payload.get("fluid_domains") or []:
        if isinstance(raw_domain, PhysicsModifierInfo):
            _add_mod(raw_domain)
        elif isinstance(raw_domain, Mapping):
            merged = dict(raw_domain)
            merged.setdefault("modifier_type", "FLUID")
            merged.setdefault("fluid_type", "DOMAIN")
            _add_mod(_modifier_from_mapping(merged, default_start=default_start, default_end=default_end))

    for obj in payload.get("objects") or []:
        if not isinstance(obj, Mapping):
            continue
        obj_name = str(obj.get("name") or obj.get("id") or "Unknown")
        for raw_mod in obj.get("modifiers") or []:
            if isinstance(raw_mod, Mapping):
                _add_mod(
                    _modifier_from_mapping(
                        raw_mod,
                        default_obj_name=obj_name,
                        default_start=default_start,
                        default_end=default_end,
                    )
                )

    fluid_domains = [
        m
        for m in modifiers
        if m.modifier_type == "FLUID" and (m.fluid_type is None or m.fluid_type == "DOMAIN")
    ]
    cloth_softbody = [m for m in modifiers if m.modifier_type in ("CLOTH", "SOFT_BODY")]
    bake_targets = fluid_domains + cloth_softbody

    has_fluid_domain = len(fluid_domains) > 0
    has_unbaked_fluid_domain = any(not m.is_baked for m in fluid_domains)
    has_unbaked_physics = any(not m.is_baked for m in bake_targets)

    if bake_targets:
        rec_start = min(m.frame_start for m in bake_targets)
        rec_end = max(m.frame_end for m in bake_targets)
    else:
        rec_start, rec_end = default_start, default_end

    return PhysicsDetectionResult(
        has_physics=len(bake_targets) > 0 or len(modifiers) > 0,
        has_fluid_domain=has_fluid_domain,
        has_unbaked_fluid_domain=has_unbaked_fluid_domain,
        has_unbaked_physics=has_unbaked_physics,
        modifiers=modifiers,
        fluid_domains=fluid_domains,
        cloth_softbody_modifiers=cloth_softbody,
        recommended_bake_frames=(rec_start, rec_end),
    )


def select_bake_worker(
    workers: Sequence[Any],
    requires_gpu: bool = False,
) -> WorkerResourceProfile:
    """Select the connected worker maximizing (ram_available_bytes, throughput_score)."""
    if not workers:
        raise ValueError("workers must not be empty")

    profiles = [_as_profile(w) for w in workers]
    active_candidates = [
        p
        for p in profiles
        if bool(getattr(p, "can_execute_workloads", True))
        and getattr(p, "status", WorkerStatus.ACTIVE) == WorkerStatus.ACTIVE
    ]
    candidates = active_candidates if active_candidates else profiles

    return max(
        candidates,
        key=lambda p: (
            int(p.ram_available_bytes),
            _compute_score(p, requires_gpu=requires_gpu),
            p.worker_id,
        ),
    )


def build_fluid_bake_script(
    frame_start: Optional[int] = None,
    frame_end: Optional[int] = None,
    cache_format: str = "OPENVDB",
) -> str:
    """Generate a self-contained Blender Python script to bake physics into outputs/fluid_cache_bundle.tar."""
    fmt = str(cache_format or "OPENVDB").upper()
    start_literal = "None" if frame_start is None else str(int(frame_start))
    end_literal = "None" if frame_end is None else str(int(frame_end))

    return (
        "import json, os, shutil, tarfile, tempfile, bpy\n"
        "scene = bpy.context.scene\n"
        f"f_start = {start_literal}\n"
        f"f_end = {end_literal}\n"
        f"cache_fmt = {fmt!r}\n"
        "stage_root = tempfile.mkdtemp(prefix='aidar_bake_stage_')\n"
        "manifest = {'entries': []}\n"
        "try:\n"
        "    idx = 0\n"
        "    for obj in scene.objects:\n"
        "        for mod in getattr(obj, 'modifiers', []):\n"
        "            mtype = str(getattr(mod, 'type', '')).upper()\n"
        "            if mtype == 'FLUID' and str(getattr(mod, 'fluid_type', '')).upper() == 'DOMAIN':\n"
        "                ds = mod.domain_settings\n"
        "                subdir = f'fluid_{idx}'\n"
        "                idx += 1\n"
        "                domain_dir = os.path.join(stage_root, subdir)\n"
        "                os.makedirs(domain_dir, exist_ok=True)\n"
        "                ds.cache_directory = domain_dir\n"
        "                ds.cache_type = 'ALL'\n"
        "                ds.cache_data_format = cache_fmt\n"
        "                if f_start is not None:\n"
        "                    ds.cache_frame_start = int(f_start)\n"
        "                if f_end is not None:\n"
        "                    ds.cache_frame_end = int(f_end)\n"
        "                with bpy.context.temp_override(object=obj, active_object=obj):\n"
        "                    bpy.ops.fluid.bake_all()\n"
        "                manifest['entries'].append({'object_name': obj.name, 'modifier_name': mod.name, 'modifier_type': 'FLUID', 'subdir': subdir, 'cache_data_format': cache_fmt})\n"
        "            elif mtype in ('CLOTH', 'SOFT_BODY') and hasattr(mod, 'point_cache') and mod.point_cache is not None:\n"
        "                pc = mod.point_cache\n"
        "                subdir = f'ptcache_{idx}'\n"
        "                idx += 1\n"
        "                pc_dir = os.path.join(stage_root, subdir)\n"
        "                os.makedirs(pc_dir, exist_ok=True)\n"
        "                pc.use_disk_cache = True\n"
        "                pc.use_external = False\n"
        "                if f_start is not None:\n"
        "                    pc.frame_start = int(f_start)\n"
        "                if f_end is not None:\n"
        "                    pc.frame_end = int(f_end)\n"
        "                manifest['entries'].append({'object_name': obj.name, 'modifier_name': mod.name, 'modifier_type': mtype, 'subdir': subdir})\n"
        "    if any(e['modifier_type'] in ('CLOTH', 'SOFT_BODY') for e in manifest['entries']):\n"
        "        bpy.ops.ptcache.bake_all(bake=True)\n"
        "        blend_dir = os.path.dirname(bpy.data.filepath) if bpy.data.filepath else os.getcwd()\n"
        "        for root, _, files in os.walk(blend_dir):\n"
        "            if 'blendcache_' in os.path.basename(root):\n"
        "                for e in manifest['entries']:\n"
        "                    if e['modifier_type'] in ('CLOTH', 'SOFT_BODY'):\n"
        "                        dst = os.path.join(stage_root, e['subdir'])\n"
        "                        os.makedirs(dst, exist_ok=True)\n"
        "                        for fn in files:\n"
        "                            if fn.endswith('.bphys'):\n"
        "                                shutil.copy2(os.path.join(root, fn), os.path.join(dst, fn))\n"
        "    manifest_path = os.path.join(stage_root, 'aidar_fluid_cache.json')\n"
        "    with open(manifest_path, 'w', encoding='utf-8') as mf:\n"
        "        json.dump(manifest, mf)\n"
        "    os.makedirs('outputs', exist_ok=True)\n"
        "    bundle_path = os.path.abspath(os.path.join('outputs', 'fluid_cache_bundle.tar'))\n"
        "    with tarfile.open(bundle_path, 'w') as tf:\n"
        "        for root, _, files in os.walk(stage_root):\n"
        "            for fn in sorted(files):\n"
        "                full = os.path.join(root, fn)\n"
        "                arcname = os.path.relpath(full, stage_root)\n"
        "                tf.add(full, arcname=arcname)\n"
        "finally:\n"
        "    shutil.rmtree(stage_root, ignore_errors=True)\n"
    )


def build_phase1_bake_workload_spec(
    job_id: str,
    scene_hash: str,
    detection: PhysicsDetectionResult,
    workers: Sequence[Any],
    *,
    workload_id: Optional[str] = None,
    extra_input_hashes: Optional[Set[str]] = None,
    frame_start: Optional[int] = None,
    frame_end: Optional[int] = None,
    requires_gpu: bool = False,
    timeout_seconds: float = 14400.0,
) -> WorkloadSpec:
    """Create the Phase 1 fluid/physics bake WorkloadSpec targeting the highest-RAM+throughput worker."""
    chosen = select_bake_worker(workers, requires_gpu=requires_gpu)
    f_start = frame_start if frame_start is not None else detection.recommended_bake_frames[0]
    f_end = frame_end if frame_end is not None else detection.recommended_bake_frames[1]
    script = build_fluid_bake_script(frame_start=f_start, frame_end=f_end, cache_format="OPENVDB")

    inputs: Set[str] = {scene_hash}
    if extra_input_hashes:
        inputs.update(extra_input_hashes)

    min_ram = max(1, int(chosen.ram_available_bytes * 0.5))
    wid = workload_id or f"{job_id}-phase1-fluid-bake"

    return WorkloadSpec(
        workload_id=wid,
        job_id=job_id,
        task_type="blender_fluid_bake",
        input_asset_hashes=inputs,
        min_cpu_cores=max(1, min(4, int(chosen.cpu_cores_logical))),
        min_ram_bytes=min_ram,
        requires_gpu=False,
        estimated_duration_seconds=300.0,
        priority=200,
        parameters={
            "phase": "fluid_bake",
            "input_file_hash": scene_hash,
            "scene_file_hash": scene_hash,
            "frame_start": int(f_start),
            "frame_end": int(f_end),
            "cache_format": "OPENVDB",
            "expected_output_count": 1,
            "bake_target_worker_id": chosen.worker_id,
        },
        execution_spec=ExecutionSpec(
            executable="blender",
            args=["-b", f"inputs/{scene_hash}", "--python-expr", script],
            timeout_seconds=timeout_seconds,
        ),
    )


def build_fluid_cache_override_script(fluid_cache_hash: Optional[str] = None) -> str:
    """Generate a Blender Python snippet that mounts/extracts staged CAS fluid cache read-only."""
    hash_literal = "None" if fluid_cache_hash is None else repr(str(fluid_cache_hash))

    return (
        "import json, os, stat, tarfile, bpy\n"
        f"explicit_hash = {hash_literal} or os.environ.get('AIDAR_FLUID_CACHE_HASH')\n"
        "inputs_dir = os.path.abspath('inputs')\n"
        "staged_root = os.path.abspath('fluid_cache_staged')\n"
        "resolved_root = None\n"
        "def _find_bundle_candidates():\n"
        "    cands = []\n"
        "    if explicit_hash:\n"
        "        p = os.path.join(inputs_dir, explicit_hash)\n"
        "        if os.path.exists(p):\n"
        "            cands.append(p)\n"
        "    if os.path.isdir(inputs_dir):\n"
        "        for fn in sorted(os.listdir(inputs_dir)):\n"
        "            if fn.endswith(('.blend', '.py')):\n"
        "                continue\n"
        "            p = os.path.join(inputs_dir, fn)\n"
        "            if p not in cands:\n"
        "                cands.append(p)\n"
        "    return cands\n"
        "for cand in _find_bundle_candidates():\n"
        "    if os.path.isdir(cand):\n"
        "        if os.path.exists(os.path.join(cand, 'aidar_fluid_cache.json')) or any(f.endswith('.vdb') for _, _, fs in os.walk(cand) for f in fs):\n"
        "            resolved_root = cand\n"
        "            break\n"
        "    elif os.path.isfile(cand) and tarfile.is_tarfile(cand):\n"
        "        with tarfile.open(cand, 'r:*') as tf:\n"
        "            safe_members = []\n"
        "            for member in tf.getmembers():\n"
        "                if not (member.isreg() or member.isdir()):\n"
        "                    continue\n"
        "                target = os.path.abspath(os.path.join(staged_root, member.name))\n"
        "                if target.startswith(staged_root + os.sep) or target == staged_root:\n"
        "                    safe_members.append(member)\n"
        "            safe_names = [m.name for m in safe_members]\n"
        "            if any(n in ('aidar_fluid_cache.json', './aidar_fluid_cache.json') or n.endswith(('.vdb', '.bphys')) for n in safe_names):\n"
        "                os.makedirs(staged_root, exist_ok=True)\n"
        "                for member in safe_members:\n"
        "                    if hasattr(tarfile, 'data_filter'):\n"
        "                        tf.extract(member, staged_root, filter='data')\n"
        "                    else:\n"
        "                        tf.extract(member, staged_root)\n"
        "                if os.name != 'nt':\n"
        "                    for r, _, fs in os.walk(staged_root):\n"
        "                        for f in fs:\n"
        "                            os.chmod(os.path.join(r, f), stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)\n"
        "                resolved_root = staged_root\n"
        "                break\n"
        "if resolved_root is not None:\n"
        "    manifest_file = os.path.join(resolved_root, 'aidar_fluid_cache.json')\n"
        "    manifest = {}\n"
        "    if os.path.exists(manifest_file):\n"
        "        with open(manifest_file, 'r', encoding='utf-8') as mf:\n"
        "            manifest = json.load(mf)\n"
        "    by_key = {(e.get('object_name'), e.get('modifier_name')): e for e in manifest.get('entries', [])}\n"
        "    scene = bpy.context.scene\n"
        "    for obj in scene.objects:\n"
        "        for mod in getattr(obj, 'modifiers', []):\n"
        "            mtype = str(getattr(mod, 'type', '')).upper()\n"
        "            entry = by_key.get((obj.name, mod.name))\n"
        "            subdir = entry.get('subdir') if entry else None\n"
        "            target_dir = os.path.join(resolved_root, subdir) if subdir else resolved_root\n"
        "            if mtype == 'FLUID' and str(getattr(mod, 'fluid_type', '')).upper() == 'DOMAIN':\n"
        "                ds = mod.domain_settings\n"
        "                ds.cache_type = 'ALL'\n"
        "                ds.cache_data_format = str((entry or {}).get('cache_data_format') or 'OPENVDB')\n"
        "                ds.cache_directory = target_dir\n"
        "            elif mtype in ('CLOTH', 'SOFT_BODY') and hasattr(mod, 'point_cache') and mod.point_cache is not None:\n"
        "                pc = mod.point_cache\n"
        "                pc.use_disk_cache = True\n"
        "                pc.use_external = True\n"
        "                pc.filepath = target_dir\n"
    )


def attach_fluid_cache_to_render_spec(
    render_spec: WorkloadSpec,
    bake_workload_id: str,
    fluid_cache_hash: Optional[str] = None,
) -> WorkloadSpec:
    """Wire Phase 1 bake dependency and read-only cache_directory override into a Phase 2 render spec."""
    updated = render_spec.model_copy(deep=True)
    if bake_workload_id not in updated.depends_on:
        updated.depends_on.append(bake_workload_id)

    updated.parameters["bake_workload_id"] = bake_workload_id
    if fluid_cache_hash:
        updated.input_asset_hashes.add(fluid_cache_hash)
        updated.parameters["fluid_cache_hash"] = fluid_cache_hash

    override_script = build_fluid_cache_override_script(fluid_cache_hash=fluid_cache_hash)
    if updated.execution_spec is not None:
        if fluid_cache_hash:
            updated.execution_spec.env["AIDAR_FLUID_CACHE_HASH"] = fluid_cache_hash
        args = list(updated.execution_spec.args)
        insert_idx = len(args)
        for idx, token in enumerate(args):
            if token in ("-f", "-s", "-e", "-a", "-o", "--render-frame", "--render-anim"):
                insert_idx = idx
                break
        args[insert_idx:insert_idx] = ["--python-expr", override_script]
        updated.execution_spec.args = args

    return updated
