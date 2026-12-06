"""Universal E2E cluster test helpers, synthetic media generators, and transport harnesses.

Strictly isolated from tests/e2e/conftest.py (zero autouse fixtures, zero colliding
fixture names, ephemeral port allocation, Windows-safe subprocess and cleanup utilities).
"""
from __future__ import annotations

import asyncio
import glob
import inspect
import json
import os
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import zipfile
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Dict, List, Literal, Optional, Sequence, Tuple
from urllib.parse import urlparse

import httpx
import numpy as np
import pytest
import uvicorn
from PIL import Image

from aidars.core.assets.manager import AssetManager
from aidars.distributed.auth import CredentialStore
from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.distributed.coordinator import CoordinatorService
from aidars.distributed.models import (
    WorkerCapabilities,
    WorkerResourceProfile,
    WorkerStatus,
)
from aidars.distributed.worker import DistributedWorker


# ---------------------------------------------------------------------------
# Ephemeral Port Allocation & Windows-Safe Filesystem Cleanup
# ---------------------------------------------------------------------------


def allocate_free_port(host: str = "127.0.0.1") -> int:
    """Bind an ephemeral port on loopback and return the assigned port number."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind((host, 0))
        sock.listen(1)
        return int(sock.getsockname()[1])


def allocate_free_ports(count: int, host: str = "127.0.0.1") -> List[int]:
    """Allocate `count` distinct free TCP ports simultaneously to avoid collisions."""
    if count <= 0:
        return []
    sockets: List[socket.socket] = []
    ports: List[int] = []
    try:
        for _ in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind((host, 0))
            sock.listen(1)
            sockets.append(sock)
            ports.append(int(sock.getsockname()[1]))
    finally:
        for sock in sockets:
            try:
                sock.close()
            except OSError:
                pass
    return ports


def rmtree_force_readonly(path: Path | str) -> None:
    """Recursively remove a directory tree, clearing Windows read-only attributes."""
    target = Path(path)
    if not target.exists():
        return

    def _clear_ro(func: Callable[[str], Any], p: str, _exc: Any) -> None:
        try:
            os.chmod(p, stat.S_IWRITE | stat.S_IREAD)
            func(p)
        except Exception:
            pass

    sig = inspect.signature(shutil.rmtree)
    if "onexc" in sig.parameters:
        shutil.rmtree(target, onexc=_clear_ro)
    else:
        shutil.rmtree(target, onerror=_clear_ro)


# ---------------------------------------------------------------------------
# In-Process Multi-Host ASGI Transport
# ---------------------------------------------------------------------------


class MultiHostASGITransport(httpx.AsyncBaseTransport):
    """Routes HTTP requests across multiple FastAPI apps by host[:port] without TCP sockets."""

    def __init__(self, app_routes: Optional[Dict[str, Any]] = None) -> None:
        self._transports: Dict[str, httpx.ASGITransport] = {}
        if app_routes:
            for host_key, app in app_routes.items():
                self.register_app(host_key, app)

    def register_app(self, host_key: str, app: Any) -> None:
        key = host_key.lower().strip()
        self._transports[key] = httpx.ASGITransport(app=app)

    def _resolve_transport(self, url: httpx.URL) -> httpx.ASGITransport:
        host = (url.host or "").lower()
        port = url.port
        if port is not None:
            key = f"{host}:{port}"
            if key in self._transports:
                return self._transports[key]
        if host in self._transports:
            return self._transports[host]
        raise httpx.ConnectError(f"No ASGI app registered for URL {url}")

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        transport = self._resolve_transport(request.url)
        return await transport.handle_async_request(request)

    async def aclose(self) -> None:
        seen = set()
        for transport in self._transports.values():
            if id(transport) in seen:
                continue
            seen.add(id(transport))
            await transport.aclose()


# ---------------------------------------------------------------------------
# Heterogeneous N-PC Universal Cluster Harness
# ---------------------------------------------------------------------------


@dataclass
class WorkerHardwareSpec:
    """Generic hardware specification for a simulated or live cluster worker node."""

    worker_id: str
    cpu_cores_logical: int = 8
    cpu_cores_physical: int = 4
    cpu_freq_mhz: float = 3200.0
    ram_total_bytes: int = 16 * 1024**3
    ram_available_bytes: int = 12 * 1024**3
    has_gpu: bool = False
    vram_total_bytes: int = 0
    vram_available_bytes: int = 0
    gpu_compute_capability: Optional[str] = None
    gpu_device_name: Optional[str] = None
    can_execute_workloads: bool = True
    tags: Dict[str, str] = field(default_factory=dict)
    max_concurrent_workloads: int = 4
    capabilities: Optional[WorkerCapabilities] = None
    port: Optional[int] = None

    def __post_init__(self) -> None:
        if self.ram_available_bytes > self.ram_total_bytes:
            self.ram_total_bytes = self.ram_available_bytes
        if self.vram_available_bytes > self.vram_total_bytes:
            self.vram_total_bytes = self.vram_available_bytes


@dataclass
class UniversalCluster:
    """Running N-worker Coordinator + DistributedWorker cluster handle."""

    coordinator: CoordinatorService
    workers: Dict[str, DistributedWorker]
    asset_managers: Dict[str, AssetManager]
    coordinator_url: str
    root_dir: Path
    transport_mode: Literal["asgi", "tcp"]
    admin_token: str
    bootstrap_secret: str
    transport: Optional[MultiHostASGITransport] = None
    _clients: List[httpx.AsyncClient] = field(default_factory=list)
    _servers: List[Tuple[uvicorn.Server, asyncio.Task]] = field(default_factory=list)

    def make_admin_headers(self) -> Dict[str, str]:
        return {"Authorization": f"Bearer {self.admin_token}"}

    def make_admin_client(self, timeout: float = 30.0) -> httpx.AsyncClient:
        if self.transport is not None:
            client = httpx.AsyncClient(
                transport=self.transport,
                base_url=self.coordinator_url,
                headers=self.make_admin_headers(),
                timeout=timeout,
            )
        else:
            client = httpx.AsyncClient(
                base_url=self.coordinator_url,
                headers=self.make_admin_headers(),
                timeout=timeout,
            )
        self._clients.append(client)
        return client

    def build_profiles_list(self, *, executable_only: bool = True) -> List[WorkerResourceProfile]:
        profiles: List[WorkerResourceProfile] = []
        for worker in self.workers.values():
            if executable_only and not worker.can_execute_workloads:
                continue
            profiles.append(worker.get_resource_profile())
        return profiles


def _attach_synthetic_profile_monitor(
    worker: DistributedWorker,
    spec: WorkerHardwareSpec,
) -> None:
    """Configure a worker's resource_monitor.get_profile to report its heterogeneous spec."""

    def _get_profile(
        active_workload_count: int = 0,
        local_cached_hashes: Optional[set] = None,
    ) -> WorkerResourceProfile:
        return WorkerResourceProfile(
            worker_id=worker.worker_id,
            endpoint_url=worker.endpoint_url,
            ip_address=worker.ip_address,
            cpu_cores_total=spec.cpu_cores_logical,
            cpu_cores_logical=spec.cpu_cores_logical,
            cpu_cores_physical=spec.cpu_cores_physical,
            cpu_freq_mhz=spec.cpu_freq_mhz,
            cpu_utilization_percent=10.0,
            ram_total_bytes=spec.ram_total_bytes,
            ram_available_bytes=spec.ram_available_bytes,
            gpu_available=spec.has_gpu,
            gpu_device_name=spec.gpu_device_name or ("Generic GPU" if spec.has_gpu else None),
            gpu_compute_capability=spec.gpu_compute_capability,
            vram_total_bytes=spec.vram_total_bytes,
            vram_available_bytes=spec.vram_available_bytes,
            active_workload_count=active_workload_count,
            max_concurrent_workloads=spec.max_concurrent_workloads,
            status=worker.status,
            local_cached_hashes=set(local_cached_hashes or set()),
            timestamp_utc=time.time(),
            can_execute_workloads=spec.can_execute_workloads,
        )

    worker.resource_monitor.get_profile = _get_profile  # type: ignore[method-assign]


async def _wait_for_http_ping(url: str, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    async with httpx.AsyncClient(timeout=2.0) as client:
        while time.monotonic() < deadline:
            try:
                resp = await client.get(f"{url.rstrip('/')}/api/v1/ping")
                if resp.status_code == 200:
                    return
            except Exception:
                pass
            await asyncio.sleep(0.05)
    raise TimeoutError(f"Server at {url} did not respond to /api/v1/ping within {timeout}s")


@asynccontextmanager
async def start_universal_cluster(
    worker_specs: Sequence[WorkerHardwareSpec],
    *,
    transport_mode: Literal["asgi", "tcp"] = "asgi",
    insecure_mode: bool = True,
    heartbeat_interval_seconds: float = 5.0,
    heartbeat_timeout_seconds: float = 15.0,
    eviction_interval_seconds: float = 5.0,
    artifact_gc_interval_seconds: float = 60.0,
    artifact_retention_seconds: Optional[float] = None,
    execution_poll_interval_seconds: float = 0.05,
    admin_token: str = "universal-admin-token",
    bootstrap_secret: str = "universal-bootstrap-secret",
    base_dir: Optional[Path] = None,
) -> AsyncIterator[UniversalCluster]:
    """Start an isolated N-worker AIDAR cluster in either ASGI or real TCP mode."""
    env_snapshot = os.environ.copy()
    owns_dir = base_dir is None
    root_dir = Path(base_dir) if base_dir is not None else Path(tempfile.mkdtemp(prefix="aidar_ucluster_"))
    root_dir.mkdir(parents=True, exist_ok=True)

    clients_to_close: List[httpx.AsyncClient] = []
    servers: List[Tuple[uvicorn.Server, asyncio.Task]] = []
    workers: Dict[str, DistributedWorker] = {}
    coordinator: Optional[CoordinatorService] = None
    transport: Optional[MultiHostASGITransport] = None

    try:
        os.environ["AIDAR_INSECURE_MODE"] = "1" if insecure_mode else "0"
        os.environ["AIDAR_ADMIN_TOKENS"] = admin_token
        os.environ["AIDAR_WORKER_BOOTSTRAP_SECRET"] = bootstrap_secret

        cred_store = CredentialStore(
            insecure_mode=insecure_mode,
            admin_tokens={admin_token},
            bootstrap_secret=bootstrap_secret,
        )

        coord_kwargs: Dict[str, Any] = {
            "coordinator_id": f"coord-{uuid.uuid4().hex[:8]}",
            "heartbeat_interval_seconds": heartbeat_interval_seconds,
            "heartbeat_timeout_seconds": heartbeat_timeout_seconds,
            "eviction_interval_seconds": eviction_interval_seconds,
            "artifact_gc_interval_seconds": artifact_gc_interval_seconds,
            "credential_store": cred_store,
        }
        if artifact_retention_seconds is not None:
            coord_kwargs["artifact_retention_seconds"] = artifact_retention_seconds

        coordinator = CoordinatorService(**coord_kwargs)
        coordinator.orchestrator.execution_poll_interval_seconds = max(
            0.05, float(execution_poll_interval_seconds)
        )

        if transport_mode == "tcp":
            ports = allocate_free_ports(1 + len(worker_specs))
            coord_port = ports[0]
            coord_url = f"http://127.0.0.1:{coord_port}"
            worker_ports = ports[1:]
        else:
            coord_url = "http://coord:80"
            transport = MultiHostASGITransport()
            transport.register_app("coord:80", coordinator.app)
            transport.register_app("coord", coordinator.app)
            worker_ports = [
                spec.port if spec.port is not None else (9100 + idx)
                for idx, spec in enumerate(worker_specs)
            ]
            orch_client = httpx.AsyncClient(transport=transport, timeout=60.0)
            coordinator.orchestrator.http_client = orch_client
            clients_to_close.append(orch_client)

        await coordinator.start()

        if transport_mode == "tcp":
            coord_cfg = uvicorn.Config(
                app=coordinator.app,
                host="127.0.0.1",
                port=int(coord_url.rsplit(":", 1)[1]),
                log_level="error",
            )
            coord_srv = uvicorn.Server(coord_cfg)
            coord_task = asyncio.create_task(coord_srv.serve())
            servers.append((coord_srv, coord_task))
            await _wait_for_http_ping(coord_url)

        asset_managers: Dict[str, AssetManager] = {}
        for idx, spec in enumerate(worker_specs):
            w_port = worker_ports[idx]
            w_dir = root_dir / f"worker_{idx}_{spec.worker_id}"
            cas = LocalCASAdapter(cas_dir=w_dir / "cas")
            asset_managers[spec.worker_id] = AssetManager(cas)

            w_ip = "127.0.0.1" if transport_mode == "tcp" else f"127.0.{(idx // 250) + 1}.{(idx % 250) + 1}"
            w_http: Optional[httpx.AsyncClient] = None
            if transport is not None:
                w_http = httpx.AsyncClient(
                    transport=transport,
                    base_url=coord_url,
                    timeout=60.0,
                )
                clients_to_close.append(w_http)

            dw = DistributedWorker(
                worker_id=spec.worker_id,
                cas_adapter=cas,
                ip_address=w_ip,
                port=w_port,
                coordinator_url=coord_url,
                capabilities=spec.capabilities or WorkerCapabilities(),
                heartbeat_interval_seconds=max(0.5, heartbeat_interval_seconds),
                http_client=w_http,
                can_execute_workloads=spec.can_execute_workloads,
                bootstrap_secret=bootstrap_secret,
                tags=dict(spec.tags),
            )
            _attach_synthetic_profile_monitor(dw, spec)

            if transport is not None:
                transport.register_app(f"{w_ip}:{w_port}", dw.server.app)
                transport.register_app(f"{spec.worker_id}:{w_port}", dw.server.app)
                transport.register_app(w_ip, dw.server.app)
            else:
                w_cfg = uvicorn.Config(
                    app=dw.server.app,
                    host="127.0.0.1",
                    port=w_port,
                    log_level="error",
                )
                w_srv = uvicorn.Server(w_cfg)
                w_task = asyncio.create_task(w_srv.serve())
                servers.append((w_srv, w_task))
                await _wait_for_http_ping(dw.endpoint_url)

            await dw.start()
            await dw.send_heartbeat()
            workers[spec.worker_id] = dw

        cluster = UniversalCluster(
            coordinator=coordinator,
            workers=workers,
            asset_managers=asset_managers,
            coordinator_url=coord_url,
            root_dir=root_dir,
            transport_mode=transport_mode,
            admin_token=admin_token,
            bootstrap_secret=bootstrap_secret,
            transport=transport,
            _clients=clients_to_close,
            _servers=servers,
        )
        yield cluster
    finally:
        for dw in workers.values():
            try:
                await dw.stop()
            except Exception:
                pass

        if coordinator is not None:
            try:
                await coordinator.stop()
            except Exception:
                pass

        for srv, task in servers:
            srv.should_exit = True
            try:
                await asyncio.wait_for(task, timeout=5.0)
            except Exception:
                task.cancel()
        if servers:
            await asyncio.sleep(0.1)

        for client in clients_to_close:
            try:
                await client.aclose()
            except Exception:
                pass
        if transport is not None:
            try:
                await transport.aclose()
            except Exception:
                pass

        os.environ.clear()
        os.environ.update(env_snapshot)
        if owns_dir:
            rmtree_force_readonly(root_dir)


# ---------------------------------------------------------------------------
# Windows-Safe Subprocess & Binary Discovery Helpers
# ---------------------------------------------------------------------------


def python_cmd_spec(code: str) -> List[str]:
    """Return a Windows-safe Python inline command (never Git-MSYS2 true/printf/sh)."""
    return [sys.executable, "-c", code]


def find_blender_executable() -> Optional[str]:
    """Locate Blender binary via resolve_executable_path with standard path fallback."""
    try:
        from aidars.distributed.runtime import resolve_executable_path

        resolved = resolve_executable_path("blender")
        if resolved and os.path.exists(resolved):
            return resolved
    except Exception:
        pass

    env_bin = os.environ.get("AIDAR_BLENDER_EXECUTABLE", "").strip()
    if env_bin and os.path.exists(env_bin):
        return env_bin
    found = shutil.which("blender")
    if found:
        return found
    if os.name == "nt":
        for cand in sorted(
            glob.glob(r"C:\Program Files\Blender Foundation\Blender*\blender.exe"),
            reverse=True,
        ):
            if os.path.exists(cand):
                return cand
    return None


def find_ffmpeg_executable() -> Optional[str]:
    """Locate FFmpeg binary via resolve_executable_path with standard path fallback."""
    try:
        from aidars.distributed.runtime import resolve_executable_path

        resolved = resolve_executable_path("ffmpeg")
        if resolved and os.path.exists(resolved):
            return resolved
    except Exception:
        pass

    env_bin = os.environ.get("AIDAR_FFMPEG_EXECUTABLE", "").strip()
    if env_bin and os.path.exists(env_bin):
        return env_bin
    found = shutil.which("ffmpeg")
    if found:
        return found
    if os.name == "nt":
        local_app = os.environ.get("LOCALAPPDATA", "")
        if local_app:
            matches = sorted(
                glob.glob(
                    os.path.join(
                        local_app, "Microsoft", "WinGet", "Packages", "Gyan.FFmpeg*", "**", "bin", "ffmpeg.exe"
                    ),
                    recursive=True,
                ),
                reverse=True,
            )
            if matches:
                return matches[0]
    return None


def find_ffprobe_executable() -> Optional[str]:
    """Locate ffprobe binary alongside ffmpeg or on PATH."""
    found = shutil.which("ffprobe")
    if found:
        return found
    ffmpeg_bin = find_ffmpeg_executable()
    if ffmpeg_bin:
        sibling = Path(ffmpeg_bin).with_name("ffprobe.exe" if os.name == "nt" else "ffprobe")
        if sibling.exists():
            return str(sibling)
    return None


def require_blender() -> str:
    exe = find_blender_executable()
    if not exe:
        pytest.skip("ENVIRONMENT-GATED: blender executable not installed on host")
    return exe


def require_ffmpeg() -> str:
    exe = find_ffmpeg_executable()
    if not exe:
        pytest.skip("ENVIRONMENT-GATED: ffmpeg executable not installed on host")
    return exe


def require_ffprobe() -> str:
    exe = find_ffprobe_executable()
    if not exe:
        pytest.skip("ENVIRONMENT-GATED: ffprobe executable not installed on host")
    return exe


# ---------------------------------------------------------------------------
# Synthetic Generators (Blender, FFmpeg, DaVinci .drp/.dra, PNG/RGBA, Ollama)
# ---------------------------------------------------------------------------


def make_rgba_png(path: Path, width: int, height: int, rgba: Tuple[int, int, int, int]) -> Path:
    """Create a deterministic solid-color RGBA PNG file via PIL/numpy."""
    path.parent.mkdir(parents=True, exist_ok=True)
    arr = np.zeros((height, width, 4), dtype=np.uint8)
    arr[:, :, 0] = rgba[0]
    arr[:, :, 1] = rgba[1]
    arr[:, :, 2] = rgba[2]
    arr[:, :, 3] = rgba[3]
    Image.fromarray(arr, mode="RGBA").save(path, format="PNG")
    return path


def load_rgba_array(path: Path) -> np.ndarray:
    """Load an image file as a uint8 RGBA numpy array of shape (H, W, 4)."""
    with Image.open(path) as img:
        return np.array(img.convert("RGBA"), dtype=np.uint8)


def create_minimal_blend(
    blender_exe: str,
    out_path: Path,
    *,
    frames: int = 1,
    width: int = 64,
    height: int = 64,
    samples: int = 8,
    collections: Optional[Sequence[str]] = None,
    add_fluid_domain: bool = False,
    missing_image_node: bool = False,
    external_texture_path: Optional[Path] = None,
    use_dof: bool = False,
    view_transform: Optional[str] = None,
    create_camera: bool = True,
    engine: str = "CYCLES",
) -> Path:
    """Create a valid minimal .blend scene using live Blender in --background mode."""
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_posix = out_path.resolve().as_posix()
    tex_posix = external_texture_path.resolve().as_posix() if external_texture_path else ""
    coll_list = list(collections or [])

    script = f"""
import bpy
bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene
scene.render.engine = {engine!r}
scene.render.resolution_x = {int(width)}
scene.render.resolution_y = {int(height)}
scene.render.resolution_percentage = 100
scene.frame_start = 1
scene.frame_end = {int(frames)}
if hasattr(scene, "cycles"):
    scene.cycles.device = "CPU"
    scene.cycles.samples = {int(samples)}

world = bpy.data.worlds.new("UniversalWorld")
scene.world = world
world.use_nodes = True
bg = world.node_tree.nodes.get("Background")
if bg:
    bg.inputs[0].default_value = (0.15, 0.25, 0.4, 1.0)
    bg.inputs[1].default_value = 1.0

if {bool(missing_image_node)!r}:
    tex_node = world.node_tree.nodes.new("ShaderNodeTexEnvironment")
    tex_node.name = "MissingEnvNode"
    if bg:
        world.node_tree.links.new(tex_node.outputs["Color"], bg.inputs["Color"])

if {tex_posix!r}:
    img = bpy.data.images.load({tex_posix!r})
    mat = bpy.data.materials.new("TexMat")
    mat.use_nodes = True
    bsdf = mat.node_tree.nodes.get("Principled BSDF")
    img_node = mat.node_tree.nodes.new("ShaderNodeTexImage")
    img_node.image = img
    if bsdf:
        mat.node_tree.links.new(img_node.outputs["Color"], bsdf.inputs["Base Color"])

light_data = bpy.data.lights.new("Sun", type="SUN")
light_data.energy = 3.0
light_obj = bpy.data.objects.new("Sun", light_data)
light_obj.location = (3.0, -3.0, 5.0)
scene.collection.objects.link(light_obj)

if {bool(create_camera)!r}:
    cam_data = bpy.data.cameras.new("MainCamera")
    cam_data.dof.use_dof = {bool(use_dof)!r}
    cam_obj = bpy.data.objects.new("MainCamera", cam_data)
    cam_obj.location = (0.0, -5.0, 1.5)
    cam_obj.rotation_euler = (1.35, 0.0, 0.0)
    scene.collection.objects.link(cam_obj)
    scene.camera = cam_obj

if {view_transform!r}:
    scene.view_settings.view_transform = {view_transform!r}

coll_names = {coll_list!r}
if coll_names:
    for idx, cname in enumerate(coll_names):
        c = bpy.data.collections.new(cname)
        scene.collection.children.link(c)
        bpy.ops.mesh.primitive_cube_add(size=1.2, location=((idx - 0.5) * 1.6, idx * 0.8, 0.0))
        obj = bpy.context.active_object
        obj.name = f"{{cname}}_Mesh"
        for existing_c in list(obj.users_collection):
            existing_c.objects.unlink(obj)
        c.objects.link(obj)
        mat = bpy.data.materials.new(f"{{cname}}_Mat")
        mat.use_nodes = True
        bsdf = mat.node_tree.nodes.get("Principled BSDF")
        if bsdf:
            color = (0.9, 0.2, 0.2, 1.0) if idx % 2 == 0 else (0.2, 0.7, 0.9, 1.0)
            bsdf.inputs["Base Color"].default_value = color
        obj.data.materials.append(mat)
else:
    bpy.ops.mesh.primitive_cube_add(size=1.8, location=(0.0, 0.0, 0.0))
    cube = bpy.context.active_object
    cube.name = "TargetCube"
    mat = bpy.data.materials.new("CubeMat")
    mat.use_nodes = True
    bsdf = mat.node_tree.nodes.get("Principled BSDF")
    if bsdf:
        bsdf.inputs["Base Color"].default_value = (0.85, 0.35, 0.15, 1.0)
    cube.data.materials.append(mat)
    if {tex_posix!r} and "TexMat" in bpy.data.materials:
        cube.data.materials[0] = bpy.data.materials["TexMat"]
    if {int(frames)!r} > 1:
        cube.rotation_euler = (0.0, 0.0, 0.0)
        cube.keyframe_insert(data_path="rotation_euler", frame=1)
        cube.rotation_euler = (0.0, 0.0, 1.57)
        cube.keyframe_insert(data_path="rotation_euler", frame={int(frames)})

if {bool(add_fluid_domain)!r}:
    bpy.ops.mesh.primitive_cube_add(size=2.5, location=(0.0, 0.0, 0.0))
    domain = bpy.context.active_object
    domain.name = "SmokeDomain"
    mod = domain.modifiers.new(name="Fluid", type="FLUID")
    mod.fluid_type = "DOMAIN"
    mod.domain_settings.domain_type = "GAS"
    mod.domain_settings.resolution_max = 16
    mod.domain_settings.cache_frame_start = 1
    mod.domain_settings.cache_frame_end = max(1, {int(frames)})
    mod.domain_settings.cache_data_format = "OPENVDB"
    bpy.ops.mesh.primitive_uv_sphere_add(radius=0.5, location=(0.0, 0.0, -0.4))
    emitter = bpy.context.active_object
    emitter.name = "SmokeEmitter"
    emod = emitter.modifiers.new(name="FluidFlow", type="FLUID")
    emod.fluid_type = "FLOW"
    emod.flow_settings.flow_type = "SMOKE"
    emod.flow_settings.flow_behavior = "INFLOW"

bpy.ops.wm.save_as_mainfile(filepath={out_posix!r})
"""
    script_path = out_path.with_suffix(".gen.py")
    script_path.write_text(script, encoding="utf-8")
    try:
        res = subprocess.run(
            [blender_exe, "-b", "--factory-startup", "-P", str(script_path)],
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        if res.returncode != 0 or not out_path.exists():
            raise RuntimeError(
                f"Failed to create synthetic .blend ({res.returncode}):\n"
                f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}"
            )
    finally:
        script_path.unlink(missing_ok=True)
    return out_path


def create_synthetic_video(
    ffmpeg_exe: str,
    out_path: Path,
    *,
    duration_sec: float = 4.0,
    fps: int = 24,
    size: str = "160x120",
) -> Path:
    """Create a deterministic testsrc MP4 video using live ffmpeg."""
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        ffmpeg_exe,
        "-y",
        "-f",
        "lavfi",
        "-i",
        f"testsrc=duration={duration_sec}:size={size}:rate={fps}",
        "-c:v",
        "libx264",
        "-pix_fmt",
        "yuv420p",
        str(out_path),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=60, check=False)
    if res.returncode != 0 or not out_path.exists():
        raise RuntimeError(
            f"ffmpeg synthetic video creation failed ({res.returncode}): {res.stderr}"
        )
    return out_path


def probe_video_duration(ffprobe_exe: str, video_path: Path) -> float:
    """Probe exact container/stream duration in seconds using ffprobe."""
    res = subprocess.run(
        [
            ffprobe_exe,
            "-v",
            "error",
            "-show_entries",
            "format=duration",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
            str(video_path),
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"ffprobe failed for {video_path}: {res.stderr}")
    return float(res.stdout.strip())


def create_synthetic_drp_xml(
    out_path: Path,
    media_paths: Sequence[Path],
    *,
    as_zip: bool = True,
) -> Path:
    """Create a DaVinci Resolve .drp project XML referencing external media_paths."""
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    clip_entries = "\n".join(
        f'    <MediaPoolClip DbId="clip-{idx}">\n'
        f'      <FilePath>{Path(p).resolve()}</FilePath>\n'
        f'      <Name>{Path(p).name}</Name>\n'
        f'    </MediaPoolClip>'
        for idx, p in enumerate(media_paths)
    )
    project_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<SM_Project DbId="proj-1">\n'
        '  <ProjectName>UniversalTestProject</ProjectName>\n'
        '  <MediaPool>\n'
        f'{clip_entries}\n'
        '  </MediaPool>\n'
        '</SM_Project>\n'
    )
    if as_zip:
        with zipfile.ZipFile(out_path, "w") as zf:
            zf.writestr("project.xml", project_xml)
    else:
        out_path.write_text(project_xml, encoding="utf-8")
    return out_path


def create_synthetic_dra_dir(
    out_dir: Path,
    media_paths: Optional[Sequence[Path]] = None,
    *,
    create_image_sequence: bool = False,
) -> Path:
    """Create a DaVinci Resolve .dra archive directory with copied media or PNG sequence."""
    out_dir = Path(out_dir)
    media_dir = out_dir / "MediaFiles"
    media_dir.mkdir(parents=True, exist_ok=True)
    if media_paths:
        for src in media_paths:
            shutil.copy2(src, media_dir / Path(src).name)
    if create_image_sequence:
        for idx in range(1, 4):
            make_rgba_png(media_dir / f"seq_{idx:04d}.png", 32, 32, (idx * 50, 120, 200, 255))
    return out_dir


class MockOllamaServer:
    """Local HTTP Ollama stub recording /api/tags, /api/chat, and /api/generate calls."""

    def __init__(self, models: Optional[Sequence[str]] = None) -> None:
        self.models = list(models or ["deepseek-r1:7b", "llama3:latest"])
        self.requests: List[Dict[str, Any]] = []
        self._lock = threading.Lock()
        self._server: Optional[ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    @property
    def url(self) -> str:
        if self._server is None:
            raise RuntimeError("MockOllamaServer not started")
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    def start(self) -> "MockOllamaServer":
        parent = self

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_GET(self) -> None:
                path = urlparse(self.path).path
                if path == "/api/tags":
                    with parent._lock:
                        parent.requests.append({"method": "GET", "path": path, "body": None})
                    payload = json.dumps({"models": [{"name": m} for m in parent.models]}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                    return
                self.send_response(404)
                self.end_headers()

            def do_POST(self) -> None:
                path = urlparse(self.path).path
                length = int(self.headers.get("Content-Length", "0") or 0)
                raw = self.rfile.read(length)
                body = json.loads(raw.decode("utf-8")) if raw else {}
                with parent._lock:
                    parent.requests.append({"method": "POST", "path": path, "body": body})

                if path == "/api/chat":
                    messages = body.get("messages", [])
                    user_msg = next((m.get("content", "") for m in messages if m.get("role") == "user"), "")
                    chunks = [
                        json.dumps({"message": {"role": "assistant", "content": f"mock-chat:{user_msg[:32]}"}, "done": False}),
                        json.dumps({"message": {"role": "assistant", "content": " [ok]"}, "done": True}),
                    ]
                elif path == "/api/generate":
                    prompt = body.get("prompt", "")
                    chunks = [
                        json.dumps({"response": f"mock-gen:{prompt[:32]}", "done": False}),
                        json.dumps({"response": " [ok]", "done": True}),
                    ]
                else:
                    self.send_response(404)
                    self.end_headers()
                    return

                payload = ("\n".join(chunks) + "\n").encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/x-ndjson")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=3.0)
            self._thread = None

    def __enter__(self) -> "MockOllamaServer":
        return self.start()

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.stop()
