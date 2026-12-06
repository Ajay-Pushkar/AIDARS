import hashlib
import os
import shutil
import subprocess
import tempfile
import zipfile
from unittest.mock import patch

import pytest

from aidars.adapters.ffmpeg import (
    FFmpegAdapter,
    probe_video_duration,
    resolve_davinci_or_video_input,
    resolve_ffprobe_executable,
)
from aidars.adapters.ffmpeg.adapter import FFmpegAdapter as FFmpegAdapterFromSubmodule
from aidars.core.assets.manager import AssetManager
from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.distributed.models import (
    WorkerCapabilities,
    WorkerInfo,
    WorkerMetrics,
    WorkerResourceProfile,
    WorkerStatus,
)
from aidars.distributed.placement import compute_worker_throughput_score
from aidars.distributed.runtime import resolve_executable_path
from aidars.distributed.worker import DistributedWorker


def is_ffmpeg_installed():
    resolved = resolve_executable_path("ffmpeg")
    return bool(shutil.which(resolved) or os.path.isfile(resolved))


@pytest.fixture
def mock_video_file():
    fd, path = tempfile.mkstemp(suffix=".mp4")
    os.close(fd)
    ffmpeg_bin = resolve_executable_path("ffmpeg")
    if shutil.which(ffmpeg_bin) or os.path.isfile(ffmpeg_bin):
        subprocess.run(
            [ffmpeg_bin, "-y", "-f", "lavfi", "-i", "testsrc=duration=1:size=64x64:rate=5", "-pix_fmt", "yuv420p", "-c:v", "libx264", path],
            capture_output=True,
            check=False,
        )
    else:
        with open(path, "w") as f:
            f.write("mock_video_data")
    yield path
    if os.path.exists(path):
        os.remove(path)


@pytest.mark.asyncio
async def test_m19_8_ffmpeg_distributed_orchestration(mock_video_file):
    if not is_ffmpeg_installed():
        pytest.skip("ENVIRONMENT-GATED: ffmpeg not found")

    coord_cas_dir = tempfile.mkdtemp()
    coord_cas = LocalCASAdapter(coord_cas_dir)
    coord_asset_manager = AssetManager(coord_cas)

    adapter = FFmpegAdapter(asset_manager=coord_asset_manager)

    req = {
        "input_video_path": mock_video_file,
        "output_format": "mp4",
        "requires_gpu": False,
    }

    assert adapter.validate(req)
    specs = adapter.evaluate_request(req)
    assert len(specs) == 1
    spec = specs[0]
    spec.execution_spec = adapter.build_execution_spec(spec)

    # Worker setup
    worker_cas_dir = tempfile.mkdtemp()
    worker_cas = LocalCASAdapter(worker_cas_dir)

    # Simulate single_flight_sync
    for h in spec.input_asset_hashes:
        source_path = coord_cas.get_asset_path(h)
        worker_cas.store_file(source_path, expected_sha256=h)

    worker = DistributedWorker(
        coordinator_url="http://localhost:dummy",
        port=0,
        cas_adapter=worker_cas,
    )

    # Physical Execution Validation
    result = await worker.execute_workload(spec)

    assert result.success is True
    assert len(result.output_asset_hashes) == 1


def test_ffmpeg_reexports_match():
    assert FFmpegAdapter is FFmpegAdapterFromSubmodule


def test_resolve_drp_xml_external_media_and_bare_relative_path(tmp_path, monkeypatch):
    clips_dir = tmp_path / "media clips"
    clips_dir.mkdir()
    target_clip = clips_dir / "hero clip.mov"
    target_clip.write_bytes(b"fake-mov-data")

    missing_clip = tmp_path / "missing_first.mp4"
    file_uri = target_clip.resolve().as_uri()  # file:///... with %20 for space

    drp_path = tmp_path / "timeline.drp"
    with zipfile.ZipFile(drp_path, "w") as zf:
        zf.writestr("other.xml", "<Root><FilePath>nonexistent.mp4</FilePath></Root>")
        zf.writestr(
            "project.xml",
            (
                "<Project>"
                "<MediaPool>"
                f'<Clip Path="{missing_clip}" />'
                f'<MediaRef src="{file_uri}" />'
                "</MediaPool>"
                "</Project>"
            ),
        )

    assert os.path.normpath(resolve_davinci_or_video_input(str(drp_path))) == os.path.normpath(str(target_clip))

    # Also verify relative mixed-separator path and bare .drp filename via chdir
    rel_clip = tmp_path / "Media" / "sub" / "take 1.mp4"
    rel_clip.parent.mkdir(parents=True)
    rel_clip.write_bytes(b"fake-mp4")
    bare_drp = tmp_path / "bare.drp"
    with zipfile.ZipFile(bare_drp, "w") as zf:
        zf.writestr("project.xml", "<Project><FilePath>sub/take%201.mp4</FilePath></Project>")

    monkeypatch.chdir(tmp_path)
    assert os.path.normpath(resolve_davinci_or_video_input("bare.drp")) == os.path.normpath(str(rel_clip))

    # Also verify %20d (URL-encoded space before 'd') is decoded properly while %04d is preserved
    space_d_clip = tmp_path / "Media" / "take d.mp4"
    space_d_clip.write_bytes(b"fake-mp4-space-d")
    space_d_drp = tmp_path / "space_d.drp"
    with zipfile.ZipFile(space_d_drp, "w") as zf:
        zf.writestr("project.xml", "<Project><FilePath>take%20d.mp4</FilePath></Project>")
    assert os.path.normpath(resolve_davinci_or_video_input(str(space_d_drp))) == os.path.normpath(str(space_d_clip))


def test_resolve_drp_zip_slip_protection_and_embedded_fallback(tmp_path):
    drp_path = tmp_path / "embedded.drp"
    with zipfile.ZipFile(drp_path, "w") as zf:
        zf.writestr("../../outside_evil.mp4", b"evil")
        zf.writestr("/abs_evil.mp4", b"evil")
        zf.writestr("C:drive_evil.mp4", b"evil")
        zf.writestr("MediaFiles/safe_clip.mp4", b"safe-video-bytes")

    resolved = resolve_davinci_or_video_input(str(drp_path))
    expected_extract_root = os.path.realpath(tmp_path / "_drp_extracted")
    assert os.path.commonpath([expected_extract_root, os.path.realpath(resolved)]) == expected_extract_root
    assert os.path.isfile(resolved)
    assert resolved.endswith("safe_clip.mp4")
    assert not (tmp_path.parent / "outside_evil.mp4").exists()


def test_resolve_dra_clip_priority_image_sequences_and_nested_drp(tmp_path):
    # 1. Playable video clip beats still image even if still sorts earlier
    dra_video = tmp_path / "proj_video.dra"
    (dra_video / "Gallery").mkdir(parents=True)
    (dra_video / "MediaFiles").mkdir(parents=True)
    (dra_video / "Gallery" / "a_still.png").write_bytes(b"png")
    clip = dra_video / "MediaFiles" / "z_clip.mkv"
    clip.write_bytes(b"mkv")
    assert os.path.normpath(resolve_davinci_or_video_input(str(dra_video))) == os.path.normpath(str(clip))

    # 2. Multi-frame padded image sequence beats single still
    dra_seq = tmp_path / "proj_seq.dra"
    (dra_seq / "Frames").mkdir(parents=True)
    (dra_seq / "cover.png").write_bytes(b"still")
    for idx in range(1, 6):
        (dra_seq / "Frames" / f"render_{idx:04d}.png").write_bytes(f"frame-{idx}".encode())
    resolved_seq = resolve_davinci_or_video_input(str(dra_seq))
    assert resolved_seq.endswith(os.path.join("Frames", "render_%04d.png"))

    # 3. Unpadded variable-width image sequence uses %d
    dra_unpadded = tmp_path / "proj_unpadded.dra"
    dra_unpadded.mkdir()
    for idx in range(1, 11):
        (dra_unpadded / f"shot_{idx}.png").write_bytes(b"f")
    assert resolve_davinci_or_video_input(str(dra_unpadded)).endswith("shot_%d.png")

    # 4. Nested .drp inside .dra resolves external media over single still
    dra_nested = tmp_path / "proj_nested.dra"
    dra_nested.mkdir()
    (dra_nested / "thumb.png").write_bytes(b"still")
    ext_mov = tmp_path / "external_master.mov"
    ext_mov.write_bytes(b"mov")
    with zipfile.ZipFile(dra_nested / "project.drp", "w") as zf:
        zf.writestr("project.xml", f"<Project><SourcePath>{ext_mov}</SourcePath></Project>")
    assert os.path.normpath(resolve_davinci_or_video_input(str(dra_nested))) == os.path.normpath(str(ext_mov))


def test_resolve_ffprobe_executable_env_and_sibling(tmp_path, monkeypatch):
    fake_dir = tmp_path / "ffmpeg_bin"
    fake_dir.mkdir()
    fake_ffmpeg = fake_dir / ("ffmpeg.exe" if os.name == "nt" else "ffmpeg")
    fake_ffprobe = fake_dir / ("ffprobe.exe" if os.name == "nt" else "ffprobe")
    fake_ffmpeg.write_bytes(b"")
    fake_ffprobe.write_bytes(b"")

    monkeypatch.delenv("AIDAR_FFPROBE_EXECUTABLE", raising=False)
    monkeypatch.setattr(shutil, "which", lambda _name: None)
    assert os.path.normpath(resolve_ffprobe_executable(str(fake_ffmpeg)) or "") == os.path.normpath(str(fake_ffprobe))

    override_probe = tmp_path / "custom_ffprobe.exe"
    override_probe.write_bytes(b"")
    monkeypatch.setenv("AIDAR_FFPROBE_EXECUTABLE", str(override_probe))
    assert os.path.normpath(resolve_ffprobe_executable() or "") == os.path.normpath(str(override_probe))


def test_probe_video_duration_fallbacks_and_explicit_bypass(tmp_path):
    seq_dir = tmp_path / "seq_probe.dra"
    seq_dir.mkdir()
    for i in range(1, 13):
        (seq_dir / f"frame_{i:04d}.png").write_bytes(b"png")

    adapter = FFmpegAdapter()

    # Explicit duration bypasses ffprobe completely
    with patch("aidars.adapters.video_rendering.adapter.probe_video_duration") as mock_probe:
        specs = adapter.evaluate_request({
            "input_video_path": str(seq_dir),
            "duration": 2.5,
            "worker_count": 2,
        })
        mock_probe.assert_not_called()
        assert len(specs) == 2
        assert round(sum(s.parameters["duration"] for s in specs), 3) == 2.5

    # Omitted duration + unavailable ffprobe falls back to frame_count / framerate for image sequences
    with patch("aidars.adapters.video_rendering.adapter.resolve_ffprobe_executable", return_value=None):
        specs_seq = adapter.evaluate_request({
            "input_video_path": str(seq_dir),
            "framerate": 24.0,
            "worker_count": 2,
        })
        assert round(sum(s.parameters["duration"] for s in specs_seq), 3) == 0.5

    # Stream duration fallback when format=duration returns N/A
    class _FakeProc:
        def __init__(self, returncode, stdout):
            self.returncode = returncode
            self.stdout = stdout

    with (
        patch("aidars.adapters.video_rendering.adapter.resolve_ffprobe_executable", return_value="ffprobe"),
        patch(
            "aidars.adapters.video_rendering.adapter.subprocess.run",
            side_effect=[_FakeProc(0, "N/A\n"), _FakeProc(0, "12.500\n")],
        ),
    ):
        assert probe_video_duration("dummy.mp4") == 12.5

    # Timeout fallback returns None -> evaluate_request falls back to 60.0
    with (
        patch("aidars.adapters.video_rendering.adapter.resolve_ffprobe_executable", return_value="ffprobe"),
        patch(
            "aidars.adapters.video_rendering.adapter.subprocess.run",
            side_effect=subprocess.TimeoutExpired(cmd=["ffprobe"], timeout=10.0),
        ),
    ):
        assert probe_video_duration("dummy.mp4") is None
        specs_fb = adapter.evaluate_request({
            "input_video_path": str(tmp_path / "missing.mp4"),
            "worker_count": 2,
        })
        assert round(sum(s.parameters["duration"] for s in specs_fb), 3) == 60.0


def test_ffmpeg_proportional_n_worker_split_filtering_and_drift_clamp(tmp_path):
    video = tmp_path / "sample.mp4"
    video.write_bytes(b"video-bytes")

    w_fast = WorkerResourceProfile(
        worker_id="node-fast",
        endpoint_url="http://127.0.0.1:9001",
        ip_address="127.0.0.1",
        cpu_cores_total=16,
        cpu_cores_logical=16,
        cpu_cores_physical=8,
        cpu_freq_mhz=4200.0,
        cpu_utilization_percent=10.0,
        ram_total_bytes=32 * 1024**3,
        ram_available_bytes=24 * 1024**3,
        gpu_available=True,
        vram_total_bytes=12 * 1024**3,
        vram_available_bytes=10 * 1024**3,
    )
    w_mid = WorkerInfo(
        worker_id="node-mid",
        endpoint_url="http://127.0.0.1:9002",
        ip_address="127.0.0.1",
        port=9002,
        capacity_bytes=50 * 1024**3,
        status=WorkerStatus.ACTIVE,
        capabilities=WorkerCapabilities(gpu_available=False),
        resource_profile=WorkerResourceProfile(
            worker_id="node-mid",
            endpoint_url="http://127.0.0.1:9002",
            ip_address="127.0.0.1",
            cpu_cores_total=8,
            cpu_cores_logical=8,
            cpu_cores_physical=4,
            cpu_freq_mhz=3200.0,
            cpu_utilization_percent=10.0,
            ram_total_bytes=16 * 1024**3,
            ram_available_bytes=10 * 1024**3,
            gpu_available=False,
        ),
    )
    w_low = WorkerResourceProfile(
        worker_id="node-low",
        endpoint_url="http://127.0.0.1:9003",
        ip_address="127.0.0.1",
        cpu_cores_total=4,
        cpu_cores_logical=4,
        cpu_cores_physical=2,
        cpu_freq_mhz=2400.0,
        cpu_utilization_percent=10.0,
        ram_total_bytes=4 * 1024**3,
        ram_available_bytes=2 * 1024**3,
        gpu_available=False,
    )
    w_offline = WorkerInfo(
        worker_id="node-offline",
        endpoint_url="http://127.0.0.1:9004",
        ip_address="127.0.0.1",
        port=9004,
        capacity_bytes=50 * 1024**3,
        status=WorkerStatus.OFFLINE,
    )
    w_draining = WorkerInfo(
        worker_id="node-draining",
        endpoint_url="http://127.0.0.1:9005",
        ip_address="127.0.0.1",
        port=9005,
        capacity_bytes=50 * 1024**3,
        status=WorkerStatus.DRAINING,
    )
    w_no_cap = WorkerInfo(
        worker_id="node-nocap",
        endpoint_url="http://127.0.0.1:9006",
        ip_address="127.0.0.1",
        port=9006,
        capacity_bytes=50 * 1024**3,
        status=WorkerStatus.ACTIVE,
        tags={"cap:ffmpeg": "false"},
    )
    w_disabled = WorkerResourceProfile(
        worker_id="node-disabled",
        endpoint_url="http://127.0.0.1:9007",
        ip_address="127.0.0.1",
        cpu_cores_total=4,
        cpu_utilization_percent=10.0,
        ram_total_bytes=8 * 1024**3,
        ram_available_bytes=4 * 1024**3,
        can_execute_workloads=False,
    )

    adapter = FFmpegAdapter()
    specs = adapter.evaluate_request(
        {
            "input_video_path": str(video),
            "duration": 10.0,
            "requires_gpu": False,
        },
        active_workers=[w_fast, w_mid, w_low, w_offline, w_draining, w_no_cap, w_disabled],
    )

    # Only the 3 eligible workers participate
    assert len(specs) == 3
    durs = [s.parameters["duration"] for s in specs]
    starts = [s.parameters["start_time"] for s in specs]

    assert durs[0] > durs[1] > durs[2]
    assert round(sum(durs), 3) == 10.0
    assert starts[0] == 0.0
    assert round(starts[0] + durs[0], 3) == starts[1]
    assert round(starts[1] + durs[1], 3) == starts[2]
    assert round(starts[2] + durs[2], 3) == 10.0

    # Verify proportional match to compute_worker_throughput_score
    scores = [
        compute_worker_throughput_score(w_fast, requires_gpu=False),
        compute_worker_throughput_score(w_mid.resource_profile, requires_gpu=False),
        compute_worker_throughput_score(w_low, requires_gpu=False),
    ]
    total_score = sum(scores)
    for dur, s in zip(durs, scores):
        assert abs(dur - 10.0 * (s / total_score)) < 0.02

    for spec in specs:
        assert spec.estimated_duration_seconds == max(0.1, float(spec.parameters["duration"]) * 0.5)
        assert "ffmpeg_command" in spec.parameters
        assert spec.execution_spec is not None
        assert f"inputs/{hashlib.sha256(b'video-bytes').hexdigest()}" in spec.execution_spec.args

    # WorkerInfo with resource_profile=None passed via request["active_workers"] does not crash
    w_bare_a = WorkerInfo(
        worker_id="node-bare-a",
        endpoint_url="http://127.0.0.1:9010",
        ip_address="127.0.0.1",
        port=9010,
        capacity_bytes=16 * 1024**3,
        status=WorkerStatus.ACTIVE,
    )
    w_bare_b = WorkerInfo(
        worker_id="node-bare-b",
        endpoint_url="http://127.0.0.1:9011",
        ip_address="127.0.0.1",
        port=9011,
        capacity_bytes=16 * 1024**3,
        status=WorkerStatus.ACTIVE,
    )
    bare_specs = adapter.evaluate_request({
        "input_video_path": str(video),
        "duration": 6.0,
        "active_workers": [w_bare_a, w_bare_b],
    })
    assert len(bare_specs) == 2
    assert round(sum(s.parameters["duration"] for s in bare_specs), 3) == 6.0


def test_ffmpeg_image_sequence_execution_and_live_probe(tmp_path):
    if not is_ffmpeg_installed() or not resolve_ffprobe_executable():
        pytest.skip("ENVIRONMENT-GATED: ffmpeg/ffprobe not found")

    ffmpeg_bin = resolve_executable_path("ffmpeg")
    # 1. Live ffprobe auto-probing on a real 2.0s video without explicit duration
    live_mp4 = tmp_path / "live_2s.mp4"
    proc = subprocess.run(
        [
            ffmpeg_bin,
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=2:size=64x64:rate=10",
            "-pix_fmt",
            "yuv420p",
            "-c:v",
            "libx264",
            str(live_mp4),
        ],
        capture_output=True,
        check=False,
    )
    assert proc.returncode == 0

    adapter = FFmpegAdapter()
    probed_specs = adapter.evaluate_request({
        "input_video_path": str(live_mp4),
        "worker_count": 2,
    })
    assert len(probed_specs) == 2
    assert abs(sum(s.parameters["duration"] for s in probed_specs) - 2.0) < 0.1

    # 2. Real PNG image sequence inside a .dra archive
    dra_dir = tmp_path / "render_seq.dra"
    dra_dir.mkdir()
    gen_proc = subprocess.run(
        [
            ffmpeg_bin,
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=0.25:size=64x64:rate=24",
            str(dra_dir / "frame_%04d.png"),
        ],
        capture_output=True,
        check=False,
    )
    assert gen_proc.returncode == 0

    seq_specs = adapter.evaluate_request({
        "input_video_path": str(dra_dir),
        "framerate": 24,
        "resolution": "64x64",
    })
    assert len(seq_specs) == 1
    seq_spec = seq_specs[0]
    assert seq_spec.parameters["is_image_sequence"] is True
    assert seq_spec.parameters["frame_count"] == 6
    assert len(seq_spec.input_asset_hashes) == 6
    assert "-f" in seq_spec.execution_spec.args
    assert "image2" in seq_spec.execution_spec.args
    assert "-framerate" in seq_spec.execution_spec.args
    assert "-start_number" in seq_spec.execution_spec.args
    assert "-f image2" in seq_spec.parameters["ffmpeg_command"]

    # Execute the generated image2 command in a sandbox directory
    run_dir = tmp_path / "run_out"
    (run_dir / "outputs").mkdir(parents=True)
    exec_proc = subprocess.run(
        [ffmpeg_bin, *seq_spec.execution_spec.args],
        cwd=str(run_dir),
        capture_output=True,
        text=True,
        check=False,
    )
    assert exec_proc.returncode == 0, exec_proc.stderr
    assert (run_dir / "outputs" / f"output_{seq_spec.workload_id}.mp4").exists()


def test_normalize_media_candidate_path_preserves_printf_in_file_uri_and_multidigit(tmp_path):
    from aidars.adapters.video_rendering.adapter import _normalize_media_candidate_path

    # BUG-1: file:/// URI preserves %04d while decoding %20 -> space
    uri_norm = _normalize_media_candidate_path("file:///C:/my%20dir/render_%04d.png")
    assert "%04d" in uri_norm
    assert "my dir" in uri_norm
    assert "\x04" not in uri_norm

    # BUG-2: multi-digit unpadded printf token %12d is preserved while %20d decodes to " d"
    norm_12d = _normalize_media_candidate_path("Media/shot%20_%12d.png")
    assert "%12d" in norm_12d
    assert "shot _%12d.png" in norm_12d.replace("\\", "/")
    assert "\x12" not in norm_12d

    norm_20d = _normalize_media_candidate_path("Media/take%20d.mp4")
    assert norm_20d.replace("\\", "/") == "Media/take d.mp4"

    norm_04d = _normalize_media_candidate_path("render_%04d.png")
    assert norm_04d == "render_%04d.png"

    # End-to-end .drp XML with file:/// URI pointing to %04d image sequence
    seq_dir = tmp_path / "my dir"
    seq_dir.mkdir()
    for idx in range(1, 4):
        (seq_dir / f"render_{idx:04d}.png").write_bytes(b"png")
    seq_uri = f"{seq_dir.resolve().as_uri()}/render_%04d.png"
    drp_path = tmp_path / "uri_seq.drp"
    with zipfile.ZipFile(drp_path, "w") as zf:
        zf.writestr("project.xml", f'<Project><MediaRef src="{seq_uri}" /></Project>')
    resolved = resolve_davinci_or_video_input(str(drp_path))
    assert resolved.endswith(os.path.join("my dir", "render_%04d.png"))


def test_ffmpeg_tiny_duration_caps_chunks_and_conserves_sum(tmp_path):
    # BUG-3: total_duration < N * 0.001 (e.g. 0.005s across N=10 heterogeneous workers)
    video = tmp_path / "tiny.mp4"
    video.write_bytes(b"tiny")

    workers = [
        WorkerResourceProfile(
            worker_id=f"w-{idx}",
            endpoint_url=f"http://127.0.0.1:{9200 + idx}",
            ip_address="127.0.0.1",
            cpu_cores_total=4 + (idx % 4) * 4,
            cpu_cores_logical=4 + (idx % 4) * 4,
            cpu_utilization_percent=5.0,
            ram_total_bytes=8 * 1024**3,
            ram_available_bytes=4 * 1024**3,
            gpu_available=(idx % 2 == 0),
            vram_total_bytes=4 * 1024**3 if idx % 2 == 0 else 0,
            vram_available_bytes=3 * 1024**3 if idx % 2 == 0 else 0,
        )
        for idx in range(10)
    ]

    adapter = FFmpegAdapter()
    specs = adapter.evaluate_request(
        {"input_video_path": str(video), "duration": 0.005},
        active_workers=workers,
    )
    durs = [s.parameters["duration"] for s in specs]
    starts = [s.parameters["start_time"] for s in specs]
    assert 1 <= len(specs) <= 5
    assert abs(sum(durs) - 0.005) <= 1e-3
    assert all(d >= 0.001 for d in durs)
    assert all(st < 0.005 for st in starts)

    # Sub-millisecond duration (0.0005s across N=10) caps to 1 chunk cleanly
    sub_ms_specs = adapter.evaluate_request(
        {"input_video_path": str(video), "total_duration": 0.0005},
        active_workers=workers,
    )
    assert len(sub_ms_specs) == 1
    assert abs(sub_ms_specs[0].parameters["duration"] - 0.0005) <= 1e-3


def test_resolve_dra_zero_padded_mixed_width_sequence_and_live_ffmpeg(tmp_path):
    # BUG-4: zero-padded mixed-width (frame_01.png, frame_02.png, ..., frame_100.png) -> %02d
    dra_zmix = tmp_path / "zmix.dra"
    dra_zmix.mkdir()
    (dra_zmix / "frame_01.png").write_bytes(b"f1")
    (dra_zmix / "frame_02.png").write_bytes(b"f2")
    (dra_zmix / "frame_100.png").write_bytes(b"f100")
    resolved = resolve_davinci_or_video_input(str(dra_zmix))
    assert resolved.endswith("frame_%02d.png")

    # Unpadded variable-width still uses %d
    dra_unpadded = tmp_path / "unpadded_mix.dra"
    dra_unpadded.mkdir()
    for idx in range(1, 12):
        (dra_unpadded / f"shot_{idx}.png").write_bytes(b"f")
    assert resolve_davinci_or_video_input(str(dra_unpadded)).endswith("shot_%d.png")

    if not is_ffmpeg_installed():
        return

    # Live ffmpeg test with real PNGs crossing 99 -> 100 boundary (098, 099, 100 or 98, 99, 100)
    # Use 01..100 or 99..101? Test 01, 02, ..., 100 with a real 100-frame tiny 16x16 sequence or copy 1 frame
    ffmpeg_bin = resolve_executable_path("ffmpeg")
    dra_live = tmp_path / "live_zmix.dra"
    dra_live.mkdir()
    seed_png = dra_live / "frame_01.png"
    gen = subprocess.run(
        [
            ffmpeg_bin,
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=blue:s=32x32:d=0.1",
            "-frames:v",
            "1",
            str(seed_png),
        ],
        capture_output=True,
        check=False,
    )
    assert gen.returncode == 0
    seed_bytes = seed_png.read_bytes()
    for idx in range(2, 101):
        fname = f"frame_{idx:02d}.png" if idx < 100 else f"frame_{idx}.png"
        (dra_live / fname).write_bytes(seed_bytes)

    live_pattern = resolve_davinci_or_video_input(str(dra_live))
    assert live_pattern.endswith("frame_%02d.png")
    out_mp4 = tmp_path / "zmix_out.mp4"
    enc = subprocess.run(
        [
            ffmpeg_bin,
            "-y",
            "-f",
            "image2",
            "-framerate",
            "25",
            "-start_number",
            "1",
            "-i",
            live_pattern,
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            str(out_mp4),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert enc.returncode == 0, enc.stderr
    assert out_mp4.is_file() and out_mp4.stat().st_size > 0


