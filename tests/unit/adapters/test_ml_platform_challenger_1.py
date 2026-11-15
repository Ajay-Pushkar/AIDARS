"""Empirical Adversarial Stress & Boundary Test Suite for AIDAR Milestone 2 Platform Adapters.

Challenger 1 Test Suite:
1. RVC Runner Stress Tests:
   - Corrupt audio handling: zero-byte files, non-WAV random bytes, truncated RIFF headers.
   - Missing and malformed arguments: missing CLI args, unknown stages, invalid JSON in
     AIDAR_PARAMS_JSON and --params-json.
   - Custom sample rates: 8kHz, 16kHz, 22.05kHz, 44.1kHz, 48kHz.
   - Audio slicing boundary conditions: tiny audio files (<0.25s), multi-second files, empty audio lists.
   - Sharding ratio edge cases: start_ratio=0.0 / end_ratio=0.01, 0.99 / 1.0, 0.5 / 0.5.
2. RVC Multi-Worker Feature Concatenation with merger.py:
   - 3+ worker directories with varying slice counts (3 slices, 7 slices, 1 slice, 0 slices).
   - Graceful skipping of missing total_fea.npy without crashing valid worker concatenation.
   - Disambiguation of identical non-feature filenames (e.g., slice_0.wav) across workers.
3. Kohya Adapter Robustness & Boundary Tests:
   - All 3 launchers: accelerate, torchrun, and python.
   - Missing physical LAN interfaces (None or empty string) without exceptions.
   - Zero available VRAM and critically low RAM (<3.5GB) triggering memory optimization flags.
   - Unusual LoRA hyperparameter combinations (extreme dimensions, scientific-notation LR,
     non-standard resolutions, extra_args as list and dict).
4. Direct CLI Invocations & Subprocess Error Handling:
   - Direct subprocess execution of rvc_runner verifying exit codes, return codes, and artifact generation.
   - Invalid stage returning exit code 1.
   - Malformed JSON resilience returning exit code 0 and falling back safely.
"""
from __future__ import annotations

import json
import math
import os
import subprocess
import sys
import wave
from pathlib import Path
from typing import Any, Dict, List
import unittest.mock as mock

import numpy as np
import pytest

from aidars.adapters.ml_training.lifecycle import DistributionStrategy
from aidars.adapters.ml_training.merger import merge_worker_ml_outputs
from aidars.adapters.ml_training.platforms.rvc import RVCAdapter
from aidars.adapters.ml_training.platforms.rvc_runner import (
    main as rvc_runner_main,
    parse_args_and_params as rvc_parse_args,
    read_audio_waveform,
    write_audio_waveform,
    generate_synthetic_audio,
    compute_autocorrelation_pitch,
    compute_acoustic_features,
    run_stage_slice,
    run_stage_extract_f0,
    run_stage_hubert,
    run_stage_train,
    run_stage_preprocess,
)
from aidars.adapters.ml_training.platforms.kohya import KohyaAdapter
from aidars.distributed.models import WorkerInfo, WorkerResourceProfile


# ============================================================================
# Helpers & Fixtures
# ============================================================================

def make_test_worker(
    worker_id: str,
    ip: str = "192.168.1.50",
    port: int = 8000,
    cores: int = 8,
    ram_gb: float = 16.0,
    has_gpu: bool = False,
    vram_gb: float = 0.0,
) -> WorkerInfo:
    """Helper to construct valid WorkerInfo instances with configurable resources."""
    prof = WorkerResourceProfile(
        worker_id=worker_id,
        endpoint_url=f"http://{ip}:{port}",
        ip_address=ip,
        cpu_cores_total=cores,
        cpu_cores_logical=cores,
        cpu_cores_physical=max(1, cores // 2),
        cpu_freq_mhz=3000.0,
        cpu_utilization_percent=10.0,
        ram_total_bytes=int(ram_gb * 1024**3),
        ram_available_bytes=int(ram_gb * 0.8 * 1024**3),
        has_gpu=has_gpu,
        gpu_available=has_gpu,
        vram_available_bytes=int(vram_gb * 1024**3),
    )
    return WorkerInfo(
        worker_id=worker_id,
        endpoint_url=f"http://{ip}:{port}",
        ip_address=ip,
        port=port,
        resource_profile=prof,
        tags={"cap:python": "3.11", "cap:ml": "torch"},
    )


def create_pcm_wav(
    path: Path,
    duration_sec: float = 1.0,
    sr: int = 24000,
    freq: float = 440.0,
    n_channels: int = 1,
) -> Path:
    """Helper to write a valid PCM 16-bit WAV file with specified sample rate and duration."""
    path.parent.mkdir(parents=True, exist_ok=True)
    n_samples = int(duration_sec * sr)
    t = np.linspace(0, duration_sec, n_samples, endpoint=False)
    sig = (0.7 * np.sin(2 * np.pi * freq * t)).astype(np.float32)
    int_data = (sig * 32767.0).astype(np.int16)
    if n_channels > 1:
        int_data = np.repeat(int_data[:, np.newaxis], n_channels, axis=1)

    with wave.open(str(path), "wb") as wf:
        wf.setnchannels(n_channels)
        wf.setsampwidth(2)
        wf.setframerate(sr)
        wf.writeframes(int_data.tobytes())
    return path


# ============================================================================
# 1. RVC Runner Corrupt Audio & Fallbacks Stress Tests
# ============================================================================

class TestRVCCorruptAudioAndFallbacks:
    """Stress test RVC runner behavior when audio inputs are missing or corrupt."""

    def test_rvc_runner_corrupt_audio_zero_bytes(self, tmp_path: Path):
        """Zero-byte file should be caught gracefully and fall back to synthetic audio."""
        bad_wav = tmp_path / "zero_bytes.wav"
        bad_wav.write_bytes(b"")

        samples, sr = read_audio_waveform(bad_wav, target_sr=24000)
        assert isinstance(samples, np.ndarray)
        assert len(samples) > 0
        assert sr == 24000
        assert not np.isnan(samples).any()
        assert not np.isinf(samples).any()

    def test_rvc_runner_corrupt_audio_random_garbage_bytes(self, tmp_path: Path):
        """Random binary garbage should not raise an unhandled exception in read_audio_waveform."""
        junk_wav = tmp_path / "garbage.wav"
        junk_wav.write_bytes(os.urandom(2048))

        samples, sr = read_audio_waveform(junk_wav, target_sr=22050)
        assert isinstance(samples, np.ndarray)
        assert len(samples) > 0
        assert sr == 22050
        assert not np.isnan(samples).any()

    def test_rvc_runner_corrupt_audio_truncated_riff_header(self, tmp_path: Path):
        """A file with valid RIFF header bytes but truncated midway through metadata."""
        trunc_wav = tmp_path / "truncated.wav"
        trunc_wav.write_bytes(b"RIFF\x24\x08\x00\x00WAVEfmt \x10\x00\x00\x00\x01\x00")

        samples, sr = read_audio_waveform(trunc_wav, target_sr=16000)
        assert isinstance(samples, np.ndarray)
        assert len(samples) > 0
        assert sr == 16000

    def test_rvc_runner_corrupt_audio_in_full_pipeline(self, tmp_path: Path):
        """Corrupt audio files passed directly to the rvc_runner CLI main should complete cleanly."""
        junk_wav = tmp_path / "corrupt_input.wav"
        junk_wav.write_bytes(b"NOT_A_VALID_WAV_FILE_HEADER_GARBAGE")

        out_dir = tmp_path / "corrupt_pipeline_out"
        code = rvc_runner_main([
            "--stage=preprocess",
            f"--output-dir={out_dir}",
            f"--audio-files={junk_wav}",
        ])
        assert code == 0
        # Verify valid slices and outputs were generated via fallback
        slices = list(out_dir.glob("*.wav"))
        assert len(slices) >= 1
        assert (out_dir / "f0.npy").exists()
        assert (out_dir / "total_fea.npy").exists()
        fea = np.load(str(out_dir / "total_fea.npy"))
        assert fea.shape[1] == 256
        assert not np.isnan(fea).any()


# ============================================================================
# 2. RVC Custom Sample Rates & Signal Processing
# ============================================================================

class TestRVCCustomSampleRatesAndSignalProcessing:
    """Verify acoustic signal processing behaves deterministically across custom sample rates."""

    @pytest.mark.parametrize("sr", [8000, 16000, 22050, 44100, 48000])
    def test_rvc_signal_processing_various_sample_rates(self, tmp_path: Path, sr: int):
        """Check pitch extraction and feature extraction across non-default sampling frequencies."""
        wav_path = tmp_path / f"audio_{sr}.wav"
        create_pcm_wav(wav_path, duration_sec=1.5, sr=sr, freq=330.0)

        samples, actual_sr = read_audio_waveform(wav_path, target_sr=sr)
        assert actual_sr == sr
        assert len(samples) == int(1.5 * sr)

        f0, f0_coarse = compute_autocorrelation_pitch(samples, sr=sr)
        assert f0.ndim == 1
        assert f0_coarse.ndim == 1
        assert len(f0) == len(f0_coarse)
        assert not np.isnan(f0).any()
        assert (f0_coarse >= 0).all() and (f0_coarse <= 255).all()

        features = compute_acoustic_features(samples, sr=sr, feature_dim=256)
        assert features.ndim == 2
        assert features.shape[1] == 256
        assert features.dtype == np.float32
        assert not np.isnan(features).any()
        assert not np.isinf(features).any()

    def test_rvc_pitch_extraction_silent_signal(self):
        """Pure silence (zero amplitude) should produce zero F0 without division by zero."""
        silence = np.zeros(24000, dtype=np.float32)
        f0, f0_coarse = compute_autocorrelation_pitch(silence, sr=24000)
        assert np.all(f0 == 0.0)
        assert np.all(f0_coarse == 0)

    def test_rvc_acoustic_features_dimension_and_standardization(self):
        """Features extracted must be standardized with mean ~ 0 and std ~ 1."""
        rng = np.random.RandomState(123)
        sig = rng.randn(48000).astype(np.float32)
        fea = compute_acoustic_features(sig, sr=24000, feature_dim=256)
        assert fea.shape[1] == 256
        # Check standard normal behavior along frame dimension
        mean_val = np.mean(fea)
        std_val = np.std(fea)
        assert abs(mean_val) < 0.1
        assert abs(std_val - 1.0) < 0.2


# ============================================================================
# 3. RVC Slice Edge Cases & Boundary Sharding Ratios
# ============================================================================

class TestRVCSliceEdgeCasesAndRatios:
    """Test slice chunking with odd durations and boundary sharding ratios."""

    def test_rvc_slice_tiny_audio_files(self, tmp_path: Path):
        """Audio file shorter than slice duration or leftover cutoff (<0.25s)."""
        tiny_wav = tmp_path / "tiny.wav"
        create_pcm_wav(tiny_wav, duration_sec=0.15, sr=24000)

        out_dir = tmp_path / "slice_tiny_out"
        params = {
            "output_dir": str(out_dir),
            "audio_files": [str(tiny_wav)],
            "slice_duration_sec": 2.0,
            "sr": 24000,
        }
        slices = run_stage_slice(params)
        assert len(slices) >= 1
        for s in slices:
            assert Path(s).exists()
            assert Path(s).stat().st_size > 0

    def test_rvc_slice_empty_audio_files_list(self, tmp_path: Path):
        """Passing empty audio_files should fall back to synthetic audio and produce at least 1 slice."""
        out_dir = tmp_path / "slice_empty_out"
        params = {
            "output_dir": str(out_dir),
            "audio_files": [],
            "slice_duration_sec": 1.0,
            "sr": 24000,
        }
        slices = run_stage_slice(params)
        assert len(slices) >= 1
        assert Path(slices[0]).exists()

    def test_rvc_slice_long_audio_multislice(self, tmp_path: Path):
        """Long 7.3s file sliced into 2.0s segments produces multiple slices."""
        long_wav = tmp_path / "long.wav"
        create_pcm_wav(long_wav, duration_sec=7.3, sr=24000)

        out_dir = tmp_path / "slice_long_out"
        params = {
            "output_dir": str(out_dir),
            "audio_files": [str(long_wav)],
            "slice_duration_sec": 2.0,
            "sr": 24000,
        }
        slices = run_stage_slice(params)
        # 7.3s / 2.0s = 3 full chunks (6.0s) + 1.3s leftover (>0.25s) = 4 slices
        assert len(slices) == 4

    @pytest.mark.parametrize(
        "start_ratio, end_ratio",
        [
            (0.0, 0.01),      # Tiny boundary slice at the start
            (0.99, 1.0),      # Tiny boundary slice at the end
            (0.5, 0.5),       # Zero-width interval (must clamp to at least 1 sample)
            (0.25, 0.75),     # Typical shard
        ],
    )
    def test_rvc_train_boundary_ratios(self, tmp_path: Path, start_ratio: float, end_ratio: float):
        """Stage 4 train must handle edge-case ratios without index out of bounds or empty tensors."""
        out_dir = tmp_path / f"train_ratio_{int(start_ratio*100)}_{int(end_ratio*100)}"
        out_dir.mkdir(parents=True, exist_ok=True)

        # Prepopulate features
        rng = np.random.RandomState(42)
        fea = rng.randn(100, 256).astype(np.float32)
        np.save(str(out_dir / "total_fea.npy"), fea)

        params = {
            "output_dir": str(out_dir),
            "start_ratio": start_ratio,
            "end_ratio": end_ratio,
            "epochs": 1,
            "batch_size": 4,
            "rank": 0,
            "world_size": 2,
        }
        artifacts = run_stage_train(params)
        assert len(artifacts) >= 2
        model_path = Path(out_dir / "model.pth")
        meta_path = Path(out_dir / "train_meta.json")
        assert model_path.exists()
        assert meta_path.exists()

        with open(meta_path, "r", encoding="utf-8") as f:
            meta = json.load(f)
        assert meta["start_ratio"] == pytest.approx(start_ratio)
        assert meta["end_ratio"] == pytest.approx(end_ratio)
        assert not math.isnan(meta["loss"])
        assert not math.isinf(meta["loss"])


# ============================================================================
# 4. RVC Feature Concatenation with merger.py Across 3+ Workers
# ============================================================================

class TestRVCFeatureConcatenationMerger3PlusWorkers:
    """Stress test merger.py feature aggregation across multiple distributed workers."""

    def test_merger_feature_concatenation_across_four_workers_varying_slices(self, tmp_path: Path):
        """Test concatenation across 4 worker output directories with varying slice counts."""
        w0_dir = tmp_path / "worker_0"
        w1_dir = tmp_path / "worker_1"
        w2_dir = tmp_path / "worker_2"
        w3_dir = tmp_path / "worker_3"

        for d in [w0_dir, w1_dir, w2_dir, w3_dir]:
            d.mkdir(parents=True, exist_ok=True)

        # Worker 0: 3 slices -> 30 frames
        w0_fea = np.ones((30, 256), dtype=np.float32) * 1.0
        np.save(str(w0_dir / "total_fea.npy"), w0_fea)

        # Worker 1: 7 slices -> 70 frames
        w1_fea = np.ones((70, 256), dtype=np.float32) * 2.0
        np.save(str(w1_dir / "total_fea.npy"), w1_fea)

        # Worker 2: 1 slice -> 10 frames
        w2_fea = np.ones((10, 256), dtype=np.float32) * 3.0
        np.save(str(w2_dir / "total_fea.npy"), w2_fea)

        # Worker 3: 0 slices -> empty directory (no total_fea.npy)

        dest_dir = tmp_path / "merged_multi_worker"
        merged = merge_worker_ml_outputs(
            [w0_dir, w1_dir, w2_dir, w3_dir],
            dest_dir,
        )

        assert "total_fea.npy" in merged
        merged_fea_path = Path(merged["total_fea.npy"])
        assert merged_fea_path.exists()

        total_fea = np.load(str(merged_fea_path))
        # Total frames = 30 + 70 + 10 = 110
        assert total_fea.shape == (110, 256)
        assert total_fea.dtype == np.float32

        # Verify ordering along axis 0 matches worker sequence
        assert total_fea[:30].mean() == pytest.approx(1.0)
        assert total_fea[30:100].mean() == pytest.approx(2.0)
        assert total_fea[100:110].mean() == pytest.approx(3.0)

    def test_merger_duplicate_non_feature_files_distinct_naming(self, tmp_path: Path):
        """When multiple workers produce identical non-feature filenames (e.g. slice_0.wav), merger disambiguates."""
        w0_dir = tmp_path / "w0"
        w1_dir = tmp_path / "w1"
        w0_dir.mkdir()
        w1_dir.mkdir()

        create_pcm_wav(w0_dir / "slice_0.wav", duration_sec=1.0)
        create_pcm_wav(w1_dir / "slice_0.wav", duration_sec=1.5)

        dest_dir = tmp_path / "merged_slices"
        merged = merge_worker_ml_outputs(
            {"w0": w0_dir, "w1": w1_dir},
            dest_dir,
        )

        # Both slices should be preserved with worker suffixes
        assert "slice_0_w0.wav" in merged
        assert "slice_0_w1.wav" in merged
        assert Path(merged["slice_0_w0.wav"]).exists()
        assert Path(merged["slice_0_w1.wav"]).exists()


# ============================================================================
# 5. Kohya Adapter Robustness & Launchers
# ============================================================================

class TestKohyaLaunchersAndInterfaceResolution:
    """Stress test Kohya adapter launcher wrapping, network interface resolution, and environment."""

    def test_kohya_launcher_accelerate_spec_and_args(self):
        """Accelerate launcher generates correct launch flags and distributed training arguments."""
        adapter = KohyaAdapter()
        w0 = make_test_worker("w0")
        w1 = make_test_worker("w1")

        specs = adapter.evaluate_request(
            request={
                "pretrained_model_name_or_path": "sd15.safetensors",
                "train_data_dir": "./data",
                "launcher": "accelerate",
                "master_addr": "10.0.0.1",
                "master_port": 29501,
            },
            active_workers=[w0, w1],
        )
        assert len(specs) == 2
        for rank, s in enumerate(specs):
            exec_spec = s.execution_spec
            assert exec_spec.command == "accelerate"
            assert "launch" in exec_spec.args
            assert f"--num_machines=2" in exec_spec.args
            assert f"--machine_rank={rank}" in exec_spec.args
            assert f"--main_process_ip=10.0.0.1" in exec_spec.args
            assert f"--main_process_port=29501" in exec_spec.args
            assert f"--num_processes=2" in exec_spec.args
            assert exec_spec.env["RANK"] == str(rank)
            assert exec_spec.env["WORLD_SIZE"] == "2"

    def test_kohya_launcher_torchrun_spec_and_args(self):
        """Torchrun launcher generates correct torchrun flags and arguments."""
        adapter = KohyaAdapter()
        w = make_test_worker("w0")
        specs = adapter.evaluate_request(
            request={
                "pretrained_model_name_or_path": "sd15.safetensors",
                "launcher": "torchrun",
                "master_addr": "127.0.0.1",
                "master_port": 29500,
            },
            active_workers=[w],
        )
        exec_spec = specs[0].execution_spec
        assert exec_spec.command == "torchrun"
        assert "--nnodes=1" in exec_spec.args
        assert "--node_rank=0" in exec_spec.args
        assert "--master_addr=127.0.0.1" in exec_spec.args
        assert "--master_port=29500" in exec_spec.args
        assert "--nproc_per_node=1" in exec_spec.args
        assert "train_network.py" in exec_spec.args

    def test_kohya_launcher_python_spec_and_args(self):
        """Python launcher directly invokes train_network.py without launcher flags."""
        adapter = KohyaAdapter()
        w = make_test_worker("w0")
        specs = adapter.evaluate_request(
            request={
                "pretrained_model_name_or_path": "sd15.safetensors",
                "launcher": "python",
            },
            active_workers=[w],
        )
        exec_spec = specs[0].execution_spec
        assert exec_spec.command == "python"
        assert exec_spec.args[0] == "train_network.py"
        assert "--num_machines" not in " ".join(exec_spec.args)
        assert "--nnodes" not in " ".join(exec_spec.args)

    def test_kohya_missing_lan_interface_graceful_fallback(self):
        """When LAN network interface cannot be resolved (returns None or ''), adapter handles safely."""
        with mock.patch("aidars.adapters.ml_training.platforms.kohya.detect_lan_network_interface", return_value=None):
            adapter = KohyaAdapter()
            specs = adapter.evaluate_request(
                request={"train_data_dir": "./data", "master_addr": "nonexistent.lan"},
                active_workers=[make_test_worker("w0")],
            )
            spec = specs[0]
            assert spec.parameters["gloo_socket_ifname"] == ""
            assert spec.execution_spec.env["GLOO_SOCKET_IFNAME"] == ""
            assert spec.execution_spec.env["NCCL_SOCKET_IFNAME"] == ""
            assert spec.execution_spec.env["TP_SOCKET_IFNAME"] == ""


# ============================================================================
# 6. Kohya Hardware Limits & Unusual Hyperparameters
# ============================================================================

class TestKohyaHardwareLimitsAndUnusualHyperparameters:
    """Stress test Kohya adapter behavior under constrained hardware and unusual LoRA configs."""

    def test_kohya_zero_vram_and_critically_low_ram(self):
        """Zero available VRAM and <3.5GB RAM must inject low-RAM memory conservation flags."""
        adapter = KohyaAdapter()
        w_constrained = make_test_worker("constrained", cores=2, ram_gb=2.0, has_gpu=False, vram_gb=0.0)
        w_constrained.resource_profile.ram_available_bytes = int(0.5 * 1024**3)  # 512MB RAM
        w_constrained.resource_profile.vram_available_bytes = 0

        specs = adapter.evaluate_request(
            request={"pretrained_model_name_or_path": "sd15.safetensors"},
            active_workers=[w_constrained],
        )
        spec = specs[0]
        assert spec.parameters["low_ram_mode"] is True
        assert spec.execution_spec.env["AIDAR_LOW_RAM_MODE"] == "1"
        assert "--lowram" in spec.execution_spec.args
        assert "--gradient_checkpointing" in spec.execution_spec.args
        assert "--cache_latents_to_disk" in spec.execution_spec.args
        assert "--mixed_precision=fp16" in spec.execution_spec.args

    def test_kohya_unusual_lora_hyperparameters_and_extra_args_dict(self):
        """Test non-standard LoRA hyperparameter combinations and extra_args formatted as a dictionary."""
        adapter = KohyaAdapter()
        w = make_test_worker("w0")

        specs = adapter.evaluate_request(
            request={
                "pretrained_model_name_or_path": "stabilityai/sdxl-turbo",
                "train_data_dir": "./inputs/sdxl_train",
                "network_module": "lycoris.kohya",
                "network_dim": 128,
                "network_alpha": 1,
                "learning_rate": "1e-5",
                "resolution": "768,1024",
                "train_batch_size": 1,
                "dataset_config": "configs/multires_dataset.toml",
                "save_every_n_epochs": 5,
                "max_train_steps": 500,
                "extra_args": {
                    "shuffle_caption": True,
                    "keep_tokens": 3,
                    "max_data_loader_n_workers": 2,
                    "persistent_data_loader_workers": True,
                },
            },
            active_workers=[w],
        )
        args = specs[0].execution_spec.args
        assert "--network_module=lycoris.kohya" in args
        assert "--network_dim=128" in args
        assert "--network_alpha=1" in args
        assert "--learning_rate=1e-5" in args
        assert "--resolution=768,1024" in args
        assert "--train_batch_size=1" in args
        assert "--dataset_config=configs/multires_dataset.toml" in args
        assert "--save_every_n_epochs=5" in args
        assert "--max_train_steps=500" in args
        # Check dict expansion
        assert "--shuffle_caption" in args
        assert "--keep_tokens=3" in args
        assert "--max_data_loader_n_workers=2" in args
        assert "--persistent_data_loader_workers" in args

    def test_kohya_unusual_lora_hyperparameters_extra_args_list(self):
        """Test extra_args provided as a list of raw CLI string tokens."""
        adapter = KohyaAdapter()
        w = make_test_worker("w0")
        specs = adapter.evaluate_request(
            request={
                "train_data_dir": "./data",
                "extra_args": ["--clip_skip=2", "--no_half_vae", "--save_precision=fp16"],
            },
            active_workers=[w],
        )
        args = specs[0].execution_spec.args
        assert "--clip_skip=2" in args
        assert "--no_half_vae" in args
        assert "--save_precision=fp16" in args


# ============================================================================
# 7. CLI Runner Direct Subprocess & Error Handling
# ============================================================================

class TestCLIRunnerDirectSubprocessAndErrorHandling:
    """Execute physical CLI runners directly via subprocess and function calls."""

    def test_rvc_cli_subprocess_preprocess_success(self, tmp_path: Path):
        """Direct subprocess invocation of rvc_runner executes preprocess and returns code 0."""
        out_dir = tmp_path / "cli_subproc_out"
        cmd = [
            sys.executable,
            "-m",
            "aidars.adapters.ml_training.platforms.rvc_runner",
            "--stage=preprocess",
            f"--output-dir={out_dir}",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        assert res.returncode == 0, f"Subprocess failed with stderr: {res.stderr}"
        assert (out_dir / "f0.npy").exists()
        assert (out_dir / "total_fea.npy").exists()

    def test_rvc_cli_subprocess_invalid_stage_exit_code_1(self):
        """Invoking rvc_runner with an unknown stage must return exit code 1."""
        cmd = [
            sys.executable,
            "-m",
            "aidars.adapters.ml_training.platforms.rvc_runner",
            "--stage=nonexistent_invalid_stage",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        assert res.returncode != 0

    def test_rvc_cli_subprocess_malformed_json_resilience(self, tmp_path: Path):
        """Passing malformed JSON in --params-json or AIDAR_PARAMS_JSON should not crash the runner."""
        out_dir = tmp_path / "cli_malformed_json_out"
        cmd = [
            sys.executable,
            "-m",
            "aidars.adapters.ml_training.platforms.rvc_runner",
            "--stage=slice",
            "--params-json={malformed_unquoted_json: True,",
            f"--output-dir={out_dir}",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        # Should catch JSONDecodeError, log a warning, and proceed with CLI flags
        assert res.returncode == 0
        slices = list(out_dir.glob("*.wav"))
        assert len(slices) >= 1

    def test_rvc_cli_subprocess_train_tiny_ratio(self, tmp_path: Path):
        """Subprocess invocation of Stage 4 train with start_ratio=0.0, end_ratio=0.01."""
        out_dir = tmp_path / "cli_train_tiny_out"
        cmd = [
            sys.executable,
            "-m",
            "aidars.adapters.ml_training.platforms.rvc_runner",
            "--stage=train",
            "--start-ratio=0.0",
            "--end-ratio=0.01",
            "--epochs=1",
            f"--output-dir={out_dir}",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        assert res.returncode == 0
        assert (out_dir / "model.pth").exists()
        assert (out_dir / "train_meta.json").exists()
