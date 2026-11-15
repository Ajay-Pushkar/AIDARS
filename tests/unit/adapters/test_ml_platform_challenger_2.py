"""Adversarial stress and boundary tests for ML Platform Adapters and CLI Runners.

Challenger 2 suite for Milestone 2:
- ComfyUI runner extreme seed counts (50 seeds, 0 seeds boundary)
- ComfyUI invalid workflow DAGs (missing KSampler, cyclic inputs, malformed graphs)
- ComfyUI throughput reporting, summary JSON, and image validity (PIL & minimal PNG fallback)
- Voicebox Stage 1 (prep): 4-worker distributed execution and seamless total_fea.npy merger
- Voicebox Stage 2 (acoustic_train): Anti-Blind Averaging weight deltas W_i - W^(r-1) and NaN/Inf rejection
- Voicebox Stage 3 (vocoder): 24kHz mono PCM WAV standard format and header conformance
- Parameter overrides: AIDAR_PARAMS_JSON environment variable vs CLI explicit arguments
- Clean execution under -W error
"""
from __future__ import annotations

import json
import os
import struct
import sys
import tempfile
import time
import wave
from pathlib import Path
from typing import Any, Dict, List

import numpy as np
import pytest

from aidars.adapters.ml_training.lifecycle import DistributionStrategy
from aidars.adapters.ml_training.merger import merge_worker_ml_outputs
from aidars.adapters.ml_training.platforms.comfyui import ComfyUIAdapter
from aidars.adapters.ml_training.platforms.comfyui_runner import (
    main as comfyui_runner_main,
    parse_comfyui_graph,
    load_parameters as comfyui_load_parameters,
    _write_minimal_png,
)
from aidars.adapters.ml_training.platforms.voicebox import VoiceboxAdapter
from aidars.adapters.ml_training.platforms.voicebox_runner import (
    main as voicebox_runner_main,
    load_parameters as voicebox_load_parameters,
)
from aidars.distributed.models import WorkerInfo, WorkerResourceProfile


def make_challenger_worker(worker_id: str, throughput: float = 4.0) -> WorkerInfo:
    """Helper to construct worker info with custom throughput profile."""
    prof = WorkerResourceProfile(
        worker_id=worker_id,
        endpoint_url=f"http://192.168.1.100:8000",
        ip_address="192.168.1.100",
        cpu_cores_total=8,
        cpu_cores_logical=8,
        cpu_cores_physical=4,
        cpu_freq_mhz=3000.0,
        cpu_utilization_percent=20.0,
        ram_total_bytes=int(16 * 1024**3),
        ram_available_bytes=int(12 * 1024**3),
        has_gpu=False,
        gpu_available=False,
    )
    return WorkerInfo(
        worker_id=worker_id,
        endpoint_url=f"http://192.168.1.100:8000",
        ip_address="192.168.1.100",
        port=8000,
        resource_profile=prof,
    )


# ============================================================================
# Suite 1: ComfyUI Adversarial Stress & Boundary Tests
# ============================================================================

def test_comfyui_runner_extreme_seed_count_50_seeds(tmp_path, monkeypatch):
    """Stress-test ComfyUI runner with 50 seeds, verifying throughput and image validities."""
    monkeypatch.delenv("AIDAR_PARAMS_JSON", raising=False)
    out_dir = tmp_path / "comfy_50_seeds"
    seeds = list(range(100, 150))
    seeds_str = ",".join(str(s) for s in seeds)

    exit_code = comfyui_runner_main([
        f"--seeds={seeds_str}",
        f"--output-dir={out_dir}",
        "--prefix=stress50",
        "--width=64",
        "--height=64",
    ])
    assert exit_code == 0

    # Verify summary JSON
    summary_path = out_dir / "generation_summary.json"
    assert summary_path.exists()
    with open(summary_path, "r", encoding="utf-8") as f:
        summary = json.load(f)

    assert summary["execution_paradigm"] == "TASK_PARALLEL"
    assert summary["batch_count"] == 50
    assert summary["generated_count"] == 50
    assert summary["throughput_images_per_sec"] > 0.0
    assert summary["status"] == "SUCCESS"
    assert len(summary["output_files"]) == 50

    # Verify every single generated PNG image has valid 8-byte PNG header and non-zero size
    png_magic = b"\x89PNG\r\n\x1a\n"
    for s in seeds:
        img_file = out_dir / f"stress50_seed_{s}.png"
        assert img_file.exists(), f"Missing expected output for seed {s}"
        assert img_file.stat().st_size > 64, f"Image file suspiciously small for seed {s}"
        with open(img_file, "rb") as f:
            header = f.read(8)
            assert header == png_magic, f"Invalid PNG magic bytes in {img_file}"


def test_comfyui_runner_extreme_seed_count_zero_seeds_boundary(tmp_path, monkeypatch):
    """Test ComfyUI runner boundary behavior with empty/zero seeds."""
    monkeypatch.delenv("AIDAR_PARAMS_JSON", raising=False)
    out_dir = tmp_path / "comfy_zero_seeds"

    # Passing empty seeds and zero batch-count safely defaults to 1 baseline image (seed 0)
    exit_code = comfyui_runner_main([
        "--seeds=",
        "--batch-count=0",
        f"--output-dir={out_dir}",
        "--prefix=zero_boundary",
    ])
    assert exit_code == 0

    summary_path = out_dir / "generation_summary.json"
    assert summary_path.exists()
    with open(summary_path, "r", encoding="utf-8") as f:
        summary = json.load(f)

    assert summary["status"] == "SUCCESS"
    assert summary["generated_count"] >= 1
    assert (out_dir / "zero_boundary_seed_0.png").exists()


def test_comfyui_runner_invalid_dag_missing_ksampler(tmp_path, monkeypatch):
    """Test ComfyUI runner with invalid workflow DAG lacking a KSampler node."""
    monkeypatch.delenv("AIDAR_PARAMS_JSON", raising=False)
    out_dir = tmp_path / "comfy_no_ksampler"

    # Workflow has prompts, dimensions, checkpoint, and save node, but NO KSampler
    dag_missing_ksampler = {
        "1": {"class_type": "CLIPTextEncode", "inputs": {"text": "cyberpunk city"}},
        "2": {"class_type": "EmptyLatentImage", "inputs": {"width": 128, "height": 128}},
        "3": {"class_type": "CheckpointLoaderSimple", "inputs": {"ckpt_name": "v1-5.safetensors"}},
        "4": {"class_type": "SaveImage", "inputs": {"filename_prefix": "no_sampler_run"}},
    }

    parsed = parse_comfyui_graph(dag_missing_ksampler)
    assert parsed["samplers"] == []
    assert parsed["base_seed"] is None
    assert parsed["prompts"]["positive"] == "cyberpunk city"
    assert parsed["width"] == 128
    assert parsed["height"] == 128

    exit_code = comfyui_runner_main([
        f"--workflow={json.dumps(dag_missing_ksampler)}",
        f"--output-dir={out_dir}",
        "--seeds=42,43",
    ])
    assert exit_code == 0
    assert (out_dir / "comfyui_seed_42.png").exists()
    assert (out_dir / "comfyui_seed_43.png").exists()


def test_comfyui_runner_invalid_dag_cyclic_inputs(tmp_path, monkeypatch):
    """Test ComfyUI runner with cyclic cross-referencing input nodes."""
    monkeypatch.delenv("AIDAR_PARAMS_JSON", raising=False)
    out_dir = tmp_path / "comfy_cyclic"

    # Node 1 references Node 2, Node 2 references Node 3, Node 3 references Node 1
    cyclic_dag = {
        "10": {
            "class_type": "KSampler",
            "inputs": {"seed": 9999, "model": ["20", 0], "positive": ["30", 0]},
        },
        "20": {
            "class_type": "CheckpointLoaderSimple",
            "inputs": {"ckpt_name": "sdxl.safetensors", "loop": ["30", 0]},
        },
        "30": {
            "class_type": "CLIPTextEncode",
            "inputs": {"text": "cyclic prompt", "back_link": ["10", 0]},
        },
    }

    # Graph parser should resolve node metadata without infinite loops
    parsed = parse_comfyui_graph(cyclic_dag)
    assert parsed["base_seed"] == 9999
    assert len(parsed["samplers"]) == 1
    assert parsed["prompts"]["positive"] == "cyclic prompt"

    exit_code = comfyui_runner_main([
        f"--workflow={json.dumps(cyclic_dag)}",
        f"--output-dir={out_dir}",
        "--seeds=9999",
        "--width=64",
        "--height=64",
    ])
    assert exit_code == 0
    assert (out_dir / "comfyui_seed_9999.png").exists()


def test_comfyui_runner_malformed_workflow_dag(tmp_path):
    """Test ComfyUI runner handling non-dict and malformed workflow structures."""
    malformed_dag: Dict[str, Any] = {
        "corrupt_null": None,
        "corrupt_string": "string_not_dict",
        "corrupt_list": [1, 2, 3],
        "node_with_none_inputs": {"class_type": "KSampler", "inputs": None},
        "node_with_non_dict_inputs": {"class_type": "CLIPTextEncode", "inputs": "not_a_dict"},
    }
    parsed = parse_comfyui_graph(malformed_dag)
    assert isinstance(parsed, dict)
    assert parsed["samplers"] == []
    assert parsed["width"] == 512
    assert parsed["height"] == 512

    # Non-dict top-level workflow input
    parsed_none = parse_comfyui_graph(None)  # type: ignore[arg-type]
    assert parsed_none["samplers"] == []


def test_comfyui_pure_python_png_fallback_validity(tmp_path):
    """Directly test pure-Python _write_minimal_png generator and inspect binary structure."""
    out_png = tmp_path / "pure_python_test.png"
    _write_minimal_png(str(out_png), seed=12345, width=128, height=64)

    assert out_png.exists()
    assert out_png.stat().st_size > 0

    with open(out_png, "rb") as f:
        data = f.read()

    # 1. Standard PNG Signature (8 bytes)
    assert data[:8] == b"\x89PNG\r\n\x1a\n"

    # 2. IHDR Chunk (starts at offset 8)
    ihdr_length = struct.unpack(">I", data[8:12])[0]
    assert ihdr_length == 13
    ihdr_type = data[12:16]
    assert ihdr_type == b"IHDR"

    width, height, bit_depth, color_type = struct.unpack(">IIBB", data[16:26])
    assert width == 128
    assert height == 64
    assert bit_depth == 8
    assert color_type == 2  # RGB 24-bit

    # 3. Verify IEND Chunk exists at the tail
    assert data[-12:-8] == struct.pack(">I", 0)  # IEND data length is 0
    assert data[-8:-4] == b"IEND"


def test_comfyui_parameter_override_cli_overrides_env(tmp_path, monkeypatch):
    """Verify parameter override precedence: explicit CLI flags override AIDAR_PARAMS_JSON."""
    env_dir = tmp_path / "env_target"
    cli_dir = tmp_path / "cli_target"

    env_params = {
        "output_dir": str(env_dir),
        "output_prefix": "from_env",
        "seeds": [11, 12],
        "width": 64,
        "height": 64,
    }
    monkeypatch.setenv("AIDAR_PARAMS_JSON", json.dumps(env_params))

    # CLI arguments override output_dir, prefix, and seeds
    code = comfyui_runner_main([
        f"--output-dir={cli_dir}",
        "--prefix=from_cli",
        "--seeds=88,89",
    ])
    assert code == 0
    assert (cli_dir / "from_cli_seed_88.png").exists()
    assert (cli_dir / "from_cli_seed_89.png").exists()
    # Ensure env directory was not written to during CLI override
    assert not env_dir.exists()


def test_comfyui_parameter_inheritance_from_env_without_cli_flags(tmp_path, monkeypatch):
    """Expose bug where comfyui_runner clobbers AIDAR_PARAMS_JSON output_dir when CLI flags are omitted."""
    env_dir = tmp_path / "env_target"
    env_params = {
        "output_dir": str(env_dir),
        "output_prefix": "from_env",
        "seeds": [11, 12],
        "width": 64,
        "height": 64,
    }
    monkeypatch.setenv("AIDAR_PARAMS_JSON", json.dumps(env_params))

    code_env = comfyui_runner_main([])
    assert code_env == 0
    assert (env_dir / "from_env_seed_11.png").exists()


def test_comfyui_parameter_override_params_json_arg(tmp_path, monkeypatch):
    """Expose bug where comfyui_runner clobbers --params-json output_dir with argparse default."""
    env_dir = tmp_path / "env_should_be_ignored"
    json_dir = tmp_path / "json_arg_dir"

    monkeypatch.setenv("AIDAR_PARAMS_JSON", json.dumps({
        "output_dir": str(env_dir),
        "output_prefix": "env_pref",
        "seeds": [1],
    }))

    override_spec = {
        "output_dir": str(json_dir),
        "output_prefix": "arg_pref",
        "seeds": [55, 56],
        "width": 64,
        "height": 64,
    }

    code = comfyui_runner_main([
        "--params-json", json.dumps(override_spec),
    ])
    assert code == 0
    assert (json_dir / "arg_pref_seed_55.png").exists()
    assert (json_dir / "arg_pref_seed_56.png").exists()
    assert not env_dir.exists()


def test_comfyui_adapter_seed_distribution_50_seeds_4_workers():
    """Verify ComfyUIAdapter partitions 50 seeds across 4 workers with exact conservation."""
    adapter = ComfyUIAdapter()
    workers = [make_challenger_worker(f"w_{i}") for i in range(4)]
    all_seeds = list(range(200, 250))

    specs = adapter.evaluate_request(
        request={"seeds": all_seeds, "workflow": {"1": {"class_type": "KSampler"}}},
        active_workers=workers,
    )
    assert len(specs) == 4

    assigned_union = []
    for rank, spec in enumerate(specs):
        p = spec.parameters
        assert p["execution_paradigm"] == DistributionStrategy.TASK_PARALLEL.value
        assigned = p["seeds"]
        assert len(assigned) in (12, 13)
        assigned_union.extend(assigned)

        # Output policy matches seed count
        policy = adapter.describe_expected_outputs(spec)
        assert policy.expected_output_count == len(assigned)

    # Exact conservation: no duplicates, no missing seeds
    assert len(assigned_union) == 50
    assert sorted(assigned_union) == all_seeds


# ============================================================================
# Suite 2: Voicebox Adversarial Stress & Robustness Tests
# ============================================================================

def test_voicebox_runner_prep_4_workers_merger_concatenation(tmp_path, monkeypatch):
    """Test Voicebox Stage 1 (prep) across 4 distributed workers and seamless merger concatenation."""
    monkeypatch.delenv("AIDAR_PARAMS_JSON", raising=False)

    # 4 distinct workers processing different subsets of audio files
    worker_audio_files = {
        "worker_0": ["utt_0_a.wav", "utt_0_b.wav"],                 # 2 files -> 20 rows
        "worker_1": ["utt_1_a.wav", "utt_1_b.wav", "utt_1_c.wav"],  # 3 files -> 30 rows
        "worker_2": ["utt_2_a.wav"],                                # 1 file  -> 10 rows
        "worker_3": ["utt_3_a.wav", "utt_3_b.wav", "utt_3_c.wav", "utt_3_d.wav"],  # 4 files -> 40 rows
    }
    total_expected_files = sum(len(f) for f in worker_audio_files.values())
    total_expected_rows = total_expected_files * 10

    worker_dirs = []
    for wid, files in worker_audio_files.items():
        w_dir = tmp_path / wid
        files_arg = ",".join(files)
        code = voicebox_runner_main([
            "--stage=prep",
            f"--output-dir={w_dir}",
            f"--audio-files={files_arg}",
        ])
        assert code == 0

        # Verify each worker produced total_fea.npy with shape (len(files)*10, 256)
        w_fea_file = w_dir / "total_fea.npy"
        assert w_fea_file.exists()
        w_fea = np.load(str(w_fea_file))
        assert w_fea.shape == (len(files) * 10, 256)
        assert w_fea.dtype == np.float32

        # Verify per-file mel and phonemes exist
        for af in files:
            stem = Path(af).stem
            assert (w_dir / f"{stem}_mel.npy").exists()
            assert (w_dir / f"{stem}_phonemes.json").exists()

        worker_dirs.append(w_dir)

    # Merge across all 4 worker directories via merger.py
    dest_dir = tmp_path / "vb_merged_4workers"
    merged = merge_worker_ml_outputs(worker_dirs, dest_dir)

    assert "total_fea.npy" in merged
    merged_fea_path = merged["total_fea.npy"]
    assert Path(merged_fea_path).exists()

    merged_fea = np.load(merged_fea_path)
    # Mandate check: 4-worker concatenation seamlessness along axis 0
    assert merged_fea.shape == (total_expected_rows, 256)
    assert merged_fea.dtype == np.float32

    # Verify concatenated order matches sequential worker outputs
    curr_row = 0
    for w_dir, files in zip(worker_dirs, worker_audio_files.values()):
        w_fea = np.load(str(w_dir / "total_fea.npy"))
        n_rows = len(files) * 10
        np.testing.assert_array_almost_equal(
            merged_fea[curr_row : curr_row + n_rows],
            w_fea,
            err_msg=f"Merged slice mismatch for worker {w_dir.name}",
        )
        curr_row += n_rows


def test_voicebox_runner_acoustic_train_anti_blind_weight_deltas_math(tmp_path, monkeypatch):
    """Empirically test Anti-Blind Averaging weight delta computation in acoustic training."""
    monkeypatch.delenv("AIDAR_PARAMS_JSON", raising=False)
    import torch
    import torch.nn as nn

    # 1. Establish synchronized Global Checkpoint W^(r-1)
    class FlowMatchingRefModel(nn.Module):
        def __init__(self):
            super().__init__()
            self.net = nn.Sequential(
                nn.Linear(80 + 1 + 80, 64),
                nn.SiLU(),
                nn.Linear(64, 64),
                nn.SiLU(),
                nn.Linear(64, 80),
            )

        def forward(self, x_t: torch.Tensor, t: torch.Tensor, c: torch.Tensor) -> torch.Tensor:
            t_expanded = t.view(-1, 1).expand(-1, 1)
            feat = torch.cat([x_t, t_expanded, c], dim=-1)
            return self.net(feat)

    torch.manual_seed(999)
    global_model = FlowMatchingRefModel()
    global_state_0 = {k: v.clone() for k, v in global_model.state_dict().items()}

    ckpt_r_minus_1 = tmp_path / "global_checkpoint_r_minus_1.pt"
    torch.save({"model_state_dict": global_state_0}, str(ckpt_r_minus_1))

    # 2. Worker 1 trains on partition [0.0, 0.5]
    w1_dir = tmp_path / "w1_train"
    code1 = voicebox_runner_main([
        "--stage=acoustic_train",
        f"--checkpoint-path={ckpt_r_minus_1}",
        f"--output-dir={w1_dir}",
        "--start-ratio=0.0",
        "--end-ratio=0.5",
        "--steps=5",
        "--lr=0.005",
    ])
    assert code1 == 0

    # 3. Worker 2 trains on partition [0.5, 1.0] from the EXACT same W^(r-1)
    w2_dir = tmp_path / "w2_train"
    code2 = voicebox_runner_main([
        "--stage=acoustic_train",
        f"--checkpoint-path={ckpt_r_minus_1}",
        f"--output-dir={w2_dir}",
        "--start-ratio=0.5",
        "--end-ratio=1.0",
        "--steps=5",
        "--lr=0.005",
    ])
    assert code2 == 0

    # Inspect Worker 1
    w1_ckpt = torch.load(str(w1_dir / "checkpoint_acoustic.pt"), map_location="cpu", weights_only=False)
    assert w1_ckpt["execution_paradigm"] == "FEDERATED_LEARNING"
    assert w1_ckpt["samples_trained"] > 0
    assert "weight_delta" in w1_ckpt

    # Inspect Worker 2
    w2_ckpt = torch.load(str(w2_dir / "checkpoint_acoustic.pt"), map_location="cpu", weights_only=False)
    assert w2_ckpt["execution_paradigm"] == "FEDERATED_LEARNING"
    assert w2_ckpt["samples_trained"] > 0
    assert "weight_delta" in w2_ckpt

    # Verify delta computation: Delta W_i = W_i^(r) - W^(r-1) without any NaN or Inf
    for k in global_state_0.keys():
        # Worker 1 check
        delta1 = w1_ckpt["weight_delta"][k]
        w1_final = w1_ckpt["model_state_dict"][k]
        assert not torch.isnan(delta1).any()
        assert not torch.isinf(delta1).any()
        assert not torch.isnan(w1_final).any()
        assert not torch.isinf(w1_final).any()
        torch.testing.assert_close(
            delta1,
            w1_final - global_state_0[k],
            msg=f"Worker 1 delta math failure on parameter {k}",
        )

        # Worker 2 check
        delta2 = w2_ckpt["weight_delta"][k]
        w2_final = w2_ckpt["model_state_dict"][k]
        assert not torch.isnan(delta2).any()
        assert not torch.isinf(delta2).any()
        assert not torch.isnan(w2_final).any()
        assert not torch.isinf(w2_final).any()
        torch.testing.assert_close(
            delta2,
            w2_final - global_state_0[k],
            msg=f"Worker 2 delta math failure on parameter {k}",
        )

    # 4. Emulate FedAvg outer aggregation: W^(r) = W^(r-1) + sum(w_i * Delta W_i)
    n1 = w1_ckpt["samples_trained"]
    n2 = w2_ckpt["samples_trained"]
    w1_weight = n1 / (n1 + n2)
    w2_weight = n2 / (n1 + n2)

    aggregated_state: Dict[str, torch.Tensor] = {}
    for k in global_state_0.keys():
        aggregated_delta = w1_weight * w1_ckpt["weight_delta"][k] + w2_weight * w2_ckpt["weight_delta"][k]
        aggregated_state[k] = global_state_0[k] + aggregated_delta
        assert not torch.isnan(aggregated_state[k]).any()
        assert not torch.isinf(aggregated_state[k]).any()

    # Verify model loaded with aggregated state computes valid forward pass
    eval_model = FlowMatchingRefModel()
    eval_model.load_state_dict(aggregated_state)
    eval_model.eval()
    dummy_xt = torch.randn(2, 80)
    dummy_t = torch.tensor([0.5, 0.5])
    dummy_c = torch.randn(2, 80)
    out = eval_model(dummy_xt, dummy_t, dummy_c)
    assert out.shape == (2, 80)
    assert not torch.isnan(out).any()


def test_voicebox_runner_acoustic_train_nan_inf_rejection(tmp_path, monkeypatch):
    """Empirically test that Voicebox runner rejects NaN/Inf weights during training."""
    monkeypatch.delenv("AIDAR_PARAMS_JSON", raising=False)
    import torch
    import torch.nn as nn

    # Create an initial checkpoint containing NaN values in weights
    net = nn.Sequential(
        nn.Linear(80 + 1 + 80, 64),
        nn.SiLU(),
        nn.Linear(64, 64),
        nn.SiLU(),
        nn.Linear(64, 80),
    )
    nan_state = {f"net.{k}": torch.full_like(v, float("nan")) for k, v in net.state_dict().items()}
    nan_ckpt = tmp_path / "nan_weights.pt"
    torch.save({"model_state_dict": nan_state}, str(nan_ckpt))

    out_dir = tmp_path / "vb_nan_rejection"
    exit_code = voicebox_runner_main([
        "--stage=acoustic_train",
        f"--checkpoint-path={nan_ckpt}",
        f"--output-dir={out_dir}",
    ])
    # Mandatory Mandate check: Runner MUST detect NaNs/Infs and exit with non-zero code
    assert exit_code == 1


def test_voicebox_runner_vocoder_wav_header_conformance(tmp_path, monkeypatch):
    """Verify that Stage 3 (vocoder) produces strictly compliant 24kHz mono PCM WAV headers."""
    monkeypatch.delenv("AIDAR_PARAMS_JSON", raising=False)
    out_dir = tmp_path / "vocoder_out"

    exit_code = voicebox_runner_main([
        "--stage=vocoder",
        f"--output-dir={out_dir}",
        "--audio-files=challenger_eval.wav",
    ])
    assert exit_code == 0

    wav_path = out_dir / "challenger_eval_synth.wav"
    assert wav_path.exists()
    file_size = wav_path.stat().st_size
    assert file_size >= 44 + 48000  # 44 header bytes + at least 1 second @ 24kHz 16-bit

    # 1. Standard library wave module inspection
    with wave.open(str(wav_path), "rb") as wf:
        assert wf.getframerate() == 24000, f"Expected 24000Hz, got {wf.getframerate()}"
        assert wf.getnchannels() == 1, f"Expected 1 channel (mono), got {wf.getnchannels()}"
        assert wf.getsampwidth() == 2, f"Expected 16-bit PCM (2 bytes), got {wf.getsampwidth()}"
        assert wf.getcomptype() == "NONE", f"Expected uncompressed PCM, got {wf.getcomptype()}"
        assert wf.getnframes() == 24000

    # 2. Raw binary WAV RIFF header parsing and field validation
    with open(wav_path, "rb") as f:
        header = f.read(44)

    riff_tag = header[0:4]
    assert riff_tag == b"RIFF"

    wave_tag = header[8:12]
    assert wave_tag == b"WAVE"

    fmt_tag = header[12:16]
    assert fmt_tag == b"fmt "

    fmt_chunk_size = struct.unpack("<I", header[16:20])[0]
    assert fmt_chunk_size == 16  # Standard PCM subchunk size

    audio_format, num_channels, sample_rate, byte_rate, block_align, bits_per_sample = (
        struct.unpack("<HHIIHH", header[20:36])
    )
    assert audio_format == 1, "Audio format must be 1 (WAVE_FORMAT_PCM)"
    assert num_channels == 1, "Must be mono (1 channel)"
    assert sample_rate == 24000, "Must be exactly 24000Hz"
    assert byte_rate == 24000 * 1 * 2, "Byte rate must be sample_rate * channels * 2 = 48000"
    assert block_align == 1 * 2, "Block align must be channels * 2 = 2"
    assert bits_per_sample == 16, "Bits per sample must be 16"

    data_tag = header[36:40]
    assert data_tag == b"data"

    data_size = struct.unpack("<I", header[40:44])[0]
    assert data_size == 48000, "1 sec mono 16-bit @ 24kHz requires exactly 48000 PCM payload bytes"


def test_voicebox_parameter_override_cli_overrides_env(tmp_path, monkeypatch):
    """Test Voicebox explicit CLI flags override AIDAR_PARAMS_JSON."""
    env_dir = tmp_path / "vb_env_dir"
    cli_dir = tmp_path / "vb_cli_dir"

    monkeypatch.setenv("AIDAR_PARAMS_JSON", json.dumps({
        "stage": "prep",
        "output_dir": str(env_dir),
        "audio_files": ["env_voice.wav"],
    }))

    # CLI overrides stage to vocoder and output_dir
    code_override = voicebox_runner_main([
        "--stage=vocoder",
        f"--output-dir={cli_dir}",
        "--audio-files=cli_voice.wav",
    ])
    assert code_override == 0
    assert (cli_dir / "cli_voice_synth.wav").exists()
    assert not env_dir.exists()


def test_voicebox_parameter_inheritance_from_env_without_cli_flags(tmp_path, monkeypatch):
    """Expose bug where voicebox_runner clobbers AIDAR_PARAMS_JSON output_dir when CLI flags are omitted."""
    env_dir = tmp_path / "vb_env_dir"
    monkeypatch.setenv("AIDAR_PARAMS_JSON", json.dumps({
        "stage": "prep",
        "output_dir": str(env_dir),
        "audio_files": ["env_voice.wav"],
    }))

    code_env = voicebox_runner_main([])
    assert code_env == 0
    assert (env_dir / "total_fea.npy").exists()


def test_voicebox_adapter_4_workers_partition_continuity():
    """Verify VoiceboxAdapter partitions acoustic training across 4 workers continuously."""
    adapter = VoiceboxAdapter()
    workers = [make_challenger_worker(f"w_{i}") for i in range(4)]

    specs = adapter.evaluate_request(
        request={"stage": "acoustic_train", "epochs": 5, "steps": 20},
        active_workers=workers,
    )
    assert len(specs) == 4

    expected_start = 0.0
    for rank, spec in enumerate(specs):
        p = spec.parameters
        assert p["execution_paradigm"] == DistributionStrategy.FEDERATED_LEARNING.value
        assert p["stage"] == "acoustic_train"
        assert p["rank"] == rank
        assert p["world_size"] == 4

        start_r = p["start_ratio"]
        end_r = p["end_ratio"]
        assert start_r == pytest.approx(expected_start, abs=1e-3)
        assert end_r > start_r
        expected_start = end_r

    # Final worker must reach exactly 1.0
    assert specs[-1].parameters["end_ratio"] == 1.0


def test_voicebox_adapter_strict_honesty_paradigms():
    """Verify VoiceboxAdapter classifies each stage honestly according to Mandate R1 and R3."""
    adapter = VoiceboxAdapter()
    w0 = make_challenger_worker("w0")

    # 1. Prep must be TASK_PARALLEL
    prep_specs = adapter.evaluate_request(
        request={"stage": "prep", "audio_files": ["sample.wav"]},
        active_workers=[w0],
    )
    assert prep_specs[0].parameters["execution_paradigm"] == DistributionStrategy.TASK_PARALLEL.value

    # 2. Acoustic training must be FEDERATED_LEARNING
    train_specs = adapter.evaluate_request(
        request={"stage": "acoustic_train", "steps": 10},
        active_workers=[w0],
    )
    assert train_specs[0].parameters["execution_paradigm"] == DistributionStrategy.FEDERATED_LEARNING.value

    # 3. Vocoder must be TASK_PARALLEL
    voc_specs = adapter.evaluate_request(
        request={"stage": "vocoder", "audio_files": ["spec.npy"]},
        active_workers=[w0],
    )
    assert voc_specs[0].parameters["execution_paradigm"] == DistributionStrategy.TASK_PARALLEL.value
