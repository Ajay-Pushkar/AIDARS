"""Unit tests for ML Platform Adapters and physical CLI runners.

Tests RVC, Kohya, ComfyUI, and Voicebox adapters:
- Strict honesty and execution paradigm declaration (TASK_PARALLEL vs DATA_PARALLEL vs FEDERATED_LEARNING)
- Parameter forwarding via ExecutionSpec and AIDAR_PARAMS_JSON
- Output verification policies per stage
- Pure CPU/synthetic fallback execution across all runners (<3s total execution)
- Multi-worker feature concatenation with merger.py
- Zero NaN/Inf and Anti-Blind Averaging weight delta checks
"""
from __future__ import annotations

import json
import os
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
    generate_synthetic_audio,
    compute_autocorrelation_pitch,
    compute_acoustic_features,
)
from aidars.adapters.ml_training.platforms.kohya import KohyaAdapter
from aidars.adapters.ml_training.platforms.comfyui import ComfyUIAdapter
from aidars.adapters.ml_training.platforms.comfyui_runner import (
    main as comfyui_runner_main,
    parse_comfyui_graph,
    generate_synthetic_image,
)
from aidars.adapters.ml_training.platforms.voicebox import VoiceboxAdapter
from aidars.adapters.ml_training.platforms.voicebox_runner import (
    main as voicebox_runner_main,
)
from aidars.distributed.models import WorkerInfo, WorkerResourceProfile


def make_test_worker(
    worker_id: str,
    ip: str = "192.168.1.10",
    port: int = 8001,
    cores: int = 8,
    ram_gb: float = 16.0,
    has_gpu: bool = False,
    vram_gb: float = 0.0,
) -> WorkerInfo:
    """Helper to construct valid WorkerInfo instances with full profiles."""
    prof = WorkerResourceProfile(
        worker_id=worker_id,
        endpoint_url=f"http://{ip}:{port}",
        ip_address=ip,
        cpu_cores_total=cores,
        cpu_cores_logical=cores,
        cpu_cores_physical=max(1, cores // 2),
        cpu_freq_mhz=3200.0,
        cpu_utilization_percent=15.0,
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


# ============================================================================
# 1. RVC Adapter & Runner Tests
# ============================================================================

def test_rvc_adapter_validation():
    adapter = RVCAdapter()
    assert adapter.validate({"stage": "slice"}) is True
    assert adapter.validate({"audio_files": ["sample.wav"]}) is True
    assert adapter.validate({}) is False


def test_rvc_adapter_task_parallel_preprocessing():
    adapter = RVCAdapter()
    w0 = make_test_worker("w0")
    w1 = make_test_worker("w1")

    files = [f"voice_{i}.wav" for i in range(10)]
    specs = adapter.evaluate_request(
        request={"stage": "extract_f0", "audio_files": files, "f0_method": "rmvpe"},
        active_workers=[w0, w1],
    )
    assert len(specs) == 2
    for s in specs:
        assert s.parameters["execution_paradigm"] == DistributionStrategy.TASK_PARALLEL.value
        assert s.task_type == "rvc_preprocessing"
        assert s.parameters["stage"] == "extract_f0"
        assert len(s.parameters["audio_files"]) == 5


def test_rvc_adapter_data_parallel_training():
    adapter = RVCAdapter()
    w0 = make_test_worker("w0", has_gpu=True, vram_gb=8.0)
    w1 = make_test_worker("w1", has_gpu=False)

    specs = adapter.evaluate_request(
        request={"stage": "train", "epochs": 10, "batch_size": 8},
        active_workers=[w0, w1],
    )
    assert len(specs) == 2
    for s in specs:
        assert s.parameters["execution_paradigm"] == DistributionStrategy.DATA_PARALLEL.value
        assert s.task_type == "rvc_training"
        assert s.parameters["epochs"] == 10
    assert specs[0].parameters["start_ratio"] == 0.0
    assert specs[1].parameters["end_ratio"] == 1.0


def test_rvc_adapter_execution_spec_and_policy():
    adapter = RVCAdapter()
    specs = adapter.evaluate_request(
        request={"stage": "hubert", "audio_files": ["track.wav"]},
        active_workers=[make_test_worker("w0")],
    )
    spec = specs[0]
    exec_spec = spec.execution_spec
    assert exec_spec is not None
    assert "-m" in exec_spec.args
    assert "aidars.adapters.ml_training.platforms.rvc_runner" in exec_spec.args
    assert "--stage=hubert" in exec_spec.args
    assert exec_spec.env["AIDAR_PLATFORM"] == "rvc"
    assert "AIDAR_PARAMS_JSON" in exec_spec.env
    params = json.loads(exec_spec.env["AIDAR_PARAMS_JSON"])
    assert params["stage"] == "hubert"

    policy = adapter.describe_expected_outputs(spec)
    assert policy.expected_output_count == 1
    assert ".npy" in policy.expected_extensions


def test_rvc_runner_stages_and_merger_feature_concatenation(tmp_path):
    out_dir = tmp_path / "rvc_out"
    out_dir.mkdir()

    # Stage 1: slice
    code_slice = rvc_runner_main(["--stage=slice", f"--output-dir={out_dir}"])
    assert code_slice == 0
    slices = list(out_dir.glob("*.wav"))
    assert len(slices) >= 1

    # Stage 2: extract_f0
    code_f0 = rvc_runner_main(["--stage=extract_f0", f"--output-dir={out_dir}"])
    assert code_f0 == 0
    assert (out_dir / "f0.npy").exists()
    f0_arr = np.load(str(out_dir / "f0.npy"))
    assert f0_arr.ndim == 1

    # Stage 3: hubert
    code_hubert = rvc_runner_main(["--stage=hubert", f"--output-dir={out_dir}"])
    assert code_hubert == 0
    total_fea_path = out_dir / "total_fea.npy"
    assert total_fea_path.exists()
    fea_arr = np.load(str(total_fea_path))
    assert fea_arr.ndim == 2
    assert fea_arr.shape[1] == 256
    assert fea_arr.dtype == np.float32

    # Stage 4: train
    code_train = rvc_runner_main(["--stage=train", f"--output-dir={out_dir}", "--epochs=1"])
    assert code_train == 0
    assert (out_dir / "model.pth").exists()

    # Verify merger.py feature concatenation along axis 0
    w1_dir = tmp_path / "w1"
    w2_dir = tmp_path / "w2"
    w1_dir.mkdir()
    w2_dir.mkdir()
    np.save(str(w1_dir / "total_fea.npy"), np.ones((10, 256), dtype=np.float32))
    np.save(str(w2_dir / "total_fea.npy"), np.ones((15, 256), dtype=np.float32) * 2.0)

    merged = merge_worker_ml_outputs([w1_dir, w2_dir], tmp_path / "merged_rvc")
    assert "total_fea.npy" in merged
    merged_arr = np.load(merged["total_fea.npy"])
    assert merged_arr.shape == (25, 256)
    assert merged_arr[:10].mean() == pytest.approx(1.0)
    assert merged_arr[10:].mean() == pytest.approx(2.0)


# ============================================================================
# 2. Kohya Adapter Tests
# ============================================================================

def test_kohya_adapter_validate_contract():
    adapter = KohyaAdapter()
    assert adapter.validate({"pretrained_model_name_or_path": "sd15.safetensors"}) is True
    assert adapter.validate({"train_data_dir": "./data/images"}) is True
    assert adapter.validate({"dataset_config": "dataset.toml"}) is True
    assert adapter.validate({}) is False


def test_kohya_adapter_launcher_wrapping():
    adapter = KohyaAdapter()
    w = make_test_worker("w0")

    # Launcher: accelerate (default)
    specs_acc = adapter.evaluate_request(
        request={"train_data_dir": "./data", "launcher": "accelerate", "gradient_checkpointing": True},
        active_workers=[w],
    )
    assert specs_acc[0].execution_spec.command == "accelerate"
    assert "launch" in specs_acc[0].execution_spec.args
    assert "--gradient_checkpointing" in specs_acc[0].execution_spec.args

    # Launcher: torchrun
    specs_torch = adapter.evaluate_request(
        request={"train_data_dir": "./data", "launcher": "torchrun", "cache_latents_to_disk": True},
        active_workers=[w],
    )
    assert specs_torch[0].execution_spec.command == "torchrun"
    assert "--nnodes=1" in specs_torch[0].execution_spec.args
    assert "--cache_latents_to_disk" in specs_torch[0].execution_spec.args

    # Launcher: python
    specs_py = adapter.evaluate_request(
        request={"train_data_dir": "./data", "launcher": "python"},
        active_workers=[w],
    )
    assert specs_py[0].execution_spec.command == "python"
    assert "train_network.py" in specs_py[0].execution_spec.args[0]


def test_kohya_adapter_lan_interface_and_low_ram_env():
    adapter = KohyaAdapter()
    w_weak = make_test_worker("weak", cores=4, ram_gb=3.0)
    w_weak.resource_profile.ram_available_bytes = int(2.0 * 1024**3)
    w_strong = make_test_worker("strong", cores=16, ram_gb=32.0, has_gpu=True, vram_gb=12.0)

    specs = adapter.evaluate_request(
        request={
            "pretrained_model_name_or_path": "sd15.safetensors",
            "master_addr": "192.168.1.100",
            "master_port": 29505,
        },
        active_workers=[w_weak, w_strong],
    )
    assert len(specs) == 2

    weak_spec = specs[0]
    assert weak_spec.parameters["low_ram_mode"] is True
    assert weak_spec.execution_spec.env["AIDAR_LOW_RAM_MODE"] == "1"
    assert "--lowram" in weak_spec.execution_spec.args
    assert "--gradient_checkpointing" in weak_spec.execution_spec.args
    assert "--cache_latents_to_disk" in weak_spec.execution_spec.args
    assert "GLOO_SOCKET_IFNAME" in weak_spec.execution_spec.env
    assert "NCCL_SOCKET_IFNAME" in weak_spec.execution_spec.env
    assert "TP_SOCKET_IFNAME" in weak_spec.execution_spec.env
    assert "AIDAR_THROUGHPUT_SCORE" in weak_spec.execution_spec.env
    assert "AIDAR_ALL_THROUGHPUT_SCORES" in weak_spec.execution_spec.env

    strong_spec = specs[1]
    assert strong_spec.parameters["low_ram_mode"] is False
    assert strong_spec.execution_spec.env["AIDAR_LOW_RAM_MODE"] == "0"


def test_kohya_adapter_complete_lora_hyperparameters():
    adapter = KohyaAdapter()
    w = make_test_worker("w0")
    specs = adapter.evaluate_request(
        request={
            "train_data_dir": "./data",
            "network_alpha": 16,
            "network_module": "networks.lora",
            "learning_rate": 0.0001,
            "resolution": "512,512",
            "train_batch_size": 2,
            "output_name": "my_lora",
            "dataset_config": "data.toml",
            "save_every_n_epochs": 2,
            "extra_args": ["--clip_skip=2"],
        },
        active_workers=[w],
    )
    args = specs[0].execution_spec.args
    assert "--network_alpha=16" in args
    assert "--learning_rate=0.0001" in args
    assert "--resolution=512,512" in args
    assert "--train_batch_size=2" in args
    assert "--output_name=my_lora" in args
    assert "--dataset_config=data.toml" in args
    assert "--save_every_n_epochs=2" in args
    assert "--clip_skip=2" in args


# ============================================================================
# 3. ComfyUI Adapter & Runner Tests
# ============================================================================

def test_comfyui_adapter_graph_parsing_and_seed_allocation():
    workflow = {
        "1": {"class_type": "CLIPTextEncode", "inputs": {"text": "a cute robot"}, "_meta": {"title": "Prompt"}},
        "2": {"class_type": "CLIPTextEncode", "inputs": {"text": "blurry, low quality"}, "_meta": {"title": "Negative Prompt"}},
        "3": {"class_type": "EmptyLatentImage", "inputs": {"width": 768, "height": 768, "batch_size": 1}},
        "4": {"class_type": "KSampler", "inputs": {"seed": 1000, "steps": 30, "cfg": 7.5}},
        "5": {"class_type": "SaveImage", "inputs": {"filename_prefix": "custom_robot"}},
    }
    meta = parse_comfyui_graph(workflow)
    assert meta["prompts"]["positive"] == "a cute robot"
    assert meta["prompts"]["negative"] == "blurry, low quality"
    assert meta["width"] == 768
    assert meta["height"] == 768
    assert meta["base_seed"] == 1000

    adapter = ComfyUIAdapter()
    w0 = make_test_worker("w0")
    w1 = make_test_worker("w1")

    specs = adapter.evaluate_request(
        request={"workflow": workflow, "batch_count": 4, "seed": 500},
        active_workers=[w0, w1],
    )
    assert len(specs) == 2
    assert specs[0].parameters["execution_paradigm"] == DistributionStrategy.TASK_PARALLEL.value
    assert specs[0].parameters["seeds"] == [500, 501]
    assert specs[1].parameters["seeds"] == [502, 503]


def test_comfyui_adapter_execution_spec_and_policy():
    adapter = ComfyUIAdapter()
    spec = adapter.evaluate_request(
        request={"workflow": {}, "seeds": [10, 20, 30]},
        active_workers=[make_test_worker("w0")],
    )[0]
    exec_spec = spec.execution_spec
    assert exec_spec.command == "python"
    assert "aidars.adapters.ml_training.platforms.comfyui_runner" in exec_spec.args
    assert "AIDAR_PARAMS_JSON" in exec_spec.env
    parsed = json.loads(exec_spec.env["AIDAR_PARAMS_JSON"])
    assert parsed["seeds"] == [10, 20, 30]

    policy = adapter.describe_expected_outputs(spec)
    assert policy.expected_output_count == 3
    assert ".png" in policy.expected_extensions


def test_comfyui_runner_execution_and_png_generation(tmp_path):
    out_dir = tmp_path / "comfy_out"
    code = comfyui_runner_main([
        "--seeds=101,102",
        f"--output-dir={out_dir}",
        "--prefix=test_art",
        "--width=256",
        "--height=256",
    ])
    assert code == 0

    img1 = out_dir / "test_art_seed_101.png"
    img2 = out_dir / "test_art_seed_102.png"
    assert img1.exists()
    assert img2.exists()
    assert img1.stat().st_size > 0
    assert img2.stat().st_size > 0

    summary_file = out_dir / "generation_summary.json"
    assert summary_file.exists()
    with open(summary_file, "r", encoding="utf-8") as f:
        summary = json.load(f)
    assert summary["execution_paradigm"] == "TASK_PARALLEL"
    assert summary["throughput_images_per_sec"] > 0.0
    assert summary["status"] == "SUCCESS"


# ============================================================================
# 4. Voicebox Adapter & Runner Tests
# ============================================================================

def test_voicebox_adapter_stages_classification():
    adapter = VoiceboxAdapter()
    w0 = make_test_worker("w0")

    # Stage 1: prep -> TASK_PARALLEL
    prep_specs = adapter.evaluate_request(
        request={"stage": "prep", "audio_files": ["utt1.wav", "utt2.wav"]},
        active_workers=[w0],
    )
    assert prep_specs[0].parameters["execution_paradigm"] == DistributionStrategy.TASK_PARALLEL.value
    assert prep_specs[0].task_type == "voicebox_preprocessing"
    policy_prep = adapter.describe_expected_outputs(prep_specs[0])
    assert policy_prep.expected_output_count == 2
    assert ".npy" in policy_prep.expected_extensions

    # Stage 2: acoustic_train -> FEDERATED_LEARNING
    train_specs = adapter.evaluate_request(
        request={"stage": "acoustic_train", "epochs": 2},
        active_workers=[w0],
    )
    assert train_specs[0].parameters["execution_paradigm"] == DistributionStrategy.FEDERATED_LEARNING.value
    assert train_specs[0].task_type == "voicebox_training"
    policy_train = adapter.describe_expected_outputs(train_specs[0])
    assert policy_train.expected_output_count == 1
    assert ".pt" in policy_train.expected_extensions

    # Stage 3: vocoder -> TASK_PARALLEL
    voc_specs = adapter.evaluate_request(
        request={"stage": "vocoder", "audio_files": ["spec1.npy"]},
        active_workers=[w0],
    )
    assert voc_specs[0].parameters["execution_paradigm"] == DistributionStrategy.TASK_PARALLEL.value
    assert voc_specs[0].task_type == "voicebox_vocoder"
    policy_voc = adapter.describe_expected_outputs(voc_specs[0])
    assert policy_voc.expected_output_count == 1
    assert ".wav" in policy_voc.expected_extensions


def test_voicebox_runner_prep_and_feature_merger(tmp_path):
    out_dir = tmp_path / "vb_prep_out"
    code = voicebox_runner_main([
        "--stage=prep",
        f"--output-dir={out_dir}",
        "--audio-files=sample1.wav,sample2.wav",
    ])
    assert code == 0
    assert (out_dir / "sample1_mel.npy").exists()
    assert (out_dir / "sample1_phonemes.json").exists()
    assert (out_dir / "total_fea.npy").exists()
    fea = np.load(str(out_dir / "total_fea.npy"))
    assert fea.ndim == 2
    assert fea.shape[1] == 256

    # Test merger.py feature concatenation across two workers
    w1_dir = tmp_path / "vb_w1"
    w2_dir = tmp_path / "vb_w2"
    w1_dir.mkdir()
    w2_dir.mkdir()
    np.save(str(w1_dir / "total_fea.npy"), np.ones((8, 256), dtype=np.float32))
    np.save(str(w2_dir / "total_fea.npy"), np.ones((12, 256), dtype=np.float32) * 3.0)

    merged = merge_worker_ml_outputs([w1_dir, w2_dir], tmp_path / "vb_merged")
    assert "total_fea.npy" in merged
    merged_fea = np.load(merged["total_fea.npy"])
    assert merged_fea.shape == (20, 256)
    assert merged_fea[:8].mean() == pytest.approx(1.0)
    assert merged_fea[8:].mean() == pytest.approx(3.0)


def test_voicebox_runner_acoustic_train_anti_blind_weight_deltas(tmp_path):
    out_dir = tmp_path / "vb_train_out"
    code = voicebox_runner_main([
        "--stage=acoustic_train",
        f"--output-dir={out_dir}",
        "--steps=4",
        "--start-ratio=0.0",
        "--end-ratio=0.5",
    ])
    assert code == 0
    ckpt_file = out_dir / "checkpoint_acoustic.pt"
    assert ckpt_file.exists()

    try:
        import torch
        ckpt = torch.load(str(ckpt_file), map_location="cpu", weights_only=False)
        assert ckpt["execution_paradigm"] == "FEDERATED_LEARNING"
        assert ckpt["samples_trained"] > 0
        assert "weight_delta" in ckpt
        for k, v in ckpt["weight_delta"].items():
            assert not torch.isnan(v).any()
            assert not torch.isinf(v).any()
    except ImportError:
        with open(str(ckpt_file), "r", encoding="utf-8") as f:
            ckpt = json.load(f)
        assert ckpt["execution_paradigm"] == "FEDERATED_LEARNING"


def test_voicebox_runner_vocoder_synthesis(tmp_path):
    out_dir = tmp_path / "vb_voc_out"
    code = voicebox_runner_main([
        "--stage=vocoder",
        f"--output-dir={out_dir}",
        "--audio-files=utt_eval.wav",
    ])
    assert code == 0
    synth_wav = out_dir / "utt_eval_synth.wav"
    assert synth_wav.exists()
    assert synth_wav.stat().st_size > 0

    with wave.open(str(synth_wav), "rb") as wf:
        assert wf.getframerate() == 24000
        assert wf.getnchannels() == 1
        assert wf.getnframes() > 0
