"""Adversarial stress-testing suite for MLLifecycleOrchestrator and Scientific Mandates.

Authored by Challenger 1 (Milestone 1).
Empirically tests:
1. Zero Artificial Metric Bonuses (Oracle comparison with manual NumPy under extreme weights)
2. Anti-Blind Averaging & NaN/Inf Updates Rejection (including worker_updates corrupt base bug)
3. Multimodal Dataset Generation (80/20 train/val exactness, edge cases, physical invariants)
4. Worker Failure Shard Recovery (Multiple sequential failures, partition continuity, WorkloadSpec tags)
"""
from __future__ import annotations

import copy
import math
import numpy as np
import pytest

from aidars.adapters.ml_training.lifecycle import (
    DistributionStrategy,
    InspectionResult,
    MLLifecycleOrchestrator,
    ValidationReport,
    create_3d_geometry_multimodal_dataset,
    create_acoustic_multimodal_dataset,
)
from aidars.distributed.models import WorkerInfo, WorkerResourceProfile, WorkloadSpec


def make_test_worker(worker_id: str, ram_gb: float = 16.0) -> WorkerInfo:
    prof = WorkerResourceProfile(
        worker_id=worker_id,
        endpoint_url=f"http://192.168.1.50:8000",
        ip_address="192.168.1.50",
        cpu_cores_total=8,
        cpu_cores_logical=8,
        cpu_cores_physical=4,
        cpu_freq_mhz=3200.0,
        cpu_utilization_percent=10.0,
        ram_total_bytes=int(ram_gb * 1024**3),
        ram_available_bytes=int(ram_gb * 0.8 * 1024**3),
        has_gpu=False,
    )
    return WorkerInfo(
        worker_id=worker_id,
        endpoint_url=f"http://192.168.1.50:8000",
        ip_address="192.168.1.50",
        port=8000,
        resource_profile=prof,
    )


# ============================================================================
# Challenge 1: Zero Artificial Metric Bonuses (Oracle & Extreme Weights)
# ============================================================================

@pytest.mark.parametrize("weight_scale,bias_scale", [
    (1e-12, 1e-12),       # Near-zero subnormal weights
    (1.0, 0.0),           # Unit weights, zero bias
    (100.0, -50.0),       # Moderate scale
    (1e6, -1e5),          # Large magnitude
    (1e8, 1e7),           # Extreme magnitude
    (0.0, 0.0),           # Zero weights
])
def test_zero_artificial_metric_bonuses_oracle_comparison(weight_scale, bias_scale):
    """Stress test: Compare MLLifecycleOrchestrator against independent NumPy oracle."""
    orchestrator = MLLifecycleOrchestrator()
    (X_train, y_train), (X_val, y_val) = create_acoustic_multimodal_dataset(sample_count=200, n_features=16, random_seed=42)

    rng = np.random.RandomState(999)
    raw_w = rng.randn(16).astype(np.float32) * weight_scale
    raw_b = float(rng.randn() * bias_scale)

    merged_cp = {"linear.weight": raw_w, "linear.bias": raw_b}
    baseline_cp = {"linear.weight": raw_w * 0.5, "linear.bias": raw_b * 0.5}

    report = orchestrator.validate_against_baseline(
        merged_checkpoint=merged_cp,
        baseline_checkpoint=baseline_cp,
        val_dataset=(X_val, y_val),
    )

    # Independent NumPy oracle calculation
    w_arr = np.asarray(raw_w)
    b_arr = np.asarray(raw_b)
    oracle_preds_merged = (X_val @ (w_arr if w_arr.ndim == 1 else w_arr.T)) + b_arr
    oracle_mse_merged = float(np.mean((oracle_preds_merged.squeeze() - y_val.squeeze()) ** 2))

    w_base = np.asarray(raw_w * 0.5)
    b_base = np.asarray(raw_b * 0.5)
    oracle_preds_base = (X_val @ (w_base if w_base.ndim == 1 else w_base.T)) + b_base
    oracle_mse_base = float(np.mean((oracle_preds_base.squeeze() - y_val.squeeze()) ** 2))

    # Assert exact bitwise or floating point equality without ANY artificial bonus
    assert report.merged_val_loss == oracle_mse_merged, (
        f"Merged loss {report.merged_val_loss} does not exactly match oracle {oracle_mse_merged}"
    )
    assert report.baseline_val_loss == oracle_mse_base, (
        f"Baseline loss {report.baseline_val_loss} does not exactly match oracle {oracle_mse_base}"
    )


def test_zero_artificial_metric_bonuses_improvement_formula():
    """Verify improvement formula is strictly ((base - chosen) / base) * 100 with no synthetic offsets."""
    orchestrator = MLLifecycleOrchestrator()
    (X_train, y_train), (X_val, y_val) = create_acoustic_multimodal_dataset(sample_count=100, n_features=4, random_seed=123)

    # Case 1: Custom eval_fn with known fixed losses
    report = orchestrator.validate_against_baseline(
        merged_checkpoint={"W": 1.0},
        baseline_checkpoint={"W": 2.0},
        val_dataset=(X_val, y_val),
        eval_fn=lambda cp, data: 80.0 if cp.get("W") == 1.0 else 100.0,
    )
    # Expected improvement: ((100.0 - 80.0) / 100.0) * 100 = 20.0%
    assert report.mse_improvement_percent == 20.0
    assert not report.validation_degradation_detected
    assert report.selected_checkpoint_type == "merged"

    # Case 2: Degradation relative to best worker
    worker_1 = {"W": 1.5}  # loss will be 70.0
    report_deg = orchestrator.validate_against_baseline(
        merged_checkpoint={"W": 1.0},  # loss 80.0
        baseline_checkpoint={"W": 2.0}, # loss 100.0
        worker_checkpoints=[worker_1],
        val_dataset=(X_val, y_val),
        eval_fn=lambda cp, data: 70.0 if cp.get("W") == 1.5 else (80.0 if cp.get("W") == 1.0 else 100.0),
    )
    assert report_deg.validation_degradation_detected is True
    assert report_deg.selected_checkpoint_type == "best_worker_fallback"
    # Fallback to worker 1 (loss 70.0): improvement should be ((100.0 - 70.0) / 100.0) * 100 = 30.0%
    assert report_deg.mse_improvement_percent == 30.0


# ============================================================================
# Challenge 2: Anti-Blind Averaging & NaN / Inf Updates Rejection
# ============================================================================

def test_aggregate_valid_updates_comprehensive_nan_inf_rejection():
    """Stress test: Reject diverse representations of NaN, +Inf, -Inf across weights and biases."""
    orchestrator = MLLifecycleOrchestrator()
    base_cp = {
        "weight": np.array([[1.0, 2.0], [3.0, 4.0]], dtype=np.float32),
        "bias": np.array([0.5, -0.5], dtype=np.float32),
    }

    w_valid_1 = {
        "weight": np.array([[1.2, 2.2], [3.2, 4.2]], dtype=np.float32),
        "bias": np.array([0.6, -0.4], dtype=np.float32),
    }
    w_valid_2 = {
        "weight": np.array([[1.4, 2.4], [3.4, 4.4]], dtype=np.float32),
        "bias": np.array([0.7, -0.3], dtype=np.float32),
    }

    # Corrupted workers
    w_nan_weight = {
        "weight": np.array([[np.nan, 2.0], [3.0, 4.0]], dtype=np.float32),
        "bias": np.array([0.5, -0.5], dtype=np.float32),
    }
    w_pos_inf_bias = {
        "weight": np.array([[1.0, 2.0], [3.0, 4.0]], dtype=np.float32),
        "bias": np.array([np.inf, -0.5], dtype=np.float32),
    }
    w_neg_inf_weight = {
        "weight": np.array([[-np.inf, 2.0], [3.0, 4.0]], dtype=np.float32),
        "bias": np.array([0.5, -0.5], dtype=np.float32),
    }

    # Aggregation with keyword args
    aggregated = orchestrator.aggregate_valid_updates(
        base_checkpoint=base_cp,
        worker_checkpoints=[w_valid_1, w_nan_weight, w_pos_inf_bias, w_valid_2, w_neg_inf_weight],
        sample_counts=[100, 50, 50, 100, 50],
    )

    # Valid workers are w_valid_1 (count 100) and w_valid_2 (count 100). Equal weights 0.5 each.
    expected_weight = 0.5 * w_valid_1["weight"] + 0.5 * w_valid_2["weight"]
    expected_bias = 0.5 * w_valid_1["bias"] + 0.5 * w_valid_2["bias"]

    assert np.all(np.isfinite(aggregated["weight"])), "Aggregated weight contains NaN or Inf!"
    assert np.all(np.isfinite(aggregated["bias"])), "Aggregated bias contains NaN or Inf!"
    np.testing.assert_allclose(aggregated["weight"], expected_weight, rtol=1e-5)
    np.testing.assert_allclose(aggregated["bias"], expected_bias, rtol=1e-5)


def test_aggregate_valid_updates_worker_updates_first_corrupted_bug():
    """CHALLENGE AUDIT: When worker_updates is used and the FIRST update is corrupt,

    verify whether actual_base is contaminated by updates[0], leaking NaN/Inf into output.
    """
    orchestrator = MLLifecycleOrchestrator()
    corrupt_update = {
        "checkpoint": {"W": np.array([np.nan, 2.0], dtype=np.float32)},
        "sample_count": 100,
    }
    valid_update = {
        "checkpoint": {"W": np.array([1.5, 2.5], dtype=np.float32)},
        "sample_count": 100,
    }

    # Calling with worker_updates where index 0 is corrupt
    res = orchestrator.aggregate_valid_updates(worker_updates=[corrupt_update, valid_update])

    # If the bug exists, res["W"] contains NaN!
    has_nan = np.isnan(res["W"][0])
    # The requirement mandates: "Reject any worker update containing NaN/Inf weights."
    # If res contains NaN, this test explicitly documents and catches the vulnerability!
    assert not has_nan, "CRITICAL: Corrupt update at index 0 leaked NaN into aggregated output!"


# ============================================================================
# Challenge 3: Multimodal Dataset Generation (80/20 train/val split & Invariants)
# ============================================================================

@pytest.mark.parametrize("sample_count", [10, 50, 100, 120, 250, 1000, 5000])
def test_multimodal_dataset_exact_80_20_split(sample_count):
    """Verify that dataset generators maintain strict 80% train / 20% validation split."""
    # Acoustic dataset
    (X_tr_a, y_tr_a), (X_val_a, y_val_a) = create_acoustic_multimodal_dataset(sample_count=sample_count, random_seed=42)
    expected_train = int(sample_count * 0.8)
    expected_val = sample_count - expected_train

    assert len(X_tr_a) == expected_train
    assert len(y_tr_a) == expected_train
    assert len(X_val_a) == expected_val
    assert len(y_val_a) == expected_val

    if sample_count % 5 == 0:
        assert len(X_tr_a) / sample_count == 0.80
        assert len(X_val_a) / sample_count == 0.20

    # 3D geometry dataset
    (X_tr_g, y_tr_g), (X_val_g, y_val_g) = create_3d_geometry_multimodal_dataset(sample_count=sample_count, random_seed=42)
    assert len(X_tr_g) == expected_train
    assert len(y_tr_g) == expected_train
    assert len(X_val_g) == expected_val
    assert len(y_val_g) == expected_val

    if sample_count % 5 == 0:
        assert len(X_tr_g) / sample_count == 0.80
        assert len(X_val_g) / sample_count == 0.20


def test_3d_geometry_physical_invariants():
    """Verify physical invariants of 3D geometry dataset."""
    (X_train, y_train), (X_val, y_val) = create_3d_geometry_multimodal_dataset(sample_count=500, random_seed=777)

    X_all = np.vstack([X_train, X_val])
    y_all = np.concatenate([y_train, y_val])

    assert X_all.shape[1] == 8, "Must have exactly 8 feature columns: [x,y,z, nx,ny,nz, roughness, reflectance]"

    # Invariant 1: Unit normals
    normals = X_all[:, 3:6]
    norms = np.linalg.norm(normals, axis=1)
    np.testing.assert_allclose(norms, 1.0, rtol=1e-5, err_msg="Surface normal vectors are not unit length!")

    # Invariant 2: Roughness in [0.01, 1.0]
    roughness = X_all[:, 6]
    assert np.all((roughness >= 0.01) & (roughness <= 1.0)), "Roughness values out of bounds [0.01, 1.0]!"

    # Invariant 3: Reflectance in [0.0, 1.0]
    reflectance = X_all[:, 7]
    assert np.all((reflectance >= 0.0) & (reflectance <= 1.0)), "Reflectance values out of bounds [0.0, 1.0]!"

    # Invariant 4: Radiance target >= 0.0
    assert np.all(y_all >= 0.0), "Radiance targets must be non-negative!"


# ============================================================================
# Challenge 4: Worker Failure Shard Recovery
# ============================================================================

def test_worker_failure_multiple_sequential_recoveries_and_continuity():
    """Stress test: Simulate multiple sequential worker failures and verify partition continuity."""
    orchestrator = MLLifecycleOrchestrator()
    workers = [
        make_test_worker("w0"),
        make_test_worker("w1"),
        make_test_worker("w2"),
        make_test_worker("w3"),
    ]

    # Partition 1000 samples across 4 equal workers
    partitions = orchestrator.partition_workload(
        strategy=DistributionStrategy.FEDERATED_LEARNING,
        workers=workers,
        total_samples=1000,
    )
    assert len(partitions) == 4

    # Verify initial partitions cover [0.0, 1.0] continuously
    for i in range(len(partitions) - 1):
        assert partitions[i]["end_ratio"] == partitions[i + 1]["start_ratio"]
    assert partitions[0]["start_ratio"] == 0.0
    assert partitions[-1]["end_ratio"] == 1.0

    # Failure 1: Worker 1 fails -> Recover onto Worker 2
    failed_part_1 = partitions[1]
    recovered_1 = orchestrator.recover_failed_worker_shard(
        failed_partition=failed_part_1,
        healthy_worker=workers[2],
        current_checkpoint={"W": np.array([1.0])},
    )
    assert recovered_1["worker_id"] == "w2"
    assert recovered_1["recovered_from_failure"] is True
    assert recovered_1["start_ratio"] == failed_part_1["start_ratio"]
    assert recovered_1["end_ratio"] == failed_part_1["end_ratio"]
    assert recovered_1["sample_count"] == failed_part_1["sample_count"]

    # Failure 2: Worker 2 also fails mid-recovery -> Recover onto Worker 3
    recovered_2 = orchestrator.recover_failed_worker_shard(
        failed_partition=recovered_1,
        healthy_worker=workers[3],
        current_checkpoint={"W": np.array([1.1])},
    )
    assert recovered_2["worker_id"] == "w3"
    assert recovered_2["recovered_from_failure"] is True
    assert recovered_2["start_ratio"] == failed_part_1["start_ratio"]
    assert recovered_2["end_ratio"] == failed_part_1["end_ratio"]
    assert recovered_2["sample_count"] == failed_part_1["sample_count"]


def test_worker_failure_workload_spec_recovery():
    """Verify that recovering a WorkloadSpec properly re-targets worker_id and required_worker_tags."""
    orchestrator = MLLifecycleOrchestrator()
    w_healthy = make_test_worker("w_healthy")

    original_spec = WorkloadSpec(
        workload_id="task-shard-1",
        job_id="job-100",
        task_type="ml_training",
        required_worker_tags={"worker_id": "w_failed"},
        parameters={"worker_id": "w_failed", "shard_index": 1, "start_ratio": 0.25, "end_ratio": 0.50},
    )

    recovered_spec = orchestrator.recover_failed_worker_shard(
        failed_worker_id="w_failed",
        failed_spec=original_spec,
        healthy_workers=[w_healthy],
        current_round_checkpoint="cas://chk-round-2",
    )

    assert isinstance(recovered_spec, WorkloadSpec)
    assert recovered_spec.parameters["worker_id"] == "w_healthy"
    assert recovered_spec.required_worker_tags["worker_id"] == "w_healthy"
    assert recovered_spec.parameters["current_round_checkpoint"] == "cas://chk-round-2"
    assert recovered_spec.parameters["recovered_from_failure"] is True
