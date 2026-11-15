"""Adversarial stress-testing suite for MLLifecycleOrchestrator (Milestone 1).

Authored by Challenger 2.
Empirically tests and stress-tests:
1. DiLoCo Outer Momentum and Weight Delta Aggregation under Extreme Sample Weight Imbalance:
   - High imbalance (1000:1, 1000000:1, highly skewed multi-worker topologies).
   - Multi-round DiLoCo outer momentum accumulation and trajectory verification against analytical oracle.
   - Persistent velocity state leakage / cross-job shape mismatch failure mode.
2. Validation Degradation Fallback:
   - Deliberate loss divergence & barrier height degradation triggering fallback to verified best worker.
   - Real multimodal acoustic (.wav) and 3D geometry validation sets.
   - Adversarial corruption handling (NaN/Inf in worker checkpoints and merged weights).
   - Boundary epsilon threshold sensitivity (1e-9).
3. Worker Resource Constraints & Micro-batching (<3.5GB RAM):
   - Crisp RAM boundary testing (3.499GB vs 3.500GB vs 3.501GB).
   - CPU thread pool locking across core scales (1 to 128 cores).
   - Propagation of constraints to WorkloadSpec and ExecutionSpec.env.
   - Low-RAM micro-batching integration in DataLoader.
"""
from __future__ import annotations

import copy
import math
import os
from typing import Any, Dict, List

import numpy as np
import pytest
import torch
from torch.utils.data import DataLoader, TensorDataset

from aidars.adapters.ml_training.lifecycle import (
    DistributionStrategy,
    InspectionResult,
    MLLifecycleOrchestrator,
    ValidationReport,
    create_3d_geometry_multimodal_dataset,
    create_acoustic_multimodal_dataset,
)
from aidars.adapters.ml_training.sitecustomize_hook import patch_torch_dataloader
from aidars.distributed.models import (
    ExecutionSpec,
    WorkerInfo,
    WorkerResourceProfile,
    WorkloadSpec,
)


def make_custom_worker(
    worker_id: str,
    cores: int = 8,
    ram_gb: float = 16.0,
    has_gpu: bool = False,
) -> WorkerInfo:
    """Helper to build WorkerInfo with specified cores and available RAM."""
    prof = WorkerResourceProfile(
        worker_id=worker_id,
        endpoint_url=f"http://192.168.1.100:8000",
        ip_address="192.168.1.100",
        cpu_cores_total=max(1, cores),
        cpu_cores_logical=max(1, cores),
        cpu_cores_physical=max(1, cores // 2),
        cpu_freq_mhz=3200.0,
        cpu_utilization_percent=10.0,
        ram_total_bytes=int(ram_gb * 1024**3),
        ram_available_bytes=int(ram_gb * 1024**3),
        has_gpu=has_gpu,
    )
    return WorkerInfo(
        worker_id=worker_id,
        endpoint_url=f"http://192.168.1.100:8000",
        ip_address="192.168.1.100",
        port=8000,
        resource_profile=prof,
    )


# ============================================================================
# Section 1: DiLoCo Outer Momentum & Extreme Sample Weight Imbalance
# ============================================================================

class TestDiLoCoAndSampleImbalance:
    """Empirical challenge tests for DiLoCo and sample-weighted aggregation."""

    def test_extreme_sample_weight_imbalance_1000_to_1(self):
        """Stress-test: 1000 samples vs 1 sample aggregation against analytical oracle."""
        orchestrator = MLLifecycleOrchestrator()
        dim = 16
        base = {"weight": np.zeros(dim, dtype=np.float32), "bias": np.float32(0.0)}

        # Worker 0 (1000 samples): step +1.0
        w0 = {"weight": np.ones(dim, dtype=np.float32) * 1.0, "bias": np.float32(0.5)}
        # Worker 1 (1 sample): step +100.0 (high variance outlier)
        w1 = {"weight": np.ones(dim, dtype=np.float32) * 100.0, "bias": np.float32(50.0)}

        merged = orchestrator.aggregate_valid_updates(
            base_checkpoint=base,
            worker_checkpoints=[w0, w1],
            sample_counts=[1000, 1],
            diloco_momentum=0.0,
        )

        # Analytical Oracle:
        # total_samples = 1001.0
        # w0_share = 1000 / 1001.0
        # w1_share = 1 / 1001.0
        # expected_weight = base + w0_share * (1.0 - 0) + w1_share * (100.0 - 0) = 1100 / 1001.0 ~ 1.098901
        # expected_bias = base + w0_share * (0.5 - 0) + w1_share * (50.0 - 0) = 550 / 1001.0 ~ 0.549451
        expected_weight = (1000.0 * 1.0 + 1.0 * 100.0) / 1001.0
        expected_bias = (1000.0 * 0.5 + 1.0 * 50.0) / 1001.0

        np.testing.assert_allclose(merged["weight"], expected_weight, rtol=1e-5)
        np.testing.assert_allclose(merged["bias"], expected_bias, rtol=1e-5)

    def test_extreme_sample_weight_imbalance_million_to_1(self):
        """Stress-test: 1,000,000 samples vs 1 sample numerical stability."""
        orchestrator = MLLifecycleOrchestrator()
        dim = 32
        base = {"weight": np.ones(dim, dtype=np.float32) * 2.0}

        # Dominant worker has 1,000,000 samples, step is +0.1
        w0 = {"weight": np.ones(dim, dtype=np.float32) * 2.1}
        # Micro worker has 1 sample, step is +10.0
        w1 = {"weight": np.ones(dim, dtype=np.float32) * 12.0}

        merged = orchestrator.aggregate_valid_updates(
            base_checkpoint=base,
            worker_checkpoints=[w0, w1],
            sample_counts=[1_000_000, 1],
            diloco_momentum=0.0,
        )

        expected_delta = (1_000_000.0 * 0.1 + 1.0 * 10.0) / 1_000_001.0
        expected_weight = 2.0 + expected_delta

        np.testing.assert_allclose(merged["weight"], expected_weight, rtol=1e-5)

    def test_multi_worker_highly_skewed_sample_distribution(self):
        """Stress-test: 5 workers with power-law sample distribution [10000, 100, 20, 5, 1]."""
        orchestrator = MLLifecycleOrchestrator()
        dim = 8
        base = {"weight": np.zeros(dim, dtype=np.float64)}

        counts = [10000, 100, 20, 5, 1]
        steps = [0.1, 0.5, 1.0, 5.0, 20.0]
        workers = [{"weight": np.ones(dim, dtype=np.float64) * s} for s in steps]

        merged = orchestrator.aggregate_valid_updates(
            base_checkpoint=base,
            worker_checkpoints=workers,
            sample_counts=counts,
            diloco_momentum=0.0,
        )

        total_samples = sum(counts)
        oracle_delta = sum(c * s for c, s in zip(counts, steps)) / total_samples
        np.testing.assert_allclose(merged["weight"], oracle_delta, rtol=1e-7)

    def test_diloco_outer_momentum_trajectory_oracle(self):
        """Verify DiLoCo outer momentum accumulation trajectory across 5 rounds."""
        orchestrator = MLLifecycleOrchestrator()
        dim = 4
        mu = 0.85
        init_cp = {"weight": np.zeros(dim, dtype=np.float64)}

        # Worker produces constant delta = +0.5 per round
        step_val = 0.5

        def worker_fn(r: int, cp: Dict[str, Any], part: Dict[str, Any]) -> Dict[str, Any]:
            return {"weight": cp["weight"] + step_val}

        # Track trajectory analytically:
        # v_0 = 0, W_0 = 0
        # Round 1: v_1 = step = 0.5; W_1 = W_0 + v_1 = 0.5
        # Round 2: v_2 = mu * v_1 + step = 0.85 * 0.5 + 0.5 = 0.925; W_2 = W_1 + v_2 = 1.425
        # Round 3: v_3 = mu * v_2 + step = 0.85 * 0.925 + 0.5 = 1.28625; W_3 = 2.71125
        # Round 4: v_4 = mu * v_3 + step = 0.85 * 1.28625 + 0.5 = 1.5933125; W_4 = 4.3045625
        # Round 5: v_5 = mu * v_4 + step = 0.85 * 1.5933125 + 0.5 = 1.854315625; W_5 = 6.158878125
        oracle_v = 0.0
        oracle_W = 0.0
        for _ in range(5):
            oracle_v = (mu * oracle_v) + step_val
            oracle_W += oracle_v

        final_cp = orchestrator.coordinate_synchronization_rounds(
            num_rounds=5,
            initial_checkpoint=init_cp,
            train_worker_fn=worker_fn,
            partitions=[{"shard_index": 0, "sample_count": 50}],
            diloco_momentum=mu,
        )

        np.testing.assert_allclose(final_cp["weight"], oracle_W, rtol=1e-6)

    def test_diloco_zero_momentum_equals_fedavg(self):
        """Verify that diloco_momentum=0.0 exactly matches FedAvg."""
        orchestrator = MLLifecycleOrchestrator()
        init_cp = {"weight": np.array([1.0, 2.0], dtype=np.float32)}

        def worker_fn(r: int, cp: Dict[str, Any], part: Dict[str, Any]) -> Dict[str, Any]:
            return {"weight": cp["weight"] + 0.5}

        # 3 rounds with momentum = 0.0 -> increments by 0.5 each round -> final = initial + 1.5
        res = orchestrator.coordinate_synchronization_rounds(
            num_rounds=3,
            initial_checkpoint=init_cp,
            train_worker_fn=worker_fn,
            partitions=[{"shard_index": 0, "sample_count": 100}],
            diloco_momentum=0.0,
        )
        expected = np.array([2.5, 3.5], dtype=np.float32)
        np.testing.assert_allclose(res["weight"], expected, rtol=1e-6)

    def test_diloco_antagonistic_gradient_cancellation(self):
        """Verify that equal-weight workers with opposite gradients cancel out cleanly."""
        orchestrator = MLLifecycleOrchestrator()
        base = {"weight": np.ones(4, dtype=np.float32)}

        w_pos = {"weight": np.ones(4, dtype=np.float32) + 2.0}  # delta = +2.0
        w_neg = {"weight": np.ones(4, dtype=np.float32) - 2.0}  # delta = -2.0

        res = orchestrator.aggregate_valid_updates(
            base_checkpoint=base,
            worker_checkpoints=[w_pos, w_neg],
            sample_counts=[500, 500],
            diloco_momentum=0.9,
        )
        # Delta cancels to 0.0 -> velocity is 0.0 -> weights remain 1.0
        np.testing.assert_allclose(res["weight"], np.ones(4, dtype=np.float32), rtol=1e-6)

    def test_diloco_single_worker_all_zero_samples_safely_handled(self):
        """Stress-test: sample_counts are all 0."""
        orchestrator = MLLifecycleOrchestrator()
        base = {"weight": np.array([5.0, 10.0], dtype=np.float32)}
        w0 = {"weight": np.array([6.0, 12.0], dtype=np.float32)}

        res = orchestrator.aggregate_valid_updates(
            base_checkpoint=base,
            worker_checkpoints=[w0],
            sample_counts=[0],
            diloco_momentum=0.0,
        )
        # With 0 samples, weights is [0.0], delta added is 0 -> retains base
        np.testing.assert_allclose(res["weight"], base["weight"], rtol=1e-6)


# ============================================================================
# Section 2: Validation Degradation Fallback
# ============================================================================

class TestValidationDegradationFallback:
    """Empirical challenge tests for Validation Degradation Fallback."""

    def test_deliberate_loss_divergence_triggers_best_worker_fallback(self):
        """Verify fallback when parameter averaging lands in high-loss barrier."""
        orchestrator = MLLifecycleOrchestrator()
        _, val_data = create_acoustic_multimodal_dataset(sample_count=100, n_features=4, random_seed=42)
        X_val, y_val = val_data

        base_cp = {"linear.weight": np.zeros(4, dtype=np.float32), "linear.bias": np.float32(0.0)}

        # Worker 0 converged to a low loss minimum
        w0_w = np.ones(4, dtype=np.float32) * 0.25
        w0_cp = {"linear.weight": w0_w, "linear.bias": np.float32(0.0)}

        # Worker 1 diverged badly
        w1_w = np.ones(4, dtype=np.float32) * 20.0
        w1_cp = {"linear.weight": w1_w, "linear.bias": np.float32(10.0)}

        # Average checkpoint (Worker 0 + Worker 1) / 2
        merged_w = (w0_w + w1_w) / 2.0
        merged_b = np.float32(5.0)
        merged_cp = {"linear.weight": merged_w, "linear.bias": merged_b}

        report = orchestrator.validate_against_baseline(
            merged_checkpoint=merged_cp,
            baseline_checkpoint=base_cp,
            worker_checkpoints=[w0_cp, w1_cp],
            val_dataset=val_data,
        )

        assert report.validation_degradation_detected is True
        assert report.selected_checkpoint_type == "best_worker_fallback"
        assert report.merged_val_loss > report.best_worker_val_loss
        assert report.best_worker_val_loss == report.per_worker_val_loss["worker_0"]
        # Improvement should be positive relative to baseline because worker_0 succeeded
        assert report.mse_improvement_percent > 0.0

    def test_real_3d_geometry_validation_degradation(self):
        """Verify validation degradation fallback on real 3D geometry features."""
        orchestrator = MLLifecycleOrchestrator()
        _, val_data = create_3d_geometry_multimodal_dataset(sample_count=100, random_seed=88)

        base_cp = {"weight": np.zeros(8, dtype=np.float32), "bias": np.float32(0.1)}

        # Worker 0 has good fit
        worker_0 = {"weight": np.ones(8, dtype=np.float32) * 0.05, "bias": np.float32(0.15)}
        # Worker 1 has degraded fit
        worker_1 = {"weight": np.ones(8, dtype=np.float32) * 2.0, "bias": np.float32(5.0)}
        # Merged is degraded
        merged = {"weight": np.ones(8, dtype=np.float32) * 1.025, "bias": np.float32(2.575)}

        report = orchestrator.validate_against_baseline(
            merged_checkpoint=merged,
            baseline_checkpoint=base_cp,
            worker_checkpoints=[worker_0, worker_1],
            val_dataset=val_data,
        )

        assert report.validation_degradation_detected is True
        assert report.selected_checkpoint_type == "best_worker_fallback"
        assert report.best_worker_val_loss == pytest.approx(report.per_worker_val_loss["worker_0"])

    def test_degradation_threshold_epsilon_boundary(self):
        """Test degradation activation at boundary (merged_loss > best_loss + 1e-9)."""
        orchestrator = MLLifecycleOrchestrator()

        # Custom eval_fn with exact controlled losses
        # Subcase A: merged is exactly equal to best worker -> NO degradation
        rep_equal = orchestrator.validate_against_baseline(
            merged_checkpoint={"w": 1.0},
            worker_checkpoints=[{"w": 1.0}],
            eval_fn=lambda cp, d: 5.0,
        )
        assert rep_equal.validation_degradation_detected is False
        assert rep_equal.selected_checkpoint_type == "merged"

        # Subcase B: merged is best_loss + 1e-10 (below 1e-9 epsilon) -> NO degradation
        rep_sub_eps = orchestrator.validate_against_baseline(
            merged_checkpoint={"w": 1.0},
            worker_checkpoints=[{"w": 0.5}],
            eval_fn=lambda cp, d: 5.0000000001 if cp.get("w") == 1.0 else 5.0,
        )
        assert rep_sub_eps.validation_degradation_detected is False
        assert rep_sub_eps.selected_checkpoint_type == "merged"

        # Subcase C: merged is best_loss + 1e-7 (above 1e-9 epsilon) -> DEGRADATION DETECTED
        rep_above_eps = orchestrator.validate_against_baseline(
            merged_checkpoint={"w": 1.0},
            worker_checkpoints=[{"w": 0.5}],
            eval_fn=lambda cp, d: 5.0000001 if cp.get("w") == 1.0 else 5.0,
        )
        assert rep_above_eps.validation_degradation_detected is True
        assert rep_above_eps.selected_checkpoint_type == "best_worker_fallback"

    def test_single_worker_no_fallback_needed(self):
        """Verify that when only 1 worker participates, merged == worker, so no degradation."""
        orchestrator = MLLifecycleOrchestrator()
        _, val_data = create_acoustic_multimodal_dataset(sample_count=50, n_features=8, random_seed=7)

        w0_cp = {"weight": np.ones(8, dtype=np.float32) * 0.1, "bias": np.float32(0.0)}

        report = orchestrator.validate_against_baseline(
            merged_checkpoint=w0_cp,
            worker_checkpoints=[w0_cp],
            val_dataset=val_data,
        )
        assert report.validation_degradation_detected is False
        assert report.selected_checkpoint_type == "merged"


# ============================================================================
# Section 3: Worker Resource Constraints & Micro-batching (<3.5GB RAM)
# ============================================================================

class TestWorkerConstraintsAndMicroBatching:
    """Empirical challenge tests for hardware auto-tuning and micro-batching."""

    @pytest.mark.parametrize("free_ram_gb,expected_low_ram,expected_micro_batch,expected_grad_accum", [
        (0.5, "1", "1", "4"),       # Severely constrained worker
        (2.0, "1", "1", "4"),       # 2GB worker
        (3.499, "1", "1", "4"),     # Just below 3.5GB threshold
        (3.500, "0", "0", "1"),     # Exactly at 3.5GB threshold
        (3.501, "0", "0", "1"),     # Just above 3.5GB threshold
        (8.0, "0", "0", "1"),       # Standard 8GB worker
        (64.0, "0", "0", "1"),      # High-memory 64GB workstation
    ])
    def test_ram_boundary_conditions_and_flags(
        self,
        free_ram_gb: float,
        expected_low_ram: str,
        expected_micro_batch: str,
        expected_grad_accum: str,
    ):
        """Stress-test: Exact boundary conditions for low-RAM mode auto-tuning."""
        orchestrator = MLLifecycleOrchestrator()
        worker = make_custom_worker(worker_id="w-boundary", cores=8, ram_gb=free_ram_gb)

        constraints = orchestrator.enforce_worker_constraints(worker)
        assert constraints["AIDAR_LOW_RAM_MODE"] == expected_low_ram
        assert constraints["AIDAR_MICRO_BATCHING"] == expected_micro_batch
        assert constraints["AIDAR_GRADIENT_ACCUMULATION"] == expected_grad_accum
        assert constraints["AIDAR_WINDOWS_SPAWN_SAFE"] == "1"

    @pytest.mark.parametrize("cores,expected_threads", [
        (1, "1"),      # Single-core machine: max(1, 1-1) = 1
        (2, "1"),      # Dual-core: max(1, 2-1) = 1
        (4, "3"),      # Quad-core: max(1, 4-1) = 3
        (6, "5"),      # Hexa-core: max(1, 6-1) = 5
        (7, "6"),      # 7-core: max(1, 7-1) = 6
        (8, "6"),      # 8-core boundary: max(1, 8-2) = 6
        (16, "14"),    # 16-core: max(1, 16-2) = 14
        (32, "30"),    # 32-core: max(1, 32-2) = 30
        (64, "62"),    # 64-core: max(1, 64-2) = 62
        (128, "126"),  # 128-core workstation: max(1, 128-2) = 126
    ])
    def test_cpu_thread_pool_scaling_rule(self, cores: int, expected_threads: str):
        """Stress-test: CPU thread pool locking across full core count range."""
        orchestrator = MLLifecycleOrchestrator()
        worker = make_custom_worker(worker_id=f"w-{cores}c", cores=cores, ram_gb=16.0)

        constraints = orchestrator.enforce_worker_constraints(worker)
        assert constraints["AIDAR_OPTIMAL_THREADS"] == expected_threads
        assert constraints["OMP_NUM_THREADS"] == expected_threads
        assert constraints["MKL_NUM_THREADS"] == expected_threads
        assert constraints["TORCH_NUM_THREADS"] == expected_threads
        assert constraints["OPENBLAS_NUM_THREADS"] == expected_threads

    def test_spec_parameters_updated_with_constraints(self):
        """Verify enforce_worker_constraints updates WorkloadSpec.parameters."""
        orchestrator = MLLifecycleOrchestrator()
        worker = make_custom_worker(worker_id="w-low", cores=4, ram_gb=2.0)
        spec = WorkloadSpec(
            workload_id="spec-test-1",
            job_id="job-1",
            task_type="ml_training",
            parameters={"existing_param": "keep_me"},
        )

        constraints = orchestrator.enforce_worker_constraints(worker, spec)
        assert spec.parameters["existing_param"] == "keep_me"
        assert spec.parameters["AIDAR_LOW_RAM_MODE"] == "1"
        assert spec.parameters["AIDAR_OPTIMAL_THREADS"] == "3"
        assert spec.parameters["AIDAR_MICRO_BATCHING"] == "1"
        assert spec.parameters["AIDAR_GRADIENT_ACCUMULATION"] == "4"

    def test_patch_torch_dataloader_halves_batch_size_under_low_ram(self, monkeypatch):
        """Stress-test: DataLoader auto-tuning under AIDAR_LOW_RAM_MODE=1."""
        monkeypatch.setenv("AIDAR_LOW_RAM_MODE", "1")
        monkeypatch.setenv("AIDAR_SHARD_START_RATIO", "0.0")
        monkeypatch.setenv("AIDAR_SHARD_END_RATIO", "1.0")

        patch_torch_dataloader()

        # Create sample dataset with 64 elements
        data = torch.randn(64, 4)
        targets = torch.randn(64, 1)
        dataset = TensorDataset(data, targets)

        # DataLoader with initial batch_size=32
        loader = DataLoader(dataset, batch_size=32, shuffle=False)
        # Should be halved to 16
        assert loader.batch_size == 16

        # DataLoader with initial batch_size=1 (should not become 0)
        loader_1 = DataLoader(dataset, batch_size=1, shuffle=False)
        assert loader_1.batch_size == 1

        # DataLoader with positional batch_size argument
        loader_pos = DataLoader(dataset, 32, False)
        assert loader_pos.batch_size == 16



# ============================================================================
# Section 4: Confirmed Adversarial Vulnerabilities & Empirical Bugs
# ============================================================================

class TestAdversarialFailureModes:
    """Empirical tests demonstrating confirmed failure modes in MLLifecycleOrchestrator."""

    def test_cross_job_diloco_velocity_shape_mismatch_crash(self):
        """Verify that DiLoCo velocity cache safely resets on shape mismatch across jobs."""
        orchestrator = MLLifecycleOrchestrator()

        # Job 1: 16-parameter model
        base1 = {"weight": np.zeros(16, dtype=np.float32)}
        w1 = [{"weight": np.ones(16, dtype=np.float32)}]
        orchestrator.aggregate_valid_updates(
            base_checkpoint=base1,
            worker_checkpoints=w1,
            sample_counts=[100],
            diloco_momentum=0.9,
        )
        assert orchestrator._diloco_velocity["weight"].shape == (16,)

        # Job 2: 8-parameter model on the same orchestrator instance
        base2 = {"weight": np.zeros(8, dtype=np.float32)}
        w2 = [{"weight": np.ones(8, dtype=np.float32)}]

        # Job 2 successfully completes without raising ValueError and produces valid shape (8,)
        res = orchestrator.aggregate_valid_updates(
            base_checkpoint=base2,
            worker_checkpoints=w2,
            sample_counts=[100],
            diloco_momentum=0.9,
        )
        assert res["weight"].shape == (8,)
        assert orchestrator._diloco_velocity["weight"].shape == (8,)

    def test_nan_merged_checkpoint_silent_bypass(self):
        """Verify that NaN in merged checkpoint triggers degradation detection and best worker fallback."""
        orchestrator = MLLifecycleOrchestrator()
        val_data = (np.ones((10, 4), dtype=np.float32), np.ones((10,), dtype=np.float32))

        # Merged checkpoint diverged to NaN
        merged_cp = {"weight": np.array([np.nan, 1.0, 1.0, 1.0], dtype=np.float32), "bias": np.float32(0.0)}
        # Worker has valid low loss
        worker_cp = {"weight": np.ones((4,), dtype=np.float32) * 0.25, "bias": np.float32(0.0)}

        report = orchestrator.validate_against_baseline(
            merged_checkpoint=merged_cp,
            worker_checkpoints=[worker_cp],
            val_dataset=val_data,
        )

        assert math.isnan(report.merged_val_loss)
        assert report.validation_degradation_detected is True
        assert report.selected_checkpoint_type == "best_worker_fallback"

    def test_nan_worker_checkpoint_ordering_sensitivity(self):
        """Verify order-independent best worker fallback when one worker checkpoint has NaN."""
        orchestrator = MLLifecycleOrchestrator()
        val_data = (np.ones((10, 4), dtype=np.float32), np.ones((10,), dtype=np.float32))

        cp_nan = {"weight": np.array([np.nan, 0, 0, 0], dtype=np.float32), "bias": np.float32(0.0)}
        cp_diverged = {"weight": np.ones((4,), dtype=np.float32) * 100.0, "bias": np.float32(50.0)}
        cp_good = {"weight": np.ones((4,), dtype=np.float32) * 0.25, "bias": np.float32(0.0)}

        # Order A: Worker 0 is NaN, Worker 1 is Good
        report_a = orchestrator.validate_against_baseline(
            merged_checkpoint=cp_diverged,
            worker_checkpoints=[cp_nan, cp_good],
            val_dataset=val_data,
        )
        assert report_a.best_worker_val_loss == 0.0
        assert report_a.validation_degradation_detected is True
        assert report_a.selected_checkpoint_type == "best_worker_fallback"

        # Order B: Worker 0 is Good, Worker 1 is NaN
        report_b = orchestrator.validate_against_baseline(
            merged_checkpoint=cp_diverged,
            worker_checkpoints=[cp_good, cp_nan],
            val_dataset=val_data,
        )
        assert report_b.best_worker_val_loss == 0.0
        assert report_b.validation_degradation_detected is True
        assert report_b.selected_checkpoint_type == "best_worker_fallback"

    def test_execution_spec_env_not_updated_due_to_attribute_typo(self):
        """Verify spec.execution_spec.env is correctly populated with worker constraints."""
        orchestrator = MLLifecycleOrchestrator()
        worker = make_custom_worker(worker_id="w-low", cores=4, ram_gb=2.0)

        exec_spec = ExecutionSpec(
            command="python",
            executable="python",
            args=["train.py"],
            env={"ORIGINAL": "1"},
        )
        spec = WorkloadSpec(
            workload_id="spec-typo-test",
            job_id="job-1",
            task_type="ml_training",
            parameters={},
            execution_spec=exec_spec,
        )

        orchestrator.enforce_worker_constraints(worker, spec)

        assert "AIDAR_LOW_RAM_MODE" in spec.parameters
        assert "AIDAR_LOW_RAM_MODE" in spec.execution_spec.env
        assert spec.execution_spec.env["AIDAR_LOW_RAM_MODE"] == "1"

    def test_torch_tensor_val_dataset_crashes_mean(self):
        """Verify PyTorch tensors in val_dataset execute cleanly in validation without TypeError."""
        orchestrator = MLLifecycleOrchestrator()
        X_val = torch.ones((10, 4), dtype=torch.float32)
        y_val = torch.ones((10,), dtype=torch.float32)
        merged_cp = {"weight": torch.ones(4) * 0.25, "bias": torch.tensor(0.0)}

        report = orchestrator.validate_against_baseline(
            merged_checkpoint=merged_cp,
            val_dataset=(X_val, y_val),
        )
        assert isinstance(report, ValidationReport)
        assert math.isfinite(report.merged_val_loss)

    def test_diloco_reset_velocity_method(self):
        """Verify reset_diloco_velocity clears all cached momentum states."""
        orchestrator = MLLifecycleOrchestrator()
        base = {"weight": np.zeros(4, dtype=np.float32)}
        w = [{"weight": np.ones(4, dtype=np.float32)}]
        orchestrator.aggregate_valid_updates(
            base_checkpoint=base,
            worker_checkpoints=w,
            sample_counts=[100],
            diloco_momentum=0.9,
        )
        assert len(orchestrator._diloco_velocity) > 0
        orchestrator.reset_diloco_velocity()
        assert len(orchestrator._diloco_velocity) == 0

    def test_aggregate_valid_updates_preserves_string_and_boolean_metadata(self):
        """Verify non-numeric metadata keys in checkpoints do not crash aggregation and are preserved."""
        orchestrator = MLLifecycleOrchestrator()
        w1 = {
            "checkpoint": {"weight": np.array([1.0, 2.0]), "model_name": "rvc_v2", "is_fp16": True},
            "sample_count": 100,
        }
        w2 = {
            "checkpoint": {"weight": np.array([3.0, 4.0]), "model_name": "rvc_v2", "is_fp16": True},
            "sample_count": 100,
        }
        res = orchestrator.aggregate_valid_updates(worker_updates=[w1, w2])
        np.testing.assert_allclose(res["weight"], np.array([2.0, 3.0]))
        assert res["model_name"] == "rvc_v2"
        assert res["is_fp16"] is True

    def test_aggregate_valid_updates_all_corrupt_without_base_returns_empty(self):
        """Verify that when worker_updates has only corrupt checkpoints and no base, returns empty dict."""
        orchestrator = MLLifecycleOrchestrator()
        w1 = {"checkpoint": {"weight": np.array([np.nan, 2.0])}, "sample_count": 100}
        w2 = {"checkpoint": {"weight": np.array([np.inf, 2.0])}, "sample_count": 100}
        res = orchestrator.aggregate_valid_updates(worker_updates=[w1, w2])
        assert res == {}

    def test_enforce_worker_constraints_propagates_shard_ratios_to_env(self):
        """Verify start_ratio and end_ratio in spec.parameters propagate as env variables."""
        orchestrator = MLLifecycleOrchestrator()
        worker = make_custom_worker(worker_id="w-shard", cores=8, ram_gb=16.0)
        spec = WorkloadSpec(
            workload_id="spec-shard-test",
            job_id="job-shard-1",
            task_type="ml_training",
            parameters={"start_ratio": 0.25, "end_ratio": 0.75},
            execution_spec=ExecutionSpec(command="python", executable="python", args=[]),
        )
        constraints = orchestrator.enforce_worker_constraints(worker, spec)
        assert spec.parameters["AIDAR_SHARD_START_RATIO"] == "0.25"
        assert spec.parameters["AIDAR_SHARD_END_RATIO"] == "0.75"
        assert spec.execution_spec.env["AIDAR_SHARD_START_RATIO"] == "0.25"
        assert spec.execution_spec.env["AIDAR_SHARD_END_RATIO"] == "0.75"
        assert constraints["AIDAR_SHARD_START_RATIO"] == "0.25"
        assert constraints["AIDAR_SHARD_END_RATIO"] == "0.75"

    def test_validate_against_baseline_all_workers_nan_with_valid_merged(self):
        """Verify validate_against_baseline handles case where all workers produced NaN but merged is finite."""
        orchestrator = MLLifecycleOrchestrator()
        val_data = (np.ones((10, 4), dtype=np.float32), np.ones((10,), dtype=np.float32))
        cp_nan1 = {"weight": np.array([np.nan, 0, 0, 0], dtype=np.float32), "bias": np.float32(0.0)}
        cp_nan2 = {"weight": np.array([np.inf, 0, 0, 0], dtype=np.float32), "bias": np.float32(0.0)}
        cp_valid_merged = {"weight": np.ones((4,), dtype=np.float32) * 0.25, "bias": np.float32(0.0)}

        report = orchestrator.validate_against_baseline(
            merged_checkpoint=cp_valid_merged,
            worker_checkpoints=[cp_nan1, cp_nan2],
            val_dataset=val_data,
        )
        assert math.isfinite(report.merged_val_loss)
        assert report.validation_degradation_detected is False
        assert report.selected_checkpoint_type == "merged"

    def test_inf_merged_checkpoint_triggers_degradation_fallback(self):
        """Stress-test: Merged checkpoint contains Inf, verify degradation fallback."""
        orchestrator = MLLifecycleOrchestrator()
        val_data = (np.ones((10, 4), dtype=np.float32), np.ones((10,), dtype=np.float32))

        # Merged checkpoint contains Inf
        merged_cp = {"weight": np.array([np.inf, 1.0, 1.0, 1.0], dtype=np.float32), "bias": np.float32(0.0)}
        worker_cp = {"weight": np.ones((4,), dtype=np.float32) * 0.25, "bias": np.float32(0.0)}

        report = orchestrator.validate_against_baseline(
            merged_checkpoint=merged_cp,
            worker_checkpoints=[worker_cp],
            val_dataset=val_data,
        )

        assert math.isinf(report.merged_val_loss)
        assert report.validation_degradation_detected is True
        assert report.selected_checkpoint_type == "best_worker_fallback"

    def test_nan_worker_checkpoint_ordering_sensitivity_with_loss_0_01(self):
        """Stress-test: Worker 0 NaN / Worker 1 loss 0.01 vs reverse ordering deterministically selects 0.01."""
        orchestrator = MLLifecycleOrchestrator()
        val_data = (np.ones((10, 1), dtype=np.float32), np.zeros((10,), dtype=np.float32))

        # Weight 0.1 on val_data gives (1.0 * 0.1 - 0.0)^2 = 0.01 loss
        cp_nan = {"weight": np.array([np.nan], dtype=np.float32), "bias": np.float32(0.0)}
        cp_001 = {"weight": np.array([0.1], dtype=np.float32), "bias": np.float32(0.0)}
        cp_diverged = {"weight": np.array([10.0], dtype=np.float32), "bias": np.float32(0.0)}

        # Order A: Worker 0 has NaN, Worker 1 has loss 0.01
        report_a = orchestrator.validate_against_baseline(
            merged_checkpoint=cp_diverged,
            worker_checkpoints=[cp_nan, cp_001],
            val_dataset=val_data,
        )
        assert report_a.best_worker_val_loss == pytest.approx(0.01, rel=1e-4)
        assert report_a.validation_degradation_detected is True
        assert report_a.selected_checkpoint_type == "best_worker_fallback"

        # Order B: Worker 0 has loss 0.01, Worker 1 has NaN
        report_b = orchestrator.validate_against_baseline(
            merged_checkpoint=cp_diverged,
            worker_checkpoints=[cp_001, cp_nan],
            val_dataset=val_data,
        )
        assert report_b.best_worker_val_loss == pytest.approx(0.01, rel=1e-4)
        assert report_b.validation_degradation_detected is True
        assert report_b.selected_checkpoint_type == "best_worker_fallback"

    def test_pytorch_tensor_val_dataset_randn_30_10_and_30_1(self):
        """Stress-test: val_dataset = (torch.randn(30, 10), torch.randn(30, 1)) completes without TypeError or warnings."""
        orchestrator = MLLifecycleOrchestrator()
        val_dataset = (torch.randn(30, 10), torch.randn(30, 1))

        # Checkpoint with PyTorch 1D tensor weight
        merged_cp_1d = {"weight": torch.randn(10), "bias": torch.tensor(0.0)}
        report_1d = orchestrator.validate_against_baseline(
            merged_checkpoint=merged_cp_1d,
            val_dataset=val_dataset,
        )
        assert isinstance(report_1d, ValidationReport)
        assert math.isfinite(report_1d.merged_val_loss)
        assert report_1d.sample_count_val == 30

        # Checkpoint with PyTorch 2D linear weight (1, 10)
        merged_cp_2d = {"linear.weight": torch.randn(1, 10), "linear.bias": torch.tensor(0.5)}
        report_2d = orchestrator.validate_against_baseline(
            merged_checkpoint=merged_cp_2d,
            val_dataset=val_dataset,
        )
        assert isinstance(report_2d, ValidationReport)
        assert math.isfinite(report_2d.merged_val_loss)
        assert report_2d.sample_count_val == 30

