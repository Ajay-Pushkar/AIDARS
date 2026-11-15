"""Empirical Adversarial Test Suite - Challenger 1 (Milestone 1 Iteration 2).

Systematic verification and stress-testing of Worker 2's remediations:
1. `aggregate_valid_updates`:
   - Corrupt update at index 0 (with valid update at index 1): verify no NaN leak into aggregated weights.
   - Corrupt update at index 1 (with valid update at index 0): verify no NaN leak.
   - Multiple / interleaved corrupt updates with power-law sample weighting.
   - All updates corrupt: verify `{}` returned (or clean base if provided, never corrupt base).
   - Checkpoints with non-numeric metadata strings/booleans (`model_name="rvc_v2"`, `is_fp16=True`): verify clean pass and metadata retention.
   - DiLoCo sequential jobs with varying feature dimensions: verify no `ValueError` broadcast mismatch across 1D, 2D, 3D, and scalar shapes.
   - DiLoCo cache clearing via `reset_diloco_velocity()`.
2. `enforce_worker_constraints`:
   - Verify `spec.execution_spec.env` contains `AIDAR_LOW_RAM_MODE="1"` and `AIDAR_OPTIMAL_THREADS` on low-RAM profiles.
   - Crisp RAM threshold tests (3.499GB vs 3.500GB) and boundary handling.
   - Thread pool scaling rules (1, 2, 4, 8, 16, 64 cores) across all thread env vars.
   - Verify `AIDAR_SHARD_START_RATIO` and `AIDAR_SHARD_END_RATIO` propagation to both `spec.parameters` and `spec.execution_spec.env`.
   - Handling of ExecutionSpec as Pydantic model, dictionary, and None.
3. `validate_against_baseline` IEEE 754 & PyTorch tensor stress-tests:
   - PyTorch tensor inputs with `requires_grad=True`.
   - Order-independent fallback when NaN/Inf is present.
"""
from __future__ import annotations

import copy
import math
from typing import Any, Dict, List

import numpy as np
import pytest
import torch

from aidars.adapters.ml_training.lifecycle import (
    DistributionStrategy,
    InspectionResult,
    MLLifecycleOrchestrator,
    ValidationReport,
    create_acoustic_multimodal_dataset,
)
from aidars.distributed.models import (
    ExecutionSpec,
    WorkerInfo,
    WorkerResourceProfile,
    WorkloadSpec,
)


def make_test_worker(
    worker_id: str,
    cores: int = 8,
    ram_gb: float = 16.0,
    has_gpu: bool = False,
    ram_available_bytes: int | None = None,
) -> WorkerInfo:
    """Helper to construct WorkerInfo with explicit resource parameters."""
    avail_bytes = ram_available_bytes if ram_available_bytes is not None else int(ram_gb * 1024**3)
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
        ram_available_bytes=avail_bytes,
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
# Section 1: Stress-testing aggregate_valid_updates
# ============================================================================

class TestAggregateValidUpdatesAdversarial:
    """Adversarial challenge tests for aggregate_valid_updates."""

    def test_corrupt_update_at_index_0_worker_updates_format(self):
        """Worker 0 is corrupt (NaN), Worker 1 is valid -> verify no NaN leak in aggregated weights."""
        orchestrator = MLLifecycleOrchestrator()
        corrupt_0 = {
            "checkpoint": {
                "linear.weight": np.array([np.nan, 2.0, 3.0], dtype=np.float32),
                "linear.bias": np.array([0.5], dtype=np.float32),
            },
            "sample_count": 100,
        }
        valid_1 = {
            "checkpoint": {
                "linear.weight": np.array([10.0, 20.0, 30.0], dtype=np.float32),
                "linear.bias": np.array([5.0], dtype=np.float32),
            },
            "sample_count": 200,
        }

        res = orchestrator.aggregate_valid_updates(worker_updates=[corrupt_0, valid_1])

        assert "linear.weight" in res
        assert not np.any(np.isnan(res["linear.weight"])), "NaN leaked from corrupt update at index 0!"
        assert not np.any(np.isinf(res["linear.weight"])), "Inf detected in aggregated weights!"
        np.testing.assert_allclose(res["linear.weight"], valid_1["checkpoint"]["linear.weight"])
        np.testing.assert_allclose(res["linear.bias"], valid_1["checkpoint"]["linear.bias"])

    def test_corrupt_update_at_index_0_base_checkpoint_format(self):
        """Worker 0 is corrupt (+Inf), Worker 1 is valid, with explicit clean base_checkpoint."""
        orchestrator = MLLifecycleOrchestrator()
        base = {
            "weight": np.array([1.0, 1.0, 1.0], dtype=np.float32),
            "bias": np.array([0.0], dtype=np.float32),
        }
        w0_inf = {
            "weight": np.array([np.inf, 2.0, 3.0], dtype=np.float32),
            "bias": np.array([0.5], dtype=np.float32),
        }
        w1_valid = {
            "weight": np.array([3.0, 5.0, 7.0], dtype=np.float32),
            "bias": np.array([2.0], dtype=np.float32),
        }

        res = orchestrator.aggregate_valid_updates(
            base_checkpoint=base,
            worker_checkpoints=[w0_inf, w1_valid],
            sample_counts=[50, 150],
        )

        assert not np.any(np.isnan(res["weight"]))
        assert not np.any(np.isinf(res["weight"]))
        # Since w0 is rejected, delta comes solely from w1: base + (w1 - base) = w1
        np.testing.assert_allclose(res["weight"], w1_valid["weight"])
        np.testing.assert_allclose(res["bias"], w1_valid["bias"])

    def test_corrupt_update_at_index_1_worker_updates_format(self):
        """Worker 0 is valid, Worker 1 is corrupt (NaN & -Inf) -> verify clean aggregation."""
        orchestrator = MLLifecycleOrchestrator()
        valid_0 = {
            "checkpoint": {
                "w": np.array([4.0, 8.0, 12.0], dtype=np.float32),
                "b": np.array([1.0], dtype=np.float32),
            },
            "sample_count": 500,
        }
        corrupt_1 = {
            "checkpoint": {
                "w": np.array([1.0, -np.inf, np.nan], dtype=np.float32),
                "b": np.array([np.nan], dtype=np.float32),
            },
            "sample_count": 100,
        }

        res = orchestrator.aggregate_valid_updates(worker_updates=[valid_0, corrupt_1])

        assert not np.any(np.isnan(res["w"])), "NaN leaked from corrupt update at index 1!"
        assert not np.any(np.isinf(res["w"])), "Inf leaked from corrupt update at index 1!"
        np.testing.assert_allclose(res["w"], valid_0["checkpoint"]["w"])
        np.testing.assert_allclose(res["b"], valid_0["checkpoint"]["b"])

    def test_corrupt_update_at_index_1_base_checkpoint_format(self):
        """Worker 0 is valid, Worker 1 is corrupt (-Inf), with base_checkpoint."""
        orchestrator = MLLifecycleOrchestrator()
        base = {"w": np.zeros(4, dtype=np.float64)}
        w0 = {"w": np.ones(4, dtype=np.float64) * 2.5}
        w1_corrupt = {"w": np.array([1.0, 2.0, -np.inf, 4.0], dtype=np.float64)}

        res = orchestrator.aggregate_valid_updates(
            base_checkpoint=base,
            worker_checkpoints=[w0, w1_corrupt],
            sample_counts=[100, 200],
        )

        assert not np.any(np.isnan(res["w"]))
        assert not np.any(np.isinf(res["w"]))
        np.testing.assert_allclose(res["w"], w0["w"])

    def test_interleaved_corrupt_and_valid_updates_sample_weighting(self):
        """5 workers: [corrupt, valid(100), corrupt, valid(300), corrupt] with exact sample weighting."""
        orchestrator = MLLifecycleOrchestrator()
        base = {"w": np.zeros(3, dtype=np.float64)}

        w_corrupt_0 = {"w": np.array([np.nan, 0.0, 0.0])}
        w_valid_1 = {"w": np.array([2.0, 4.0, 6.0])}  # 100 samples
        w_corrupt_2 = {"w": np.array([0.0, np.inf, 0.0])}
        w_valid_3 = {"w": np.array([6.0, 8.0, 10.0])} # 300 samples
        w_corrupt_4 = {"w": np.array([-np.inf, -np.inf, np.nan])}

        res = orchestrator.aggregate_valid_updates(
            base_checkpoint=base,
            worker_checkpoints=[w_corrupt_0, w_valid_1, w_corrupt_2, w_valid_3, w_corrupt_4],
            sample_counts=[10, 100, 50, 300, 20],
        )

        # Expected: weighted average of valid 1 and valid 3
        # total_samples = 400. w1_weight = 100/400 = 0.25, w3_weight = 300/400 = 0.75
        expected = 0.25 * w_valid_1["w"] + 0.75 * w_valid_3["w"]
        assert not np.any(np.isnan(res["w"]))
        assert not np.any(np.isinf(res["w"]))
        np.testing.assert_allclose(res["w"], expected)

    def test_all_updates_corrupt_returns_empty_when_no_base(self):
        """When all worker updates are corrupt and no base is provided, returns empty dict {}."""
        orchestrator = MLLifecycleOrchestrator()
        u0 = {"checkpoint": {"w": np.array([np.nan, 1.0])}, "sample_count": 100}
        u1 = {"checkpoint": {"w": np.array([np.inf, 2.0])}, "sample_count": 200}
        u2 = {"checkpoint": {"w": np.array([-np.inf, 3.0])}, "sample_count": 50}

        res = orchestrator.aggregate_valid_updates(worker_updates=[u0, u1, u2])
        assert res == {}, f"Expected empty dict, got {res}"

    def test_all_updates_corrupt_returns_clean_base_when_base_is_finite(self):
        """When all worker updates are corrupt but base_checkpoint is finite, returns clean base."""
        orchestrator = MLLifecycleOrchestrator()
        clean_base = {
            "weight": np.array([1.0, 2.0, 3.0], dtype=np.float32),
            "bias": np.array([0.5], dtype=np.float32),
        }
        w0 = {"weight": np.array([np.nan, 2.0, 3.0], dtype=np.float32)}
        w1 = {"weight": np.array([np.inf, 2.0, 3.0], dtype=np.float32)}

        res = orchestrator.aggregate_valid_updates(
            base_checkpoint=clean_base,
            worker_checkpoints=[w0, w1],
            sample_counts=[100, 100],
        )

        assert res is not clean_base, "Must return a deep copy of base, not reference"
        np.testing.assert_allclose(res["weight"], clean_base["weight"])
        np.testing.assert_allclose(res["bias"], clean_base["bias"])

    def test_all_updates_corrupt_and_base_corrupt_returns_empty(self):
        """If both base_checkpoint and worker checkpoints are corrupt, never return corrupt base."""
        orchestrator = MLLifecycleOrchestrator()
        corrupt_base = {"weight": np.array([np.nan, 0.0])}
        w0 = {"weight": np.array([np.nan, 1.0])}

        res = orchestrator.aggregate_valid_updates(
            base_checkpoint=corrupt_base,
            worker_checkpoints=[w0],
        )
        assert res == {}, f"Expected empty dict for corrupt base, got {res}"

    def test_empty_updates_list_returns_empty(self):
        """Passing empty worker_updates or no checkpoints returns empty dict."""
        orchestrator = MLLifecycleOrchestrator()
        assert orchestrator.aggregate_valid_updates(worker_updates=[]) == {}
        assert orchestrator.aggregate_valid_updates(base_checkpoint=None) == {}

    def test_checkpoints_with_non_numeric_metadata_strings_and_booleans(self):
        """Non-numeric metadata strings/booleans must pass cleanly and be preserved in aggregated dict."""
        orchestrator = MLLifecycleOrchestrator()
        base = {
            "weight": np.array([1.0, 2.0], dtype=np.float32),
            "bias": np.array([0.1], dtype=np.float32),
            "model_name": "rvc_v2",
            "is_fp16": True,
            "architecture": "vits_flow",
            "sample_rate": 40000,
            "training_tags": ["speech", "v2", "production"],
        }
        w0 = {
            "weight": np.array([2.0, 3.0], dtype=np.float32),
            "bias": np.array([0.2], dtype=np.float32),
            "model_name": "rvc_v2",
            "is_fp16": True,
        }
        w1 = {
            "weight": np.array([4.0, 5.0], dtype=np.float32),
            "bias": np.array([0.4], dtype=np.float32),
            "model_name": "rvc_v2",
            "is_fp16": True,
        }

        res = orchestrator.aggregate_valid_updates(
            base_checkpoint=base,
            worker_checkpoints=[w0, w1],
            sample_counts=[100, 100],
        )

        # Numerical keys properly aggregated
        np.testing.assert_allclose(res["weight"], np.array([3.0, 4.0]))
        np.testing.assert_allclose(res["bias"], np.array([0.3]))

        # Non-numeric keys preserved verbatim
        assert res["model_name"] == "rvc_v2"
        assert res["is_fp16"] is True
        assert res["architecture"] == "vits_flow"
        assert res["sample_rate"] == 40000
        assert res["training_tags"] == ["speech", "v2", "production"]

        # Ensure deepcopy isolation: mutating base tags does not affect result
        base["training_tags"].append("mutated")
        assert "mutated" not in res["training_tags"]

    def test_diloco_sequential_jobs_varying_feature_dimensions(self):
        """DiLoCo outer momentum across sequential runs with different parameter shapes."""
        orchestrator = MLLifecycleOrchestrator()

        # Job 1: 1D vector shape (16,)
        base1 = {"weight": np.zeros(16, dtype=np.float32)}
        w1 = [{"weight": np.ones(16, dtype=np.float32) * 2.0}]
        res1 = orchestrator.aggregate_valid_updates(
            base_checkpoint=base1,
            worker_checkpoints=w1,
            sample_counts=[100],
            diloco_momentum=0.9,
        )
        assert res1["weight"].shape == (16,)
        assert orchestrator._diloco_velocity["weight"].shape == (16,)

        # Job 2: 1D vector shape (8,) on SAME orchestrator instance
        base2 = {"weight": np.zeros(8, dtype=np.float32)}
        w2 = [{"weight": np.ones(8, dtype=np.float32) * 3.0}]
        res2 = orchestrator.aggregate_valid_updates(
            base_checkpoint=base2,
            worker_checkpoints=w2,
            sample_counts=[100],
            diloco_momentum=0.9,
        )
        assert res2["weight"].shape == (8,)
        assert orchestrator._diloco_velocity["weight"].shape == (8,)

        # Job 3: 2D matrix shape (4, 4)
        base3 = {"weight": np.zeros((4, 4), dtype=np.float32)}
        w3 = [{"weight": np.ones((4, 4), dtype=np.float32)}]
        res3 = orchestrator.aggregate_valid_updates(
            base_checkpoint=base3,
            worker_checkpoints=w3,
            sample_counts=[100],
            diloco_momentum=0.8,
        )
        assert res3["weight"].shape == (4, 4)
        assert orchestrator._diloco_velocity["weight"].shape == (4, 4)

        # Job 4: 3D tensor shape (2, 3, 4)
        base4 = {"weight": np.zeros((2, 3, 4), dtype=np.float32)}
        w4 = [{"weight": np.ones((2, 3, 4), dtype=np.float32) * 0.5}]
        res4 = orchestrator.aggregate_valid_updates(
            base_checkpoint=base4,
            worker_checkpoints=w4,
            sample_counts=[100],
            diloco_momentum=0.7,
        )
        assert res4["weight"].shape == (2, 3, 4)
        assert orchestrator._diloco_velocity["weight"].shape == (2, 3, 4)

        # Job 5: Scalar
        base5 = {"weight": np.float32(0.0)}
        w5 = [{"weight": np.float32(1.0)}]
        res5 = orchestrator.aggregate_valid_updates(
            base_checkpoint=base5,
            worker_checkpoints=w5,
            sample_counts=[100],
            diloco_momentum=0.5,
        )
        assert res5["weight"].shape == ()
        assert orchestrator._diloco_velocity["weight"].shape == ()

    def test_reset_diloco_velocity_clears_state(self):
        """Verify reset_diloco_velocity clears cached momentum states."""
        orchestrator = MLLifecycleOrchestrator()
        base = {"w": np.zeros(10, dtype=np.float32)}
        orchestrator.aggregate_valid_updates(
            base_checkpoint=base,
            worker_checkpoints=[{"w": np.ones(10, dtype=np.float32)}],
            sample_counts=[100],
            diloco_momentum=0.9,
        )
        assert len(orchestrator._diloco_velocity) > 0
        orchestrator.reset_diloco_velocity()
        assert len(orchestrator._diloco_velocity) == 0


# ============================================================================
# Section 2: Stress-testing enforce_worker_constraints
# ============================================================================

class TestEnforceWorkerConstraintsAdversarial:
    """Adversarial challenge tests for enforce_worker_constraints."""

    @pytest.mark.parametrize("ram_gb,expected_low_ram,expected_micro,expected_grad_accum", [
        (0.5, "1", "1", "4"),
        (1.0, "1", "1", "4"),
        (2.0, "1", "1", "4"),
        (3.499, "1", "1", "4"),
        (3.500, "0", "0", "1"),
        (3.501, "0", "0", "1"),
        (8.0, "0", "0", "1"),
        (32.0, "0", "0", "1"),
    ])
    def test_low_ram_mode_and_execution_spec_env_injection(
        self, ram_gb, expected_low_ram, expected_micro, expected_grad_accum
    ):
        """Verify AIDAR_LOW_RAM_MODE, MICRO_BATCHING, and GRADIENT_ACCUMULATION in spec.execution_spec.env."""
        orchestrator = MLLifecycleOrchestrator()
        worker = make_test_worker("w-ram", cores=8, ram_gb=ram_gb)

        exec_spec = ExecutionSpec(
            command="python",
            executable="python",
            args=["train.py"],
            env={"EXISTING_VAR": "keep_me"},
        )
        spec = WorkloadSpec(
            workload_id="spec-ram-test",
            job_id="job-ram",
            task_type="ml_training",
            parameters={},
            execution_spec=exec_spec,
        )

        constraints = orchestrator.enforce_worker_constraints(worker, spec)

        # Check returned constraints dict
        assert constraints["AIDAR_LOW_RAM_MODE"] == expected_low_ram
        assert constraints["AIDAR_MICRO_BATCHING"] == expected_micro
        assert constraints["AIDAR_GRADIENT_ACCUMULATION"] == expected_grad_accum

        # Check spec.parameters
        assert spec.parameters["AIDAR_LOW_RAM_MODE"] == expected_low_ram

        # Check spec.execution_spec.env
        assert spec.execution_spec.env["AIDAR_LOW_RAM_MODE"] == expected_low_ram
        assert spec.execution_spec.env["AIDAR_MICRO_BATCHING"] == expected_micro
        assert spec.execution_spec.env["AIDAR_GRADIENT_ACCUMULATION"] == expected_grad_accum
        # Check pre-existing env var is preserved
        assert spec.execution_spec.env["EXISTING_VAR"] == "keep_me"

    @pytest.mark.parametrize("cores,expected_threads", [
        (1, "1"),
        (2, "1"),
        (4, "3"),
        (6, "5"),
        (7, "6"),
        (8, "6"),
        (16, "14"),
        (32, "30"),
        (64, "62"),
        (128, "126"),
    ])
    def test_cpu_thread_pool_locking_and_env_propagation(self, cores, expected_threads):
        """Verify AIDAR_OPTIMAL_THREADS and all thread variables in spec.execution_spec.env."""
        orchestrator = MLLifecycleOrchestrator()
        worker = make_test_worker("w-cpu", cores=cores, ram_gb=16.0)

        exec_spec = ExecutionSpec(command="python", executable="python", args=[])
        spec = WorkloadSpec(
            workload_id="spec-cpu-test",
            job_id="job-cpu",
            task_type="ml_training",
            parameters={},
            execution_spec=exec_spec,
        )

        constraints = orchestrator.enforce_worker_constraints(worker, spec)

        thread_keys = [
            "AIDAR_OPTIMAL_THREADS",
            "OMP_NUM_THREADS",
            "MKL_NUM_THREADS",
            "OPENBLAS_NUM_THREADS",
            "VECLIB_MAXIMUM_THREADS",
            "NUMEXPR_NUM_THREADS",
            "TORCH_NUM_THREADS",
        ]
        for key in thread_keys:
            assert constraints[key] == expected_threads, f"Failed on {key} for {cores} cores"
            assert spec.parameters[key] == expected_threads
            assert spec.execution_spec.env[key] == expected_threads

        assert spec.execution_spec.env["PYTHONUNBUFFERED"] == "1"
        assert spec.execution_spec.env["AIDAR_WINDOWS_SPAWN_SAFE"] == "1"

    def test_shard_ratio_propagation_float(self):
        """Verify start_ratio and end_ratio floats in spec.parameters propagate to env."""
        orchestrator = MLLifecycleOrchestrator()
        worker = make_test_worker("w-shard", cores=8, ram_gb=16.0)
        spec = WorkloadSpec(
            workload_id="spec-shard-1",
            job_id="job-1",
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

    def test_shard_ratio_propagation_zero_and_one(self):
        """Verify boundary start_ratio=0 and end_ratio=1 propagate correctly."""
        orchestrator = MLLifecycleOrchestrator()
        worker = make_test_worker("w-shard-bound", cores=8, ram_gb=16.0)
        spec = WorkloadSpec(
            workload_id="spec-shard-bound",
            job_id="job-1",
            task_type="ml_training",
            parameters={"start_ratio": 0.0, "end_ratio": 1.0},
            execution_spec=ExecutionSpec(command="python", executable="python", args=[]),
        )

        orchestrator.enforce_worker_constraints(worker, spec)

        assert spec.execution_spec.env["AIDAR_SHARD_START_RATIO"] == "0.0"
        assert spec.execution_spec.env["AIDAR_SHARD_END_RATIO"] == "1.0"

    def test_shard_ratio_absent_does_not_inject_none(self):
        """When parameters do not contain shard ratios, ratios are not injected."""
        orchestrator = MLLifecycleOrchestrator()
        worker = make_test_worker("w-no-shard", cores=8, ram_gb=16.0)
        spec = WorkloadSpec(
            workload_id="spec-no-shard",
            job_id="job-1",
            task_type="ml_training",
            parameters={},
            execution_spec=ExecutionSpec(command="python", executable="python", args=[]),
        )

        constraints = orchestrator.enforce_worker_constraints(worker, spec)

        assert "AIDAR_SHARD_START_RATIO" not in constraints
        assert "AIDAR_SHARD_END_RATIO" not in constraints
        assert "AIDAR_SHARD_START_RATIO" not in spec.execution_spec.env
        assert "AIDAR_SHARD_END_RATIO" not in spec.execution_spec.env

    def test_execution_spec_as_dictionary(self):
        """Verify support when execution_spec is a dict (or object with dict representation)."""
        orchestrator = MLLifecycleOrchestrator()
        worker = make_test_worker("w-dict", cores=4, ram_gb=2.0)

        # Mocking spec with execution_spec as dict
        class MockSpec:
            def __init__(self):
                self.parameters = {"start_ratio": 0.1, "end_ratio": 0.9}
                self.execution_spec = {"env": {"CUSTOM_KEY": "val"}, "environment_variables": {}}

        mock_spec = MockSpec()
        orchestrator.enforce_worker_constraints(worker, mock_spec)

        assert mock_spec.execution_spec["env"]["AIDAR_LOW_RAM_MODE"] == "1"
        assert mock_spec.execution_spec["env"]["AIDAR_OPTIMAL_THREADS"] == "3"
        assert mock_spec.execution_spec["env"]["AIDAR_SHARD_START_RATIO"] == "0.1"
        assert mock_spec.execution_spec["env"]["AIDAR_SHARD_END_RATIO"] == "0.9"
        assert mock_spec.execution_spec["env"]["CUSTOM_KEY"] == "val"
        assert mock_spec.execution_spec["environment_variables"]["AIDAR_LOW_RAM_MODE"] == "1"

    def test_worker_profile_zero_or_none_ram_defaults_to_low_ram(self):
        """When worker ram_available_bytes is None or 0, safely activates low RAM mode."""
        orchestrator = MLLifecycleOrchestrator()
        worker_zero = make_test_worker("w-zero", cores=4, ram_gb=8.0, ram_available_bytes=0)
        constraints = orchestrator.enforce_worker_constraints(worker_zero, None)
        assert constraints["AIDAR_LOW_RAM_MODE"] == "1"

    def test_none_spec_and_none_worker_handled_cleanly(self):
        """Worker=None and Spec=None executes without crash, returning safe defaults."""
        orchestrator = MLLifecycleOrchestrator()
        constraints = orchestrator.enforce_worker_constraints(None, None)
        assert constraints["AIDAR_LOW_RAM_MODE"] == "0"
        assert constraints["AIDAR_OPTIMAL_THREADS"] == "3"  # default 4 cores -> 3 threads


# ============================================================================
# Section 3: Stress-testing validate_against_baseline
# ============================================================================

class TestValidateAgainstBaselineAdversarial:
    """Adversarial challenge tests for validate_against_baseline."""

    def test_pytorch_tensor_inputs_with_gradients(self):
        """Verify PyTorch tensors with requires_grad=True execute without TypeError."""
        orchestrator = MLLifecycleOrchestrator()
        X_val = torch.randn(20, 8, requires_grad=True)
        y_val = torch.randn(20, requires_grad=True)

        w = torch.randn(8, requires_grad=True)
        b = torch.tensor(0.5, requires_grad=True)
        merged_cp = {"linear.weight": w, "linear.bias": b}

        report = orchestrator.validate_against_baseline(
            merged_checkpoint=merged_cp,
            val_dataset=(X_val, y_val),
        )

        assert isinstance(report, ValidationReport)
        assert math.isfinite(report.merged_val_loss)
        assert report.sample_count_val == 20

    def test_order_independent_best_worker_loss_with_nan_and_inf(self):
        """Verify order independence when evaluating worker checkpoints containing NaN or Inf."""
        orchestrator = MLLifecycleOrchestrator()
        val_data = (np.ones((10, 2), dtype=np.float32), np.ones((10,), dtype=np.float32))

        cp_nan = {"weight": np.array([np.nan, 0.0]), "bias": 0.0}
        cp_inf = {"weight": np.array([np.inf, 0.0]), "bias": 0.0}
        cp_good_1 = {"weight": np.array([0.5, 0.5]), "bias": 0.0}  # loss = 0.0
        cp_good_2 = {"weight": np.array([0.25, 0.25]), "bias": 0.0} # loss = 0.25

        # Order 1: [NaN, Inf, Good1, Good2]
        r1 = orchestrator.validate_against_baseline(
            merged_checkpoint=cp_good_2,
            worker_checkpoints=[cp_nan, cp_inf, cp_good_1, cp_good_2],
            val_dataset=val_data,
        )
        assert r1.best_worker_val_loss == 0.0
        assert r1.validation_degradation_detected is True
        assert r1.selected_checkpoint_type == "best_worker_fallback"

        # Order 2: [Good2, Good1, Inf, NaN]
        r2 = orchestrator.validate_against_baseline(
            merged_checkpoint=cp_good_2,
            worker_checkpoints=[cp_good_2, cp_good_1, cp_inf, cp_nan],
            val_dataset=val_data,
        )
        assert r2.best_worker_val_loss == 0.0
        assert r2.validation_degradation_detected is True
        assert r2.selected_checkpoint_type == "best_worker_fallback"

    def test_nan_merged_loss_always_triggers_degradation_detection(self):
        """IEEE 754: Merged loss is NaN -> must detect degradation and fallback."""
        orchestrator = MLLifecycleOrchestrator()
        val_data = (np.ones((5, 2), dtype=np.float32), np.ones((5,), dtype=np.float32))
        merged_diverged = {"weight": np.array([np.nan, np.nan]), "bias": 0.0}
        good_worker = {"weight": np.array([0.5, 0.5]), "bias": 0.0}

        report = orchestrator.validate_against_baseline(
            merged_checkpoint=merged_diverged,
            worker_checkpoints=[good_worker],
            val_dataset=val_data,
        )

        assert math.isnan(report.merged_val_loss)
        assert report.validation_degradation_detected is True
        assert report.selected_checkpoint_type == "best_worker_fallback"
