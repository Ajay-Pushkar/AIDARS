# Project: Distributed ML Lifecycle Orchestrator & Platform Adapters

## Architecture
The Distributed ML Lifecycle Orchestrator (`MLLifecycleOrchestrator` in `src/aidars/adapters/ml_training/lifecycle.py`) provides an end-to-end, mandate-compliant distributed ML execution framework for AIDAR across heterogeneous worker clusters.
- **Scientific Mandates**:
  - *Zero Artificial Metric Bonuses*: No hardcoded multipliers or synthetic score bonuses. Every metric is computed via real forward-pass inference on an independent held-out validation set (`val_dataset`). Fallback to verified best worker checkpoint if merged weights degrade validation loss.
  - *Anti-Blind Averaging*: Strictly prohibits uncoordinated model averaging. Requires synchronized global checkpoint $W^{(r-1)}$, bounded local steps $\tau$, and weight delta $\Delta W_i^{(r)}$ aggregation with sample-count weighting ($w_i = n_i / \sum n_j$) or DiLoCo outer momentum. Rejection of NaN/Inf updates.
  - *Strict Honesty*: Explicitly tags and validates execution paradigms (`DATA_PARALLEL`, `MODEL_PARALLEL`, `FEDERATED_LEARNING`, `TASK_PARALLEL`). Independent jobs or preprocessing pipelines are never claimed as single-model training.
  - *Real Multimodal Datasets*: Acoustic features extracted from real 24kHz `.wav` audio and 3D surface/radiance features from real 3D geometry, strictly partitioned into an 80% Training Set and 20% Held-Out Independent Validation Set.
- **10-Step Lifecycle Pipeline**:
  1. `detect_workload`: Framework and platform detection (PyTorch, ONNX, Sklearn, RVC, Kohya, ComfyUI, Voicebox).
  2. `inspect_requirements`: Model parameter count, RAM footprint estimation (`estimated_ram_mb`), worker profiling.
  3. `select_distribution_strategy`: Strategy selection based on model size, hardware, and task type.
  4. `partition_workload`: Continuous throughput-proportional partitioning bounded by worker RAM.
  5. `dispatch_to_workers`: Staging checkpoints and partitions into CAS, pinning `WorkloadSpec` chunks.
  6. `enforce_worker_constraints`: CPU thread pool locking (`torch.set_num_threads`, `OMP_NUM_THREADS`), micro-batching (<3.5GB RAM), script materialization on disk for Windows `spawn` safety.
  7. `coordinate_synchronization_rounds`: Multi-round synchronization coordinating $W^{(r-1)}$ and local updates.
  8. `recover_failed_worker_shard`: Dynamic re-queuing of failed worker partitions onto healthy workers without aborting global training.
  9. `aggregate_valid_updates`: Power/sample-weighted weight delta aggregation; NaN/Inf rejection.
  10. `validate_against_baseline`: Forward-pass inference on held-out validation set; degradation detection and fallback.
- **Platform Adapters & Runners**:
  - `RVCAdapter` & `rvc_runner.py`: Stage 1-3 preprocessing as `TASK_PARALLEL`, Stage 4 VITS training as `DATA_PARALLEL`.
  - `KohyaAdapter`: LoRA/DreamBooth training as `DATA_PARALLEL`, LAN subnet detection (`GLOO_SOCKET_IFNAME`), low-RAM flags.
  - `ComfyUIAdapter` & `comfyui_runner.py`: Workflow JSON parsing, batch/seed dispatch as `TASK_PARALLEL`.
  - `VoiceboxAdapter` & `voicebox_runner.py`: Preprocessing as `TASK_PARALLEL`, acoustic model updates as `FEDERATED_LEARNING`.
- **Custom Python SDK**:
  - `src/aidars/sdk/ml.py` & `src/aidars/sdk/__init__.py`: `@aidars.ml.distributed_train`, `AidarSynchronizedDataLoader`, `AidarModelParallelPipeline` (layer offloading + LoRA), `AidarValidationGate`.

## Feature Inventory
| # | Feature | Description | Milestone | Source |
|---|---------|-------------|-----------|--------|
| 1 | Zero Artificial Metric Bonuses | Pure empirical forward-pass evaluation on held-out validation set | M1 | ORIGINAL_REQUEST R1 |
| 2 | Anti-Blind Averaging | Synchronized initial checkpoint, bounded local steps, weight delta aggregation | M1 | ORIGINAL_REQUEST R1 |
| 3 | Strict Honesty in Paradigms | Explicit declaration and validation of DATA_PARALLEL, MODEL_PARALLEL, FEDERATED_LEARNING, TASK_PARALLEL | M1 | ORIGINAL_REQUEST R1 |
| 4 | Real Multimodal Datasets | Real 24kHz audio and 3D geometry features strictly split 80% train / 20% val | M1 | ORIGINAL_REQUEST R1 |
| 5 | 10-Step Lifecycle Orchestration | Full implementation of detect, inspect, select, partition, dispatch, constraints, sync, recover, aggregate, validate | M1 | ORIGINAL_REQUEST R2 |
| 6 | Worker Failure Recovery | Re-queue failed shard onto healthy worker from current round checkpoint | M1 | ORIGINAL_REQUEST R2 |
| 7 | RVC Platform Adapter & Runner | 3 preprocessing stages as TASK_PARALLEL, Stage 4 training as DATA_PARALLEL; physical runner script | M2 | ORIGINAL_REQUEST R3 |
| 8 | Kohya Platform Adapter | accelerate/torchrun wrapper, GLOO_SOCKET_IFNAME auto-detection, low-RAM flags | M2 | ORIGINAL_REQUEST R3 |
| 9 | ComfyUI Platform Adapter & Runner | Workflow JSON graph partitioning into TASK_PARALLEL; physical runner script | M2 | ORIGINAL_REQUEST R3 |
| 10 | Voicebox Platform Adapter & Runner | Acoustic feature prep as TASK_PARALLEL, acoustic model training as FEDERATED_LEARNING; physical runner script | M2 | ORIGINAL_REQUEST R3 |
| 11 | Custom Python ML SDK | @distributed_train, AidarSynchronizedDataLoader, AidarModelParallelPipeline, AidarValidationGate, package __init__.py | M3 | ORIGINAL_REQUEST R3 |
| 12 | Runtime Constraints & CLI Hardening | Micro-batching (<3.5GB RAM), CPU thread locking, Windows spawn safety, ml_run.py timeout | M3 | ORIGINAL_REQUEST R2, R4 |
| 13 | Comprehensive E2E Test Suite | 100% test pass across unit and integration suites in CPU-only mode | M4 | Acceptance Criteria |
| 14 | Adversarial Hardening & Forensic Audit | Adversarial verification of mandates and zero tolerance integrity audit | M4 | Project Quality Gate |

## Milestones
| # | Name | Scope | Dependencies | Status |
|---|------|-------|-------------|--------|
| M1 | Lifecycle Core & Mandates | 10-step lifecycle orchestrator, multimodal datasets (80/20 split), empirical validation, failure recovery | None | PLANNED |
| M2 | Platform Adapters & Runners | RVC, Kohya, ComfyUI, Voicebox adapters and physical runner modules (`rvc_runner.py`, `comfyui_runner.py`, `voicebox_runner.py`) | M1 | PLANNED |
| M3 | Custom ML SDK & Runtime Hardening | `src/aidars/sdk/` package, `sitecustomize_hook.py`, CLI offline connection timeout hardening | M1 | PLANNED |
| M4 | E2E Testing & Adversarial Hardening | Full unit/integration test pass (100%), adversarial stress testing, Forensic Integrity Audit | M1, M2, M3 | PLANNED |

## Interface Contracts

### MLLifecycleOrchestrator (`src/aidars/adapters/ml_training/lifecycle.py`)
```python
class DistributionStrategy(str, Enum):
    DATA_PARALLEL = "DATA_PARALLEL"
    MODEL_PARALLEL = "MODEL_PARALLEL"
    FEDERATED_LEARNING = "FEDERATED_LEARNING"
    TASK_PARALLEL = "TASK_PARALLEL"

class MLLifecycleOrchestrator:
    def detect_workload(self, command: List[str], script_path: Optional[str] = None, config: Optional[Dict[str, Any]] = None) -> WorkloadDetectionResult: ...
    def inspect_requirements(self, script_path: str, dataset_path: Optional[str] = None, workers: Optional[List[WorkerInfo]] = None) -> InspectionResult: ...
    def select_distribution_strategy(self, inspection: InspectionResult, workers: List[WorkerInfo], framework: str = "pytorch", platform: str = "custom_python") -> DistributionStrategy: ...
    def partition_workload(self, strategy: DistributionStrategy, workers: List[WorkerInfo], inspection: InspectionResult, script_path: str, dataset_path: Optional[str] = None) -> List[WorkloadSpec]: ...
    def dispatch_to_workers(self, specs: List[WorkloadSpec], workers: List[WorkerInfo], cas_adapter: Any) -> Dict[str, Any]: ...
    def enforce_worker_constraints(self, worker: WorkerInfo, spec: WorkloadSpec) -> Dict[str, str]: ...
    def coordinate_synchronization_rounds(self, global_checkpoint_path: str, workers: List[WorkerInfo], total_rounds: int = 1, local_steps: int = 100) -> List[Dict[str, Any]]: ...
    def recover_failed_worker_shard(self, failed_worker_id: str, failed_spec: WorkloadSpec, healthy_workers: List[WorkerInfo], current_round_checkpoint: str) -> WorkloadSpec: ...
    def aggregate_valid_updates(self, worker_updates: List[Dict[str, Any]], aggregation_method: str = "fedavg") -> Dict[str, Any]: ...
    def validate_against_baseline(self, merged_state_dict: Dict[str, Any], initial_checkpoint: Dict[str, Any], val_dataset: Any, single_pc_baseline_metrics: Optional[Dict[str, float]] = None) -> ValidationReport: ...
```

### Platform Adapters (`src/aidars/adapters/ml_training/platforms/`)
- `RVCAdapter.evaluate_request(req) -> List[WorkloadSpec]`
  - Stages `slice`, `extract_f0`, `hubert`, `preprocess` -> `execution_paradigm = "TASK_PARALLEL"`
  - Stage `train` -> `execution_paradigm = "DATA_PARALLEL"`
  - Runner module: `aidars.adapters.ml_training.platforms.rvc_runner`
- `KohyaAdapter.evaluate_request(req) -> List[WorkloadSpec]`
  - `execution_paradigm = "DATA_PARALLEL"`
  - Lan detection: `detect_lan_network_interface(master_addr)`
  - Low-RAM options: `--gradient_checkpointing`, `--cache_latents_to_disk`
- `ComfyUIAdapter.evaluate_request(req) -> List[WorkloadSpec]`
  - `execution_paradigm = "TASK_PARALLEL"`
  - Divides prompt seeds across workers
  - Runner module: `aidars.adapters.ml_training.platforms.comfyui_runner`
- `VoiceboxAdapter.evaluate_request(req) -> List[WorkloadSpec]`
  - Preprocessing stages -> `execution_paradigm = "TASK_PARALLEL"`
  - Acoustic training -> `execution_paradigm = "FEDERATED_LEARNING"`
  - Runner module: `aidars.adapters.ml_training.platforms.voicebox_runner`

### Custom Python SDK (`src/aidars/sdk/ml.py`)
```python
def distributed_train(epochs: int = 1, batch_size: int = 32, strategy: str = "DATA_PARALLEL"): ...

class AidarSynchronizedDataLoader:
    def __init__(self, dataset, batch_size: int = 32, shuffle: bool = True, rank: int = 0, world_size: int = 1): ...

class AidarModelParallelPipeline:
    def __init__(self, model: Any): ...
    def configure_cpu_offload(self): ...
    def inject_lora(self, r: int = 8, lora_alpha: int = 16): ...

class AidarValidationGate:
    @staticmethod
    def evaluate_checkpoint(model: Any, val_dataset: Any) -> float: ...
    @staticmethod
    def verify_no_degradation(merged_loss: float, baseline_loss: float) -> bool: ...
```

## Code Layout
```
src/aidars/
├── adapters/
│   └── ml_training/
│       ├── __init__.py
│       ├── adapter.py                # MLTrainingAdapter
│       ├── lifecycle.py              # MLLifecycleOrchestrator (10-step lifecycle)
│       ├── merger.py                 # Weight merging & FedAvg/DiLoCo
│       ├── sitecustomize_hook.py     # Runtime worker constraints & DataLoader patching
│       └── platforms/
│           ├── __init__.py           # Platform exports
│           ├── rvc.py                # RVCAdapter
│           ├── rvc_runner.py         # RVC physical runner script
│           ├── kohya.py              # KohyaAdapter
│           ├── comfyui.py            # ComfyUIAdapter
│           ├── comfyui_runner.py     # ComfyUI physical runner script
│           ├── voicebox.py           # VoiceboxAdapter
│           └── voicebox_runner.py    # Voicebox physical runner script
├── sdk/
│   ├── __init__.py                   # SDK exports
│   └── ml.py                         # AidarMLSDK, @distributed_train, DataLoader, Pipeline, Gate
└── cli/
    └── ml_run.py                     # aidars-ml-run CLI entrypoint

tests/
├── unit/
│   └── adapters/
│       ├── test_ml_lifecycle.py      # Lifecycle & mandate verification tests
│       └── test_ml_training_universal.py # Sharding, mergers, and CLI flow tests
└── integration/
    └── adapters/
        └── test_ml_e2e_adversarial.py # Multi-worker E2E, recovery, adversarial tests
```
