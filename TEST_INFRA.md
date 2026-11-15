# E2E Test Infra: Distributed ML Lifecycle & Adapters

## Test Philosophy
- Opaque-box, requirement-driven. Derived strictly from `ORIGINAL_REQUEST.md`.
- Zero artificial metric bonuses: pure empirical validation via forward pass inference on held-out validation sets.
- Strict anti-blind averaging: model delta aggregation starting from identical synchronized checkpoints.
- Methodology: Category-Partition + Boundary Value Analysis (BVA) + Pairwise Combinatorial + Real-World Workloads.

## Feature Inventory
| # | Feature | Source (Requirement) | Tier 1 | Tier 2 | Tier 3 |
|---|---------|----------------------|:------:|:------:|:------:|
| 1 | Zero Artificial Metric Bonuses | ORIGINAL_REQUEST R1 | 5 | 5 | ✓ |
| 2 | Anti-Blind Averaging & Synchronized Checkpoints | ORIGINAL_REQUEST R1 | 5 | 5 | ✓ |
| 3 | Strict Honesty in Paradigms | ORIGINAL_REQUEST R1 | 5 | 5 | ✓ |
| 4 | Real Multimodal Datasets (Audio & 3D Geometry) | ORIGINAL_REQUEST R1 | 5 | 5 | ✓ |
| 5 | 10-Step Lifecycle Pipeline | ORIGINAL_REQUEST R2 | 5 | 5 | ✓ |
| 6 | Dynamic Worker Failure Recovery | ORIGINAL_REQUEST R2 | 5 | 5 | ✓ |
| 7 | RVC Platform Adapter & Runner | ORIGINAL_REQUEST R3 | 5 | 5 | ✓ |
| 8 | Kohya Platform Adapter | ORIGINAL_REQUEST R3 | 5 | 5 | ✓ |
| 9 | ComfyUI Platform Adapter & Runner | ORIGINAL_REQUEST R3 | 5 | 5 | ✓ |
| 10 | Voicebox Platform Adapter & Runner | ORIGINAL_REQUEST R3 | 5 | 5 | ✓ |
| 11 | Custom Python ML SDK | ORIGINAL_REQUEST R3 | 5 | 5 | ✓ |
| 12 | Runtime Constraints & Spawn Safety | ORIGINAL_REQUEST R2, R4 | 5 | 5 | ✓ |

## Test Architecture
- **Test Runners**:
  - `pytest tests/unit/adapters/test_ml_lifecycle.py -v`
  - `pytest tests/unit/adapters/test_ml_training_universal.py -v`
  - `pytest tests/integration/adapters/test_ml_e2e_adversarial.py -v`
  - Complete suite: `pytest tests/unit/adapters tests/integration/adapters -v`
- **Pass/Fail Semantics**: All tests must exit with code 0. Zero test failures, zero regressions.
- **Environment Bridging**: System Python site-packages bridged via `PYTHONPATH` or `pyvenv.cfg` for CPU-only PyTorch and NumPy support.

## Real-World Application Scenarios (Tier 4)
| # | Scenario | Features Exercised | Complexity |
|---|----------|--------------------|------------|
| 1 | Heterogeneous Cluster Multi-Worker Collaborative Training | F1, F2, F3, F5, F11 | High |
| 2 | Mid-Round Worker Crash & Automatic Shard Reassignment | F5, F6, F11 | High |
| 3 | Real Acoustic Audio Feature Slicing and VITS Generator Training | F4, F7, F10 | Medium |
| 4 | 3D Ray-Tracing Geometry Feature Extraction & Surface Training | F4, F5, F11 | Medium |
| 5 | ComfyUI High-Throughput Batch Generation Dispatch | F3, F9, F12 | Medium |
| 6 | Low-RAM Worker Micro-Batching & Adapter Injection | F5, F8, F11, F12 | High |

## Coverage Thresholds
- Tier 1: ≥5 per feature (Total ≥ 60)
- Tier 2: ≥5 per feature where boundaries exist (Total ≥ 60)
- Tier 3: pairwise coverage of major feature interactions (Total ≥ 12)
- Tier 4: ≥6 realistic application scenarios
