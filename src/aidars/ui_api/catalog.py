"""Schema-driven workload catalog describing all real AIDAR compute workloads."""
from __future__ import annotations

from typing import Any, Dict, List, Literal, Optional, Sequence, Union

from pydantic import BaseModel, Field

WorkloadCategory = Literal["3D & VFX", "AI & ML", "Video", "General"]
FieldType = Literal["file", "directory", "select", "number", "boolean", "string"]
OutputPreviewType = Literal["image", "video", "metrics", "files"]


class SelectOption(BaseModel):
    """Enumerated option entry for a `select` FieldSchema."""

    value: str
    label: str


class FieldSchema(BaseModel):
    """Metadata describing one input field for auto-generated React forms."""

    key: str
    label: str
    type: FieldType
    required: bool = True
    default: Optional[Union[str, int, float, bool]] = None
    accept: Optional[List[str]] = None
    options: Optional[List[SelectOption]] = None
    min: Optional[float] = None
    max: Optional[float] = None
    step: Optional[float] = None
    help_text: Optional[str] = None
    advanced: bool = False


class WorkloadSchema(BaseModel):
    """Typed descriptor of an AIDAR distributed workload."""

    id: str
    label: str
    description: str
    category: WorkloadCategory
    requires_tools: List[str] = Field(default_factory=list)
    output_preview_type: OutputPreviewType
    fields: List[FieldSchema] = Field(default_factory=list)


class WorkloadCatalog:
    """Registry of self-describing WorkloadSchema entries backed by AIDAR adapters."""

    def __init__(self, schemas: Optional[Sequence[WorkloadSchema]] = None) -> None:
        items = list(schemas) if schemas is not None else _build_default_schemas()
        self._schemas: Dict[str, WorkloadSchema] = {s.id: s for s in items}

    def list_schemas(self) -> List[WorkloadSchema]:
        return list(self._schemas.values())

    def get(self, workload_type_id: str) -> Optional[WorkloadSchema]:
        return self._schemas.get(workload_type_id)

    def ids(self) -> List[str]:
        return list(self._schemas.keys())


def _build_default_schemas() -> List[WorkloadSchema]:
    return [
        WorkloadSchema(
            id="blender_single_frame",
            label="Blender High-Res Single Frame",
            description=(
                "Split a heavy single Cycles frame across the cluster using spatial screen buckets, "
                "collection passes, or cooperative Monte Carlo sample fusion."
            ),
            category="3D & VFX",
            requires_tools=["blender"],
            output_preview_type="image",
            fields=[
                FieldSchema(
                    key="input_path",
                    label="Blender Scene (.blend)",
                    type="file",
                    required=True,
                    accept=[".blend"],
                    help_text="Scene dependencies are automatically packed before distribution.",
                ),
                FieldSchema(
                    key="mode",
                    label="Split Strategy",
                    type="select",
                    required=True,
                    default="buckets",
                    options=[
                        SelectOption(value="buckets", label="Spatial Border Buckets (Pixel-Identical Stitch)"),
                        SelectOption(value="passes", label="Collection Render Passes (Low-RAM Safe)"),
                        SelectOption(value="samples", label="Monte Carlo Sample Fusion"),
                    ],
                ),
                FieldSchema(
                    key="samples",
                    label="Samples",
                    type="number",
                    required=True,
                    default=128,
                    min=1,
                    max=16384,
                    step=1,
                ),
                FieldSchema(
                    key="resolution_scale",
                    label="Resolution Scale (%)",
                    type="number",
                    required=False,
                    default=100,
                    min=10,
                    max=400,
                    step=5,
                ),
                FieldSchema(
                    key="export_aov_exr",
                    label="Export 16-bit Multi-Layer AOV EXR",
                    type="boolean",
                    required=False,
                    default=False,
                    help_text="Includes Cryptomatte, diffuse, glossy, transmission, and shadow passes.",
                    advanced=True,
                ),
                FieldSchema(
                    key="requires_gpu",
                    label="Prefer GPU Acceleration",
                    type="boolean",
                    required=False,
                    default=False,
                    advanced=True,
                ),
            ],
        ),
        WorkloadSchema(
            id="blender_fluid_navier_stokes",
            label="Blender Fluid Bake + Render",
            description=(
                "Synchronous multi-domain REPLAY Mantaflow fluid bake on the highest-RAM node "
                "followed by distributed multi-PC frame rendering and optional MP4 compilation."
            ),
            category="3D & VFX",
            requires_tools=["blender"],
            output_preview_type="video",
            fields=[
                FieldSchema(
                    key="input_path",
                    label="Fluid Scene (.blend)",
                    type="file",
                    required=True,
                    accept=[".blend"],
                ),
                FieldSchema(
                    key="frame_start",
                    label="Start Frame",
                    type="number",
                    required=True,
                    default=1,
                    min=0,
                    max=100000,
                    step=1,
                ),
                FieldSchema(
                    key="frame_end",
                    label="End Frame",
                    type="number",
                    required=True,
                    default=48,
                    min=1,
                    max=100000,
                    step=1,
                ),
                FieldSchema(
                    key="grid_resolution",
                    label="Fluid Domain Resolution",
                    type="number",
                    required=False,
                    default=64,
                    min=16,
                    max=1024,
                    step=8,
                    advanced=True,
                ),
                FieldSchema(
                    key="compile_mp4",
                    label="Compile Chronological MP4 Output",
                    type="boolean",
                    required=False,
                    default=True,
                    help_text="Reorders CAS frames via frame_manifest.json and encodes an MP4 video.",
                ),
            ],
        ),
        WorkloadSchema(
            id="blender_animation",
            label="Blender Animation Sequence",
            description="Distribute contiguous animation frame chunks proportionally by cluster node compute power.",
            category="3D & VFX",
            requires_tools=["blender"],
            output_preview_type="image",
            fields=[
                FieldSchema(
                    key="input_path",
                    label="Blender Scene (.blend)",
                    type="file",
                    required=True,
                    accept=[".blend"],
                ),
                FieldSchema(
                    key="frame_start",
                    label="Start Frame",
                    type="number",
                    required=True,
                    default=1,
                    min=0,
                    max=100000,
                    step=1,
                ),
                FieldSchema(
                    key="frame_end",
                    label="End Frame",
                    type="number",
                    required=True,
                    default=24,
                    min=1,
                    max=100000,
                    step=1,
                ),
                FieldSchema(
                    key="samples",
                    label="Samples per Frame",
                    type="number",
                    required=False,
                    default=64,
                    min=1,
                    max=16384,
                    step=1,
                ),
                FieldSchema(
                    key="output_format",
                    label="Output Image Format",
                    type="select",
                    required=False,
                    default="PNG",
                    options=[
                        SelectOption(value="PNG", label="PNG (8/16-bit RGBA)"),
                        SelectOption(value="OPEN_EXR_MULTILAYER", label="Multi-Layer OpenEXR"),
                    ],
                    advanced=True,
                ),
            ],
        ),
        WorkloadSchema(
            id="ml_distributed_training",
            label="Distributed ML Training & Fine-Tuning",
            description=(
                "Hardware-adaptive multi-PC training across heterogeneous nodes with low-RAM micro-batching "
                "and coordinated FedAvg / Data-Parallel checkpoint synchronization."
            ),
            category="AI & ML",
            requires_tools=[],
            output_preview_type="metrics",
            fields=[
                FieldSchema(
                    key="dataset_path",
                    label="Dataset Folder or File",
                    type="directory",
                    required=True,
                ),
                FieldSchema(
                    key="script_path",
                    label="Training Script (.py)",
                    type="file",
                    required=False,
                    accept=[".py"],
                    help_text="Optional custom Python entry script for PyTorch/custom training loops.",
                ),
                FieldSchema(
                    key="platform",
                    label="Training Platform / Adapter",
                    type="select",
                    required=True,
                    default="pytorch",
                    options=[
                        SelectOption(value="pytorch", label="PyTorch (Universal Trainer)"),
                        SelectOption(value="rvc", label="RVC Voice Conversion"),
                        SelectOption(value="kohya", label="Kohya sd-scripts (LoRA / DreamBooth)"),
                        SelectOption(value="comfyui", label="ComfyUI Batch Graph"),
                        SelectOption(value="voicebox", label="Voicebox Acoustic Pipeline"),
                    ],
                ),
                FieldSchema(
                    key="epochs",
                    label="Epochs / Sync Rounds",
                    type="number",
                    required=True,
                    default=5,
                    min=1,
                    max=1000,
                    step=1,
                ),
                FieldSchema(
                    key="batch_size",
                    label="Batch Size",
                    type="number",
                    required=True,
                    default=16,
                    min=1,
                    max=4096,
                    step=1,
                ),
                FieldSchema(
                    key="strategy",
                    label="Distribution Strategy",
                    type="select",
                    required=True,
                    default="DATA_PARALLEL",
                    options=[
                        SelectOption(value="DATA_PARALLEL", label="Data Parallel (Synchronized Checkpoints)"),
                        SelectOption(value="FEDERATED_LEARNING", label="Federated Learning (FedAvg / DiLoCo)"),
                    ],
                ),
            ],
        ),
        WorkloadSchema(
            id="pytorch_ddp_training",
            label="PyTorch DDP Multi-Node Training",
            description="Windows/LAN-safe PyTorch DistributedDataParallel rank dispatch with power-weighted sampling.",
            category="AI & ML",
            requires_tools=[],
            output_preview_type="metrics",
            fields=[
                FieldSchema(
                    key="script_path",
                    label="DDP Training Script (.py)",
                    type="file",
                    required=True,
                    accept=[".py"],
                ),
                FieldSchema(
                    key="dataset_path",
                    label="Dataset File or Folder",
                    type="directory",
                    required=False,
                ),
                FieldSchema(
                    key="epochs",
                    label="Epochs",
                    type="number",
                    required=True,
                    default=3,
                    min=1,
                    max=1000,
                    step=1,
                ),
                FieldSchema(
                    key="batch_size",
                    label="Batch Size",
                    type="number",
                    required=False,
                    default=32,
                    min=1,
                    max=4096,
                    step=1,
                    advanced=True,
                ),
            ],
        ),
        WorkloadSchema(
            id="video_distributed_render",
            label="Video & DaVinci Segment Transcode",
            description="Split video clips, image sequences, or DaVinci Resolve projects across cluster workers via FFmpeg.",
            category="Video",
            requires_tools=["ffmpeg"],
            output_preview_type="video",
            fields=[
                FieldSchema(
                    key="input_video_path",
                    label="Input Video, Image Sequence, or DaVinci Project",
                    type="file",
                    required=True,
                    accept=[".mp4", ".mov", ".mkv", ".avi", ".drp", ".dra", ".png", ".exr"],
                ),
                FieldSchema(
                    key="codec",
                    label="Video Codec",
                    type="select",
                    required=True,
                    default="libx264",
                    options=[
                        SelectOption(value="libx264", label="H.264 (libx264)"),
                        SelectOption(value="libx265", label="H.265 / HEVC (libx265)"),
                        SelectOption(value="prores_ks", label="Apple ProRes"),
                    ],
                ),
                FieldSchema(
                    key="preset",
                    label="Encoding Preset",
                    type="select",
                    required=False,
                    default="medium",
                    options=[
                        SelectOption(value="ultrafast", label="Ultrafast"),
                        SelectOption(value="fast", label="Fast"),
                        SelectOption(value="medium", label="Medium (Balanced)"),
                        SelectOption(value="slow", label="Slow (High Quality)"),
                    ],
                    advanced=True,
                ),
                FieldSchema(
                    key="segment_duration",
                    label="Segment Duration (seconds)",
                    type="number",
                    required=False,
                    default=10,
                    min=1,
                    max=3600,
                    step=1,
                ),
                FieldSchema(
                    key="output_path",
                    label="Output Filename / Path",
                    type="string",
                    required=False,
                    default="output.mp4",
                    advanced=True,
                ),
            ],
        ),
        WorkloadSchema(
            id="llm_inference",
            label="Local LLM Inference (Ollama)",
            description="Run hardware-scaled local Ollama chat/generate prompts across cluster CPU/GPU nodes.",
            category="AI & ML",
            requires_tools=[],
            output_preview_type="files",
            fields=[
                FieldSchema(
                    key="model",
                    label="Ollama Model Tag",
                    type="string",
                    required=True,
                    default="llama3.2",
                    help_text="Model name installed in Ollama (e.g. llama3.2, deepseek-r1:8b).",
                ),
                FieldSchema(
                    key="prompt",
                    label="Prompt",
                    type="string",
                    required=True,
                ),
                FieldSchema(
                    key="max_tokens",
                    label="Max Output Tokens",
                    type="number",
                    required=False,
                    default=512,
                    min=16,
                    max=8192,
                    step=32,
                ),
                FieldSchema(
                    key="temperature",
                    label="Temperature",
                    type="number",
                    required=False,
                    default=0.3,
                    min=0.0,
                    max=2.0,
                    step=0.05,
                    advanced=True,
                ),
            ],
        ),
        WorkloadSchema(
            id="custom_script",
            label="Custom Python Script",
            description="Stage a Python script cleanly into CAS and run it inside an isolated worker sandbox.",
            category="General",
            requires_tools=[],
            output_preview_type="files",
            fields=[
                FieldSchema(
                    key="script_path",
                    label="Python Script (.py)",
                    type="file",
                    required=True,
                    accept=[".py"],
                ),
                FieldSchema(
                    key="args",
                    label="CLI Arguments (space-separated)",
                    type="string",
                    required=False,
                    default="",
                    advanced=True,
                ),
                FieldSchema(
                    key="expected_output_count",
                    label="Expected Output File Count",
                    type="number",
                    required=False,
                    default=0,
                    min=0,
                    max=10000,
                    step=1,
                    advanced=True,
                ),
            ],
        ),
    ]
