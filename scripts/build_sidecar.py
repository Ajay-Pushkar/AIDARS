"""1-command PyInstaller packager bundling the Python sidecar into Tauri resources."""
from __future__ import annotations

import argparse
from pathlib import Path
import shutil
import subprocess
import sys
from typing import List, Optional, Sequence

_REPO_ROOT = Path(__file__).resolve().parents[1]
_SIDECAR_ENTRY = _REPO_ROOT / "src" / "aidars" / "ui_api" / "sidecar.py"
_DIST_ROOT = _REPO_ROOT / "build" / "sidecar_dist"
_WORK_ROOT = _REPO_ROOT / "build" / "sidecar_work"
_SPEC_ROOT = _REPO_ROOT / "build"
_TAURI_SIDECAR_DIR = _REPO_ROOT / "desktop" / "src-tauri" / "resources" / "sidecar" / "aidar-engine"

_HIDDEN_IMPORTS: List[str] = [
    "uvicorn",
    "uvicorn.logging",
    "uvicorn.loops",
    "uvicorn.loops.auto",
    "uvicorn.protocols",
    "uvicorn.protocols.http",
    "uvicorn.protocols.http.auto",
    "uvicorn.protocols.websockets",
    "uvicorn.protocols.websockets.auto",
    "uvicorn.lifespan",
    "uvicorn.lifespan.on",
    "fastapi",
    "pydantic",
    "aidars.adapters",
    "aidars.adapters.blender",
    "aidars.adapters.blender.adapter",
    "aidars.adapters.blender.fluid_cache",
    "aidars.adapters.blender.single_frame",
    "aidars.adapters.custom.adapter",
    "aidars.adapters.ffmpeg.adapter",
    "aidars.adapters.llm.adapter",
    "aidars.adapters.ml_training.adapter",
    "aidars.adapters.pytorch_ddp.adapter",
    "aidars.adapters.video_rendering.adapter",
]


def build_pyinstaller_command() -> List[str]:
    cmd: List[str] = [
        sys.executable,
        "-m",
        "PyInstaller",
        "--onedir",
        "--noconfirm",
        "--clean",
        "--name",
        "aidar-engine",
        "--paths",
        str(_REPO_ROOT / "src"),
        "--distpath",
        str(_DIST_ROOT),
        "--workpath",
        str(_WORK_ROOT),
        "--specpath",
        str(_SPEC_ROOT),
    ]
    for mod in _HIDDEN_IMPORTS:
        cmd.extend(["--hidden-import", mod])
    cmd.append(str(_SIDECAR_ENTRY))
    return cmd


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Package AIDAR Python sidecar via PyInstaller into Tauri bundle resources."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Verify paths and print exact PyInstaller + Tauri build commands without running PyInstaller.",
    )
    args = parser.parse_args(argv)

    if not _SIDECAR_ENTRY.is_file():
        print(f"ERROR: Sidecar entrypoint not found at {_SIDECAR_ENTRY}", file=sys.stderr)
        return 1
    if not (_REPO_ROOT / "desktop" / "src-tauri" / "tauri.conf.json").is_file():
        print("ERROR: Tauri configuration missing under desktop/src-tauri/tauri.conf.json", file=sys.stderr)
        return 1

    pyinstaller_cmd = build_pyinstaller_command()
    tauri_build_cmd = ["npm", "run", "tauri", "build"]

    if args.dry_run:
        print("AIDAR Sidecar Packager (--dry-run)")
        print(f"  Entrypoint : {_SIDECAR_ENTRY}")
        print(f"  Target dir : {_TAURI_SIDECAR_DIR}")
        print(f"  PyInstaller: {subprocess.list2cmdline(pyinstaller_cmd)}")
        print(f"  Tauri build: (cd desktop && {' '.join(tauri_build_cmd)})")
        return 0

    proc = subprocess.run(pyinstaller_cmd, check=False)
    if proc.returncode != 0:
        print(f"ERROR: PyInstaller failed with exit code {proc.returncode}", file=sys.stderr)
        return proc.returncode

    built_dir = _DIST_ROOT / "aidar-engine"
    if not built_dir.is_dir():
        print(f"ERROR: Expected PyInstaller output directory missing: {built_dir}", file=sys.stderr)
        return 1

    if _TAURI_SIDECAR_DIR.exists():
        shutil.rmtree(_TAURI_SIDECAR_DIR)
    _TAURI_SIDECAR_DIR.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(built_dir, _TAURI_SIDECAR_DIR)
    print(f"Copied bundled sidecar to {_TAURI_SIDECAR_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
