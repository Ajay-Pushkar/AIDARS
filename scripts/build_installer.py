"""1-command standalone Windows installer builder for AIDAR Desktop."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
from typing import Dict, List, Optional, Sequence

_REPO_ROOT = Path(__file__).resolve().parents[1]
_DESKTOP_DIR = _REPO_ROOT / "desktop"
_TAURI_DIR = _DESKTOP_DIR / "src-tauri"
_BUNDLE_DIR = _TAURI_DIR / "target" / "release" / "bundle"
_TARGET_RUST_TOOLCHAIN = "stable-x86_64-pc-windows-gnullvm"


def detect_llvm_mingw_bin() -> Optional[Path]:
    """Locate llvm-mingw bin containing windres under LOCALAPPDATA or PATH."""
    local_app_data = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
    mingw_root = Path(local_app_data) / "llvm-mingw"
    if mingw_root.is_dir():
        for windres in sorted(mingw_root.rglob("*windres*.exe"), reverse=True):
            return windres.parent
    for candidate in ("x86_64-w64-mingw32-windres", "llvm-windres", "windres"):
        found = shutil.which(candidate)
        if found:
            return Path(found).parent
    return None


def build_tauri_env(mingw_bin: Optional[Path] = None) -> Dict[str, str]:
    """Prepare isolated environment targeting stable-x86_64-pc-windows-gnullvm + llvm-mingw."""
    env = os.environ.copy()
    env["RUSTUP_TOOLCHAIN"] = _TARGET_RUST_TOOLCHAIN
    cargo_bin = Path.home() / ".cargo" / "bin"
    prefixes: List[str] = []
    if cargo_bin.is_dir():
        prefixes.append(str(cargo_bin))
    if mingw_bin is not None:
        prefixes.append(str(mingw_bin))
    if prefixes:
        env["PATH"] = os.pathsep.join(prefixes + [env.get("PATH", "")])
    return env


def collect_installer_artifacts(bundle_dir: Path = _BUNDLE_DIR) -> List[Path]:
    """Return built NSIS .exe and MSI installer files sorted by path."""
    if not bundle_dir.is_dir():
        return []
    artifacts: List[Path] = []
    for sub in ("nsis", "msi"):
        sub_dir = bundle_dir / sub
        if sub_dir.is_dir():
            for p in sorted(sub_dir.glob("*")):
                if p.is_file() and p.suffix.lower() in (".exe", ".msi"):
                    artifacts.append(p)
    return artifacts


def _npm_exe() -> str:
    return shutil.which("npm.cmd") or shutil.which("npm") or "npm"


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build standalone Windows .exe/.msi installer for AIDAR Desktop."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate paths and Rust/MinGW toolchain detection and print commands without building.",
    )
    parser.add_argument(
        "--skip-tauri",
        action="store_true",
        help="Run OpenAPI codegen + PyInstaller sidecar packaging only (skip npm run tauri build).",
    )
    args = parser.parse_args(argv)

    if not (_DESKTOP_DIR / "package.json").is_file():
        print(f"ERROR: Desktop package.json missing under {_DESKTOP_DIR}", file=sys.stderr)
        return 1
    if not (_TAURI_DIR / "tauri.conf.json").is_file():
        print(f"ERROR: Tauri config missing under {_TAURI_DIR}", file=sys.stderr)
        return 1

    mingw_bin = detect_llvm_mingw_bin()
    npm = _npm_exe()
    gen_api_cmd = [npm, "run", "gen:api"]
    sidecar_cmd = [sys.executable, str(_REPO_ROOT / "scripts" / "build_sidecar.py")]
    tauri_build_cmd = [npm, "run", "tauri", "build"]

    if args.dry_run:
        print("AIDAR Standalone Windows Installer Builder (--dry-run)")
        print(f"  Desktop dir     : {_DESKTOP_DIR}")
        print(f"  Rust toolchain  : {_TARGET_RUST_TOOLCHAIN}")
        print(f"  llvm-mingw bin  : {mingw_bin or 'NOT FOUND ON HOST (will rely on system PATH)'}")
        print(f"  Step 1 OpenAPI  : (cd {_DESKTOP_DIR} && {' '.join(gen_api_cmd)})")
        print(f"  Step 2 Sidecar  : {subprocess.list2cmdline(sidecar_cmd)}")
        if not args.skip_tauri:
            print(f"  Step 3 Tauri    : (cd {_DESKTOP_DIR} && {' '.join(tauri_build_cmd)})")
        return 0

    print("[1/3] Regenerating OpenAPI schema & TypeScript types...")
    p1 = subprocess.run(gen_api_cmd, cwd=str(_DESKTOP_DIR), check=False)
    if p1.returncode != 0:
        return p1.returncode

    print("[2/3] Building PyInstaller sidecar bundle...")
    p2 = subprocess.run(sidecar_cmd, cwd=str(_REPO_ROOT), check=False)
    if p2.returncode != 0:
        return p2.returncode

    if args.skip_tauri:
        print("[3/3] Skipped Tauri build (--skip-tauri requested).")
        return 0

    if mingw_bin is None and sys.platform == "win32":
        print("WARNING: llvm-mingw not auto-detected under %LOCALAPPDATA%\\llvm-mingw.", file=sys.stderr)

    print(f"[3/3] Building standalone Windows installer ({_TARGET_RUST_TOOLCHAIN})...")
    tauri_env = build_tauri_env(mingw_bin)
    p3 = subprocess.run(tauri_build_cmd, cwd=str(_DESKTOP_DIR), env=tauri_env, check=False)
    if p3.returncode != 0:
        return p3.returncode

    artifacts = collect_installer_artifacts(_BUNDLE_DIR)
    if not artifacts:
        print(f"WARNING: Build succeeded, but no .exe/.msi artifacts found under {_BUNDLE_DIR}")
        return 0

    print("Generated AIDAR Desktop Installer(s):")
    for art in artifacts:
        size_mb = art.stat().st_size / (1024 * 1024)
        print(f"  - {art} ({size_mb:.2f} MiB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
