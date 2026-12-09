"""Export deterministic OpenAPI 3.x JSON schema for AIDAR Local UI API without starting a server."""
from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Optional, Sequence

# Ensure src/ is importable when run directly as `python scripts/export_ui_openapi.py`
_REPO_ROOT = Path(__file__).resolve().parents[1]
_SRC_DIR = _REPO_ROOT / "src"
if str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

from aidars.distributed.cas_adapter import LocalCASAdapter  # noqa: E402
from aidars.ui_api.router import UIServiceState, create_ui_api_app  # noqa: E402


def export_ui_openapi(output_path: Path) -> dict:
    """Instantiate UI API app in-memory and write formatted OpenAPI JSON to `output_path`."""
    with tempfile.TemporaryDirectory(prefix="aidar_openapi_") as tmp_cas:
        state = UIServiceState(
            cas_adapter=LocalCASAdapter(cas_dir=tmp_cas),
            ui_mode="dev",
        )
        app = create_ui_api_app(state=state, ui_mode="dev", start_background_tasks=False)
        schema = app.openapi()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(schema, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return schema


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Export OpenAPI schema JSON for AIDAR Local UI API.",
    )
    parser.add_argument(
        "--output",
        default=str(_REPO_ROOT / "desktop" / "openapi.json"),
        help="Destination path for OpenAPI JSON (default: desktop/openapi.json).",
    )
    args = parser.parse_args(argv)
    out_path = Path(args.output)
    schema = export_ui_openapi(out_path)
    ui_paths = [p for p in schema.get("paths", {}) if p.startswith("/api/v1/ui")]
    print(f"Exported {len(ui_paths)} UI HTTP routes ({len(schema.get('paths', {}))} total routes) to {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
