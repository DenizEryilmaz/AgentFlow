"""Export OpenAPI 3.1 contract for AgentFlow REST v1."""

from __future__ import annotations

import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT.parent / "gpuflow" / "src"))

from agentflow.api.app import create_app  # noqa: E402


def main() -> None:
    app = create_app()
    schema = app.openapi()
    out_path = ROOT / "docs" / "openapi.v1.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(schema, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Exported OpenAPI {schema.get('openapi')} with {len(schema.get('paths', {}))} paths -> {out_path}")


if __name__ == "__main__":
    main()
