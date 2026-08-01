"""Deterministic exporter for the five autonomous slice loop JSON Schemas.

Regenerates `automation/schemas/*.schema.json` from the Pydantic contracts in
`tradebot.automation.models`. Writes are byte-comparing: a file is rewritten
only when its content actually changed, so re-running this script on an
unchanged schema produces no worktree diff.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pydantic import BaseModel

from tradebot.automation.models import (
    ClaudeResult,
    CoworkAuditBundle,
    ReviewVerdict,
    RunRecord,
    SliceManifest,
)

_SCHEMAS: tuple[tuple[str, type[BaseModel]], ...] = (
    ("slice-manifest.schema.json", SliceManifest),
    ("run-state.schema.json", RunRecord),
    ("claude-result.schema.json", ClaudeResult),
    ("review-verdict.schema.json", ReviewVerdict),
    ("cowork-audit.schema.json", CoworkAuditBundle),
)


def export_schemas(output_dir: Path) -> list[Path]:
    """Write the five pinned schemas into ``output_dir``, returning their paths."""
    output_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for filename, model in _SCHEMAS:
        schema = model.model_json_schema(mode="validation")
        payload = json.dumps(schema, sort_keys=True, indent=2) + "\n"
        payload_bytes = payload.encode("utf-8")
        path = output_dir / filename
        existing = path.read_bytes() if path.exists() else None
        if existing != payload_bytes:
            path.write_bytes(payload_bytes)
        written.append(path)
    return written


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Export the autonomous slice loop's pinned JSON Schemas."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("automation/schemas"),
        help="Directory to write the five schema files into.",
    )
    args = parser.parse_args()
    export_schemas(args.output_dir)


if __name__ == "__main__":
    main()
