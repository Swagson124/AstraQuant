import importlib.util
import sys
from datetime import datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

import tradebot.automation as automation_pkg
from tradebot.automation.models import RunPhase, SliceManifest, TransitionEvent

from .factories import valid_manifest_dict

_REPO_ROOT = Path(__file__).resolve().parents[2]
_EXPORTER_PATH = _REPO_ROOT / "tools" / "export_agent_loop_schemas.py"
_SCHEMAS_DIR = _REPO_ROOT / "automation" / "schemas"


def _load_exporter():
    spec = importlib.util.spec_from_file_location("export_agent_loop_schemas", _EXPORTER_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_manifest_rejects_unknown_fields() -> None:
    raw = valid_manifest_dict()
    raw["unreviewed_scope"] = True
    with pytest.raises(ValidationError):
        SliceManifest.model_validate(raw)


def test_manifest_rejects_phase_advance_in_slice_id() -> None:
    raw = valid_manifest_dict()
    raw["slice_id"] = "../phase-8"
    with pytest.raises(ValidationError):
        SliceManifest.model_validate(raw)


def test_manifest_rejects_extra_artifact_path() -> None:
    raw = valid_manifest_dict()
    raw["artifact_paths"] = [
        *raw["artifact_paths"],
        "reports/agent-loop/phase-7b-slice-4/extra.json",
    ]
    with pytest.raises(ValidationError):
        SliceManifest.model_validate(raw)


def test_public_exports_have_own_docstrings() -> None:
    for name in automation_pkg.__all__:
        obj = getattr(automation_pkg, name)
        assert obj.__doc__, f"{name} is missing a docstring"


def test_transition_event_requires_utc() -> None:
    with pytest.raises(ValidationError):
        TransitionEvent(
            sequence=1,
            event_id="11111111-1111-4111-8111-111111111111",
            from_state=RunPhase.PREFLIGHT,
            to_state=RunPhase.IMPLEMENTING,
            occurred_at=datetime(2026, 7, 26),
            reason="manifest verified",
            request_sha256="a" * 64,
        )


def test_exported_schemas_match_committed_schemas(tmp_path: Path) -> None:
    exporter = _load_exporter()
    regenerated_paths = exporter.export_schemas(tmp_path)
    assert len(regenerated_paths) == 5
    for regenerated_path in regenerated_paths:
        committed_path = _SCHEMAS_DIR / regenerated_path.name
        assert committed_path.read_bytes() == regenerated_path.read_bytes()
