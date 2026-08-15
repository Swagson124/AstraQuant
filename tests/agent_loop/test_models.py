import importlib.util
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

import tradebot.automation as automation_pkg
from tradebot.automation.models import (
    ContextSource,
    HumanRequest,
    ModelBudget,
    ModelRouting,
    ProjectObjective,
    ProjectRecord,
    RunPhase,
    SliceManifest,
    TransitionEvent,
    UsageRecord,
    canonical_json_bytes,
)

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


def test_model_budget_rejects_zero_max_turns() -> None:
    with pytest.raises(ValidationError):
        ModelBudget(max_turns=0, max_budget_usd="2.00", max_context_bytes=65536)


def test_model_budget_rejects_zero_budget() -> None:
    with pytest.raises(ValidationError):
        ModelBudget(max_turns=20, max_budget_usd="0", max_context_bytes=65536)


def test_model_budget_accepts_valid_values() -> None:
    budget = ModelBudget(max_turns=20, max_budget_usd="2.00", max_context_bytes=65536)
    assert budget.max_turns == 20


def test_model_budget_accepts_explicit_null_max_turns_as_uncapped() -> None:
    budget = ModelBudget(max_turns=None, max_budget_usd="2.00", max_context_bytes=65536)
    assert budget.max_turns is None


def test_model_budget_accepts_explicit_null_usage_limits_as_provider_quota_only() -> None:
    budget = ModelBudget(max_turns=None, max_budget_usd=None, max_context_bytes=65536)
    assert budget.max_turns is None
    assert budget.max_budget_usd is None


def test_model_budget_rejects_negative_max_turns() -> None:
    with pytest.raises(ValidationError):
        ModelBudget(max_turns=-1, max_budget_usd="2.00", max_context_bytes=65536)


def test_model_budget_still_requires_max_turns_field() -> None:
    with pytest.raises(ValidationError):
        ModelBudget(max_budget_usd="2.00", max_context_bytes=65536)


def test_model_budget_still_requires_max_budget_field() -> None:
    with pytest.raises(ValidationError):
        ModelBudget(max_turns=None, max_context_bytes=65536)


def test_model_budget_null_usage_limits_round_trip_through_canonical_json() -> None:
    budget = ModelBudget(max_turns=None, max_budget_usd=None, max_context_bytes=65536)
    payload = canonical_json_bytes(budget)
    assert b'"max_turns":null' in payload
    assert b'"max_budget_usd":null' in payload
    restored = ModelBudget.model_validate_json(payload)
    assert restored.max_turns is None
    assert restored.max_budget_usd is None


def test_manifest_accepts_explicit_null_remediation_pass_limit() -> None:
    raw = valid_manifest_dict()
    raw["max_remediation_passes"] = None
    manifest = SliceManifest.model_validate(raw)
    assert manifest.max_remediation_passes is None


def test_manifest_defaults_to_provider_quota_only_remediation_calls() -> None:
    raw = valid_manifest_dict()
    raw.pop("max_remediation_passes")
    manifest = SliceManifest.model_validate(raw)
    assert manifest.max_remediation_passes is None


def test_model_budget_null_max_turns_round_trips_through_canonical_json() -> None:
    budget = ModelBudget(max_turns=None, max_budget_usd="2.00", max_context_bytes=65536)
    payload = canonical_json_bytes(budget)
    assert b'"max_turns":null' in payload
    restored = ModelBudget.model_validate_json(payload)
    assert restored.max_turns is None


def test_model_budget_positive_max_turns_round_trips_through_canonical_json() -> None:
    budget = ModelBudget(max_turns=20, max_budget_usd="2.00", max_context_bytes=65536)
    restored = ModelBudget.model_validate_json(canonical_json_bytes(budget))
    assert restored.max_turns == 20


def test_context_source_rejects_path_traversal() -> None:
    with pytest.raises(ValidationError):
        ContextSource(path="../PROJECT.md", headings=("## 8. Roadmap",), max_bytes=4096)


def test_context_source_accepts_valid_path() -> None:
    source = ContextSource(path="PROJECT.md", headings=("## 8. Roadmap",), max_bytes=4096)
    assert source.path == "PROJECT.md"


def test_model_routing_rejects_generic_codex_effort() -> None:
    raw = valid_manifest_dict()["model_routing"]
    raw["codex_effort"] = "max"
    with pytest.raises(ValidationError):
        ModelRouting.model_validate(raw)


@pytest.mark.parametrize("effort", ["medium", "high", "xhigh", "ultra"])
def test_model_routing_accepts_full_current_codex_effort_range(effort: str) -> None:
    raw = valid_manifest_dict()["model_routing"]
    raw["codex_effort"] = effort
    routing = ModelRouting.model_validate(raw)
    assert routing.codex_effort == effort


def test_model_routing_rejects_claude_effort_above_high() -> None:
    raw = valid_manifest_dict()["model_routing"]
    raw["claude_effort"] = "xhigh"
    with pytest.raises(ValidationError):
        ModelRouting.model_validate(raw)


def test_model_routing_rejects_cowork_effort_below_max() -> None:
    raw = valid_manifest_dict()["model_routing"]
    raw["cowork_effort"] = "high"
    with pytest.raises(ValidationError):
        ModelRouting.model_validate(raw)


def test_project_record_accepts_valid_values() -> None:
    record = ProjectRecord(
        schema_version=1,
        current_phase=7,
        current_slice_id="phase-7b-slice-4",
        latest_audited_commit="9b628d5",
        required_gate="NONE",
    )
    assert record.required_gate == "NONE"


@pytest.mark.parametrize(
    "roadmap",
    [
        (
            ProjectObjective(phase=8, slice_id="phase-8", manifest_path="eight.json"),
            ProjectObjective(phase=10, slice_id="phase-10", manifest_path="ten.json"),
        ),
        (
            ProjectObjective(phase=9, slice_id="phase-9", manifest_path="nine.json"),
            ProjectObjective(phase=10, slice_id="phase-10", manifest_path="ten.json"),
        ),
        (
            ProjectObjective(phase=12, slice_id="phase-12", manifest_path="twelve.json"),
            ProjectObjective(
                phase=13,
                slice_id="phase-13",
                manifest_path="thirteen.json",
                required_gate="GATE_A",
            ),
        ),
    ],
)
def test_project_roadmap_rejects_phase_skips_and_gate_bypasses(roadmap) -> None:
    with pytest.raises(ValidationError):
        ProjectRecord(
            schema_version=1,
            current_phase=roadmap[0].phase,
            current_slice_id=roadmap[0].slice_id,
            latest_audited_commit="9b628d5",
            required_gate="NONE",
            approved_roadmap=roadmap,
        )


def test_manifest_rejects_stale_six_pass_fields() -> None:
    raw = valid_manifest_dict()
    raw["max_claude_passes"] = 6
    with pytest.raises(ValidationError):
        SliceManifest.model_validate(raw)


def test_usage_record_rejects_non_utc_and_reversed_interval() -> None:
    valid = {
        "participant": "claude",
        "model": "sonnet",
        "effort": "medium",
        "turns": 2,
        "started_at": datetime(2026, 7, 26, 12, tzinfo=UTC),
        "completed_at": datetime(2026, 7, 26, 12, 1, tzinfo=UTC),
        "packet_sha256": "a" * 64,
        "result_sha256": "b" * 64,
    }
    UsageRecord.model_validate(valid)

    non_utc = dict(valid, started_at=datetime(2026, 7, 26, 12))
    with pytest.raises(ValidationError):
        UsageRecord.model_validate(non_utc)

    reversed_interval = dict(
        valid,
        completed_at=valid["started_at"] - timedelta(seconds=1),
    )
    with pytest.raises(ValidationError):
        UsageRecord.model_validate(reversed_interval)


def test_human_request_requires_distinct_accepted_responses() -> None:
    raw = {
        "blocker": "VPS credentials are required.",
        "recommendation": "Create a restricted deployment account.",
        "alternative": "Deploy with the root account.",
        "recommendation_risk": "Requires one-time setup.",
        "alternative_risk": "Grants excessive privileges.",
        "target": "VPS deployment account",
        "accepted_responses": ("APPROVE", "APPROVE"),
    }
    with pytest.raises(ValidationError):
        HumanRequest.model_validate(raw)


def test_exported_schemas_match_committed_schemas(tmp_path: Path) -> None:
    exporter = _load_exporter()
    regenerated_paths = exporter.export_schemas(tmp_path)
    assert len(regenerated_paths) == 5
    for regenerated_path in regenerated_paths:
        committed_path = _SCHEMAS_DIR / regenerated_path.name
        assert committed_path.read_bytes() == regenerated_path.read_bytes()


def test_schema_exporter_rewrites_existing_crlf_bytes_to_canonical_lf(tmp_path: Path) -> None:
    exporter = _load_exporter()
    target = exporter.export_schemas(tmp_path)[0]
    target.write_bytes(target.read_bytes().replace(b"\n", b"\r\n"))

    exporter.export_schemas(tmp_path)

    assert b"\r\n" not in target.read_bytes()
