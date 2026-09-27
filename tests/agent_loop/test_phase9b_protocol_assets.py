"""Task 17 governance contracts; committed plan P is the independent oracle."""

from __future__ import annotations

import ast
import hashlib
import importlib
import json
import re
import stat
import subprocess
from functools import lru_cache
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError

from tradebot.automation.artifacts import ArtifactConflictError, _write_once
from tradebot.automation.models import (
    ModelBudget,
    ModelRouting,
    SliceManifest,
    canonical_json_bytes,
)

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = "d8de0f4d5701b891cc504fbfd81a70b5cdd978ec"
SPECIFICATION = "e5dfa8142e3bf2c5d4dec89bdd7002da910b186a"
PLAN = "docs/superpowers/plans/2026-09-26-phase-9b-spy-redesign-validation-plan.md"
APPROVAL = "reports/phase9b/phase9b_plan_approval.json"
MANIFEST = "automation/manifests/phase-9b-implementation.json"
MODULE = "src/tradebot/automation/phase9b_governance.py"


@lru_cache
def committed(path: str) -> bytes:
    return subprocess.run(
        ["git", "show", f"{PACKAGE}:{path}"], cwd=ROOT, check=True, capture_output=True
    ).stdout


@pytest.fixture
def governance() -> Any:
    class GovernanceModule:
        def __getattr__(self, name: str) -> Any:
            assert (ROOT / MODULE).is_file(), "Task 17 production governance module is absent"
            return getattr(importlib.import_module("tradebot.automation.phase9b_governance"), name)

    return GovernanceModule()


def expected_contract() -> dict[str, Any]:
    text = committed(PLAN).decode("utf-8").split("### Task 17:", 1)[1]
    block = next(
        block
        for block in re.findall(r"```python\n(.*?)```", text, re.S)
        if "implementation_allowed_paths =" in block
    )
    assignments = {
        node.targets[0].id: node.value
        for node in ast.parse(block).body
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
    }
    allowed = list(ast.literal_eval(assignments["implementation_allowed_paths"]))
    allowed.insert(allowed.index("src/tradebot/backtest/phase9b_authority.py"), MODULE)
    manifest = assignments["manifest"]
    assert isinstance(manifest, ast.Dict)
    fields = {ast.literal_eval(key): value for key, value in zip(manifest.keys, manifest.values)}
    return {
        "allowed_paths": allowed,
        "artifact_paths": list(ast.literal_eval(assignments["gate_and_review_paths"])),
        "forbidden_paths": sorted(
            (
                ".env",
                "data/",
                "src/tradebot/brokers/",
                "config/strategies/",
                "reports/phase9/",
                "reports/phase9b/phase9b_cowork_audit.json",
            )
        ),
        **{
            name: ast.literal_eval(fields[name])
            for name in (
                "schema_version",
                "slice_id",
                "gates",
                "invariants",
                "cowork_required",
                "human_only_actions",
            )
        },
    }


def test_manifest_exact_committed_contract_and_one_authorized_path() -> None:
    assert (ROOT / MANIFEST).is_file(), "Task 17 implementation manifest is absent"
    manifest = json.loads((ROOT / MANIFEST).read_bytes())
    for key, expected in expected_contract().items():
        assert json.dumps(manifest[key], separators=(",", ":")) == json.dumps(
            expected, separators=(",", ":")
        ), key
    assert manifest["baseline_commit"] == PACKAGE
    assert manifest["reviewer_criteria"]
    routing = ModelRouting.model_validate(manifest["model_routing"])
    assert routing.claude_implementer == "sonnet"
    assert routing.claude_effort == "high"
    assert routing.codex_effort == "high"
    assert routing.cowork_effort == "max"
    for field in ("implementation_budget", "remediation_budget"):
        budget = ModelBudget.model_validate(manifest[field])
        assert budget.max_turns is None
        assert budget.max_budget_usd is None
    allowed = manifest["allowed_paths"]
    assert len(allowed) == len(set(allowed))
    assert all(not path.endswith("/") and not re.search(r"[?*\[\\]", path) for path in allowed)
    for forbidden in manifest["forbidden_paths"]:
        assert not any(
            path.startswith(forbidden) if forbidden.endswith("/") else path == forbidden
            for path in allowed
        )
    assert "src/tradebot/automation/models.py" not in allowed
    assert "reports/unrelated.json" not in allowed


def test_plan_approval_binds_prior_committed_package_and_exact_yes(governance: Any) -> None:
    approval = governance.load_verified_plan_approval(ROOT / APPROVAL, PACKAGE)
    assert approval.user_reply_verbatim == "yes"
    assert approval.specification_commit == SPECIFICATION
    assert approval.plan_sha256 == hashlib.sha256(committed(PLAN)).hexdigest()
    assert approval.plan_bytes == len(committed(PLAN))
    assert (ROOT / APPROVAL).read_bytes() == canonical_json_bytes(approval)
    assert (
        subprocess.run(
            ["git", "ls-tree", "--name-only", PACKAGE, "--", APPROVAL],
            cwd=ROOT,
            check=True,
            capture_output=True,
        ).stdout
        == b""
    )


def test_literal_manifest_does_not_grant_generic_supervisor_dispatch_authority() -> None:
    manifest = json.loads((ROOT / MANIFEST).read_bytes())
    with pytest.raises(ValidationError):
        SliceManifest.model_validate(manifest)


@pytest.mark.parametrize("response", (None, "", "no", "Yes", " yes", "yes ", "yes\n", 1, True))
def test_reject_non_exact_response_before_any_read_or_write(governance: Any, response: Any) -> None:
    reads: list[Any] = []
    writes: list[Any] = []
    with pytest.raises(
        governance.Phase9BGovernanceError, match="exact human plan approval response"
    ):
        governance.record_phase9b_plan_approval(
            plan_package_commit=PACKAGE,
            human_response=response,
            git_show=lambda *args: reads.append(args),
            write_once=lambda *args: writes.append(args),
        )
    assert reads == writes == []


@pytest.mark.parametrize("commit", ("", "d8de0f4", "A" * 40, "a" * 40 + "\n", "-HEAD", None))
def test_reject_invalid_commit_before_io(governance: Any, commit: Any) -> None:
    calls: list[Any] = []
    with pytest.raises(governance.Phase9BGovernanceError, match="40-character"):
        governance.record_phase9b_plan_approval(
            plan_package_commit=commit,
            human_response="yes",
            git_show=lambda *args: calls.append(args),
            write_once=lambda *args: calls.append(args),
        )
    assert calls == []


def record_fixture(governance: Any) -> Any:
    return governance.record_phase9b_plan_approval(
        plan_package_commit=PACKAGE,
        human_response="yes",
        git_show=lambda commit, path: committed(path),
        write_once=lambda path, content: None,
    )


def test_records_received_response_and_exact_callback_bytes(governance: Any) -> None:
    received = json.loads('{"external_human_response":"yes"}')["external_human_response"]
    reads: list[Any] = []
    writes: list[Any] = []

    def git_show(commit: str, path: str) -> bytes:
        reads.append((commit, path))
        return committed(path)

    approval = governance.record_phase9b_plan_approval(
        plan_package_commit=PACKAGE,
        human_response=received,
        git_show=git_show,
        write_once=lambda *args: writes.append(args),
    )
    assert approval.user_reply_verbatim == received
    assert reads == [(PACKAGE, PLAN)]
    assert writes == [(Path(APPROVAL), canonical_json_bytes(approval))]


@pytest.mark.parametrize("blob", (b"", "not bytes", None))
def test_invalid_plan_blob_produces_zero_writes(governance: Any, blob: Any) -> None:
    writes: list[Any] = []
    with pytest.raises(governance.Phase9BGovernanceError):
        governance.record_phase9b_plan_approval(
            plan_package_commit=PACKAGE,
            human_response="yes",
            git_show=lambda *args: blob,
            write_once=lambda *args: writes.append(args),
        )
    assert writes == []


def test_real_write_once_replay_conflict_and_verified_load(governance: Any, tmp_path: Path) -> None:
    approval = record_fixture(governance)
    path = tmp_path / "approval.json"
    _write_once(path, approval)
    before = path.read_bytes()
    _write_once(path, approval)
    assert governance.load_verified_plan_approval(path, PACKAGE) == approval
    with pytest.raises(ArtifactConflictError):
        _write_once(path, approval.model_copy(update={"plan_sha256": "0" * 64}))
    assert path.read_bytes() == before


@pytest.mark.parametrize(
    "field,value",
    (
        ("schema_version", 2),
        ("schema_version", True),
        ("plan_package_commit", "0" * 40),
        ("plan_path", "README.md"),
        ("plan_sha256", "0" * 64),
        ("plan_bytes", 1),
        ("plan_bytes", True),
        ("specification_commit", "0" * 40),
        ("user_reply_verbatim", "Yes"),
        ("implementation_authorized", False),
        ("implementation_authorized", 1),
        ("data_access_authorized", True),
        ("gate_a_authorized", True),
        ("paper_authorized", True),
        ("live_authorized", True),
        ("containing_commit", PACKAGE),
    ),
)
def test_loader_rejects_changed_bindings(
    governance: Any, tmp_path: Path, field: str, value: Any
) -> None:
    payload = record_fixture(governance).model_dump(mode="json")
    payload[field] = value
    path = tmp_path / "approval.json"
    path.write_text(json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n", "utf-8")
    with pytest.raises(governance.Phase9BGovernanceError):
        governance.load_verified_plan_approval(path, PACKAGE)


@pytest.mark.parametrize(
    "content,message",
    (
        (b'{"duplicate":1,"duplicate":2}', "duplicate"),
        (b'{"nested":[{"duplicate":1,"duplicate":2}]}', "duplicate"),
        (b'{"nested":[NaN]}', "nonfinite"),
        (b'{"nested":{"value":Infinity}}', "nonfinite"),
        (b'{"nested":[-Infinity]}', "nonfinite"),
        (b'{"nested":[1e999]}', "nonfinite"),
        (b"\xef\xbb\xbf{}", "invalid"),
        (b"\xff", "invalid"),
        (b"[]", "invalid"),
        (b"{", "invalid"),
    ),
)
def test_strict_loader_fails_before_git(
    governance: Any,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    content: bytes,
    message: str,
) -> None:
    path = tmp_path / "approval.json"
    path.write_bytes(content)
    calls: list[Any] = []
    monkeypatch.setattr(governance.subprocess, "run", lambda *args, **kwargs: calls.append(args))
    with pytest.raises(governance.Phase9BGovernanceError, match=message):
        governance.load_verified_plan_approval(path, PACKAGE)
    assert calls == []


def test_expected_commit_validated_before_file_read(governance: Any, tmp_path: Path) -> None:
    with pytest.raises(governance.Phase9BGovernanceError, match="40-character"):
        governance.load_verified_plan_approval(tmp_path / "missing.json", "HEAD")


def test_model_is_frozen_and_extra_forbidding(governance: Any) -> None:
    approval = record_fixture(governance)
    with pytest.raises(ValidationError):
        approval.data_access_authorized = True
    with pytest.raises(ValidationError):
        governance.Phase9BPlanApproval.model_validate(
            {**approval.model_dump(), "future_containing_commit": PACKAGE}
        )


def test_noncanonical_approval_bytes_rejected(governance: Any, tmp_path: Path) -> None:
    path = tmp_path / "approval.json"
    path.write_text(json.dumps(record_fixture(governance).model_dump(), indent=2), "utf-8")
    with pytest.raises(governance.Phase9BGovernanceError, match="canonical"):
        governance.load_verified_plan_approval(path, PACKAGE)


def test_duplicate_valid_field_cannot_be_silently_discarded(
    governance: Any, tmp_path: Path
) -> None:
    content = canonical_json_bytes(record_fixture(governance))
    content = content.replace(b'"schema_version":1', b'"schema_version":1,"schema_version":1')
    path = tmp_path / "approval.json"
    path.write_bytes(content)
    with pytest.raises(governance.Phase9BGovernanceError, match="duplicate"):
        governance.load_verified_plan_approval(path, PACKAGE)


@pytest.mark.parametrize("name", ("../approval.json", "//server/share/approval.json", ".env"))
def test_unsafe_path_fails_before_read(
    governance: Any, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    calls: list[Any] = []
    monkeypatch.setattr(Path, "read_bytes", lambda path: calls.append(path))
    with pytest.raises(governance.Phase9BGovernanceError, match="local|path"):
        governance.load_verified_plan_approval(Path(name), PACKAGE)
    assert calls == []


def test_reparse_parent_fails_before_read(
    governance: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[Any] = []
    monkeypatch.setattr(Path, "read_bytes", lambda path: calls.append(path))
    monkeypatch.setattr(
        Path,
        "lstat",
        lambda path: SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x400),
    )
    with pytest.raises(governance.Phase9BGovernanceError, match="reparse|symlink"):
        governance.load_verified_plan_approval(tmp_path / "approval.json", PACKAGE)
    assert calls == []


def test_containing_package_is_rejected_before_plan_blob_read(
    governance: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = importlib.import_module("tradebot.automation.phase9b_governance")
    calls: list[Any] = []

    def git(*args: str) -> bytes:
        calls.append(args)
        return b"commit\n" if args[0] == "cat-file" else APPROVAL.encode() + b"\n"

    monkeypatch.setattr(module, "_git", git)
    with pytest.raises(governance.Phase9BGovernanceError, match="predecessor"):
        module._git_show_committed_blob(PACKAGE, PLAN)
    assert [args[0] for args in calls] == ["cat-file", "ls-tree"]


def test_real_publisher_rejects_reparse_parent_before_write(
    governance: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = importlib.import_module("tradebot.automation.phase9b_governance")
    content = canonical_json_bytes(record_fixture(governance))
    calls: list[Any] = []
    monkeypatch.setattr(module, "_REPOSITORY", tmp_path)
    monkeypatch.setattr(module, "_write_once", lambda *args: calls.append(args))
    monkeypatch.setattr(
        Path,
        "lstat",
        lambda path: SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x400),
    )
    with pytest.raises(governance.Phase9BGovernanceError, match="reparse|symlink"):
        module._persist_approval(Path(APPROVAL), content)
    assert calls == []


def test_real_publisher_creates_missing_local_path_and_replays_identically(
    governance: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = importlib.import_module("tradebot.automation.phase9b_governance")
    content = canonical_json_bytes(record_fixture(governance))
    monkeypatch.setattr(module, "_REPOSITORY", tmp_path)
    module._persist_approval(Path(APPROVAL), content)
    module._persist_approval(Path(APPROVAL), content)
    assert (tmp_path / APPROVAL).read_bytes() == content


def test_state_updates_only_current_governance_and_preserves_history() -> None:
    prior = json.loads(committed("automation/claude/phase9-state.json"))
    state = json.loads((ROOT / "automation/claude/phase9-state.json").read_bytes())
    assert state["status"] == "in_progress"
    assert state["next_task"] == "phase9b_synthetic_candidate_review"
    assert state["phase9b"]["implementation_started"] is True
    assert state["phase9b"]["implementation_authorized"] is True
    assert state["phase9b"]["plan_human_approved"] is True
    assert state["phase9b"]["plan_package_commit"] == PACKAGE
    assert state["phase9b"]["plan_approval_path"] == APPROVAL
    assert state["phase9b"]["development_data_authorized"] is False
    assert state["phase9b"]["future_holdout_authorized"] is False
    assert state["authorizations"] == prior["authorizations"]
    assert not any(state["authorizations"].values())
    for key in prior.keys() - {"status", "next_task", "phase9b"}:
        assert state[key] == prior[key], key
    for key, value in prior["phase9b"].items():
        if key not in {
            "status",
            "authorized_action",
            "plan_human_approved",
            "implementation_started",
            "implementation_authorized",
            "project_milestone",
        }:
            assert state["phase9b"][key] == value, key


def test_docs_synchronize_bootstrap_and_preserve_project_history() -> None:
    project = (ROOT / "PROJECT.md").read_text("utf-8")
    readme = (ROOT / "README.md").read_text("utf-8")
    history = committed("PROJECT.md").decode("utf-8").split("### \u00a798", 1)[1]
    assert project.split("### \u00a798", 1)[1].startswith(history)
    for text in (project, readme):
        assert "phase9b_synthetic_candidate_review" in text
        assert APPROVAL in text
        assert "Task 17" in text
        assert "Tasks 1-16" in text
        assert "Gate A" in text and "Gate B" in text
        assert "30 scored round trips vs 100 minimum" in text
