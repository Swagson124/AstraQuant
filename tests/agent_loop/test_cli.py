from __future__ import annotations

import json
import os
import re
import stat
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.agent_loop.factories import valid_manifest_dict
from tradebot.automation.cli import _supervisor, main
from tradebot.automation.git_guard import GitGuard
from tradebot.automation.model_runner import ClaudeRunner
from tradebot.automation.models import SliceManifest
from tradebot.automation.supervisor import ProjectSupervisor


def _manifest_file(tmp_path: Path) -> Path:
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(valid_manifest_dict()), encoding="utf-8")
    return path


def _require(condition: bool, message: str) -> None:
    if not condition:
        pytest.fail(message)


def test_init_and_status_print_one_compact_json_object(
    tmp_path: Path,
    capsys,
) -> None:
    manifest = _manifest_file(tmp_path)

    assert main(["--repo", str(tmp_path), "init", "--manifest", str(manifest)]) == 0
    initialized = json.loads(capsys.readouterr().out)
    assert initialized["current_state"] == "PREFLIGHT"

    assert main(["--repo", str(tmp_path), "status", "--manifest", str(manifest)]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status["current_state"] == "PREFLIGHT"


def test_prepare_context_writes_hash_bound_packet(tmp_path: Path, capsys) -> None:
    project = tmp_path / "PROJECT.md"
    project.write_text(
        "# Project\n\n## 8. Roadmap (13 phases)\n\nAuthorized context.\n",
        encoding="utf-8",
    )
    manifest = _manifest_file(tmp_path)

    exit_code = main(
        [
            "--repo",
            str(tmp_path),
            "prepare-context",
            "--manifest",
            str(manifest),
        ]
    )
    _require(exit_code == 0, f"prepare-context returned {exit_code}")

    payload = json.loads(capsys.readouterr().out)
    context_dir = (
        tmp_path / ".agent-loop" / payload["slice_id"] / "context" / payload["manifest_sha256"]
    )
    packet = json.loads((context_dir / "context.json").read_text(encoding="utf-8"))
    _require((context_dir / "context.md").is_file(), "context Markdown was not created")
    _require(
        packet["packet_sha256"] == payload["packet_sha256"],
        "CLI packet digest differs from sealed packet",
    )
    _require(
        packet["worker_contract"]["objective"] == valid_manifest_dict()["objective"],
        "CLI packet omitted the worker objective",
    )


def test_prepare_context_failure_is_one_compact_error(tmp_path: Path, capsys) -> None:
    manifest = _manifest_file(tmp_path)

    exit_code = main(
        [
            "--repo",
            str(tmp_path),
            "prepare-context",
            "--manifest",
            str(manifest),
        ]
    )
    _require(exit_code == 14, f"invalid context returned {exit_code}")

    payload = json.loads(capsys.readouterr().out)
    _require(payload["error"] == "automation_failure", "wrong compact error category")


_PACKET_A_SLICE_ID_PATTERN = re.compile(r"phase-9-packet-a-unbounded(?:-v\d+)?")


@pytest.mark.parametrize("packet", ["a", "b"])
def test_phase9_packet_manifests_are_provider_quota_only_and_bootstrappable(
    packet: str,
) -> None:
    path = Path(f"automation/manifests/phase-9-packet-{packet}.json")
    manifest = SliceManifest.model_validate_json(path.read_text(encoding="utf-8"))

    checks = {
        "full baseline binding": len(manifest.baseline_commit) == 40,
        "uncommitted candidate": manifest.candidate_commit is None,
        "implementation turns": manifest.implementation_budget.max_turns is None,
        "implementation cost": manifest.implementation_budget.max_budget_usd is None,
        "remediation turns": manifest.remediation_budget.max_turns is None,
        "remediation cost": manifest.remediation_budget.max_budget_usd is None,
        "remediation calls": manifest.max_remediation_passes is None,
        "finding recurrence safety": manifest.same_finding_limit == 2,
        "own manifest allowed": path.as_posix() in manifest.allowed_paths,
        "phase state allowed": "automation/claude/phase9-state.json" in manifest.allowed_paths,
        "strategy config closed": not any(
            item.startswith("config/strategies/") for item in manifest.allowed_paths
        ),
        "tracked reports closed": not any(
            item.startswith("reports/") for item in manifest.allowed_paths
        ),
        "environment forbidden": ".env" in manifest.forbidden_paths,
        "paper forbidden": "scripts/run_paper.py" in manifest.forbidden_paths,
        "live forbidden": "scripts/run_live.py" in manifest.forbidden_paths,
    }
    failures = [name for name, passed in checks.items() if not passed]
    _require(not failures, f"manifest constraints failed: {failures}")
    if packet == "a":
        # Packet A's slice_id carries a "-vN" run-generation suffix that
        # advances each time the coordinator rebinds the packet, so pinning
        # one exact historical value here is guaranteed to go stale on the
        # next regeneration -- exactly what broke this test previously. The
        # identity invariant that actually matters is the fixed
        # "phase-9-packet-a-unbounded" base name (never a different packet,
        # never silently renamed to something unrelated) plus every
        # artifact path staying in lockstep with whichever exact slice_id is
        # active right now.
        _require(
            _PACKET_A_SLICE_ID_PATTERN.fullmatch(manifest.slice_id) is not None,
            f"packet a slice_id {manifest.slice_id!r} does not match the "
            "phase-9-packet-a-unbounded[-vN] identity pattern",
        )
        expected_artifact_paths = [
            f"reports/agent-loop/{manifest.slice_id}/cowork-audit.json",
            f"reports/agent-loop/{manifest.slice_id}/final-result.json",
        ]
        _require(
            list(manifest.artifact_paths) == expected_artifact_paths,
            "packet a artifact_paths must exactly track the active slice_id: "
            f"expected {expected_artifact_paths!r}, found {list(manifest.artifact_paths)!r}",
        )


def test_invalid_manifest_returns_schema_exit_code(tmp_path: Path, capsys) -> None:
    manifest = tmp_path / "bad.json"
    manifest.write_text("{}\n", encoding="utf-8")

    assert main(["--repo", str(tmp_path), "init", "--manifest", str(manifest)]) == 3
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"] == "schema_or_manifest"


def test_supervisor_rejects_symlink_repository_path(tmp_path: Path) -> None:
    real_repo = tmp_path / "real-repo"
    real_repo.mkdir()
    manifest = _manifest_file(real_repo)
    linked_repo = tmp_path / "repo-link"
    try:
        linked_repo.symlink_to(real_repo, target_is_directory=True)
    except OSError:
        pytest.skip("directory symlinks are unavailable")

    with pytest.raises(ValueError, match="repository path must be a real directory"):
        _supervisor(SimpleNamespace(repo=str(linked_repo), manifest=str(manifest)))


def test_supervisor_rejects_repository_reported_as_symlink(tmp_path: Path, monkeypatch) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    manifest = _manifest_file(repo)
    original_is_symlink = Path.is_symlink
    monkeypatch.setattr(
        Path,
        "is_symlink",
        lambda self: self == repo or original_is_symlink(self),
    )

    with pytest.raises(ValueError, match="repository path must be a real directory"):
        _supervisor(SimpleNamespace(repo=str(repo), manifest=str(manifest)))


@pytest.mark.skipif(os.name != "nt", reason="Windows reparse-point metadata is platform-specific")
def test_supervisor_rejects_repository_reported_as_windows_reparse_point(
    tmp_path: Path, monkeypatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    manifest = _manifest_file(repo)
    original_lstat = os.lstat

    def reparse_lstat(path, *args, **kwargs):
        result = original_lstat(path, *args, **kwargs)
        if Path(path) != repo:
            return result
        return SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x400)

    monkeypatch.setattr(os, "lstat", reparse_lstat)

    with pytest.raises(ValueError, match="repository path must be a real directory"):
        _supervisor(SimpleNamespace(repo=str(repo), manifest=str(manifest)))


def test_dry_run_fixture_is_token_free_and_deterministic(capsys) -> None:
    fixture = Path("tests/agent_loop/fixtures/two-slice-run.json")

    assert main(["dry-run", "--fixtures", str(fixture)]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["fixture"] == "two-slice-run"
    assert payload["model_calls"] == 0
    assert payload["passed"] is True
    assert payload["slices"] == 2
    assert payload["project_phase"] == 8
    assert payload["gate_boundaries"] == ["HUMAN_REQUIRED", "HUMAN_REQUIRED"]
    assert len(payload["trace_sha256"]) == 64


def test_dry_run_rehearsal_binds_every_commit_intent_to_the_feature_branch(
    tmp_path: Path,
) -> None:
    # Regression for the rehearsal fake's GitGuard-shaped stub: it must model
    # a real checked-out feature branch (never the "master" this loop must
    # never push to) and accept assert_commit_eligible's branch= contract,
    # so the token-free CLI path stays a faithful proof of the production
    # branch-binding/recheck lifecycle, not just something that avoids
    # crashing on a missing attribute.
    from tradebot.automation.rehearsal import run_token_free_rehearsal

    fixture = json.loads(
        Path("tests/agent_loop/fixtures/two-slice-run.json").read_text(encoding="utf-8")
    )

    result = run_token_free_rehearsal(tmp_path, fixture)

    assert result["passed"] is True
    intent_paths = sorted((tmp_path / ".agent-loop").rglob("commit-intent-*.json"))
    _require(len(intent_paths) == 2, "expected one commit intent per rehearsed slice")
    for intent_path in intent_paths:
        intent = json.loads(intent_path.read_text(encoding="utf-8"))
        _require(
            intent["branch"] == "codex/phase-9",
            f"commit intent {intent_path} was not bound to the rehearsed feature branch",
        )
        _require(intent["branch"] != "master", f"commit intent {intent_path} targeted master")


def test_failed_gate_returns_documented_exit_code(tmp_path: Path, capsys, monkeypatch) -> None:
    payload = valid_manifest_dict()
    payload["candidate_commit"] = "fbee3da"
    payload["gates"] = [
        {
            "name": "fail",
            "argv": [sys.executable, "-c", "raise SystemExit(1)"],
            "timeout_seconds": 30,
        }
    ]
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps(payload), encoding="utf-8")
    monkeypatch.setattr(
        GitGuard,
        "candidate_digest",
        lambda self, manifest, worktree=False: (("PROJECT.md",), "a" * 64),
    )

    assert main(["--repo", str(tmp_path), "init", "--manifest", str(manifest)]) == 0
    capsys.readouterr()
    assert main(["--repo", str(tmp_path), "step", "--manifest", str(manifest)]) == 0
    capsys.readouterr()
    assert main(["--repo", str(tmp_path), "step", "--manifest", str(manifest)]) == 0
    capsys.readouterr()
    assert main(["--repo", str(tmp_path), "run-gates", "--manifest", str(manifest)]) == 6


def test_run_claude_validates_canonical_call_before_launch(
    tmp_path: Path, capsys, monkeypatch
) -> None:
    manifest = _manifest_file(tmp_path)
    calls = 0

    def forbidden_run(self, **kwargs):
        del self, kwargs
        nonlocal calls
        calls += 1
        raise AssertionError("runner must not launch")

    monkeypatch.setattr(ClaudeRunner, "run", forbidden_run)
    assert main(["--repo", str(tmp_path), "init", "--manifest", str(manifest)]) == 0
    capsys.readouterr()
    assert main(["--repo", str(tmp_path), "step", "--manifest", str(manifest)]) == 0
    capsys.readouterr()

    assert main(["--repo", str(tmp_path), "run-claude", "--manifest", str(manifest)]) == 3
    assert calls == 0


def test_run_claude_launches_worker_in_requested_repository(
    tmp_path: Path, capsys, monkeypatch
) -> None:
    manifest = _manifest_file(tmp_path)
    captured: dict[str, object] = {}

    monkeypatch.setattr(
        ProjectSupervisor,
        "prepare_claude_call",
        lambda self: SimpleNamespace(
            prompt_path=tmp_path / "prompt.md",
            schema_path=tmp_path / "schema.json",
            output_path=tmp_path / "result.json",
            model="sonnet",
            effort="high",
            budget=object(),
        ),
    )

    def fake_run(self, **kwargs):
        del self
        captured.update(kwargs)
        return object(), object()

    monkeypatch.setattr(ClaudeRunner, "run", fake_run)
    monkeypatch.setattr(
        ProjectSupervisor,
        "ingest_claude",
        lambda self, path, usage: {"ingested": str(path), "usage": usage is not None},
    )

    assert main(["--repo", str(tmp_path), "run-claude", "--manifest", str(manifest)]) == 0
    capsys.readouterr()

    assert captured["cwd"] == tmp_path
