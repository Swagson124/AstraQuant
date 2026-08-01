from __future__ import annotations

import json
import sys
from pathlib import Path

from tests.agent_loop.factories import valid_manifest_dict
from tradebot.automation.cli import main
from tradebot.automation.git_guard import GitGuard
from tradebot.automation.model_runner import ClaudeRunner


def _manifest_file(tmp_path: Path) -> Path:
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(valid_manifest_dict()), encoding="utf-8")
    return path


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


def test_invalid_manifest_returns_schema_exit_code(tmp_path: Path, capsys) -> None:
    manifest = tmp_path / "bad.json"
    manifest.write_text("{}\n", encoding="utf-8")

    assert main(["--repo", str(tmp_path), "init", "--manifest", str(manifest)]) == 3
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"] == "schema_or_manifest"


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
