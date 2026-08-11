"""Focused tests for automation/claude/run-phase8-supervisor.ps1.

Strict TDD: written before the supervisor script exists, to capture RED
first. Every scenario drives a fake `claude` executable
(tests/automation/fixtures/fake_claude.ps1) via -ClaudeExecutable; the real
`claude` binary is never invoked from these tests. Skips cleanly only if
PowerShell is genuinely unavailable.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SUPERVISOR_SCRIPT = REPO_ROOT / "automation" / "claude" / "run-phase8-supervisor.ps1"
FAKE_CLAUDE = REPO_ROOT / "tests" / "automation" / "fixtures" / "fake_claude.ps1"

POWERSHELL = shutil.which("powershell") or shutil.which("pwsh")

UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")


def _write_plan(path: Path, steps: list[dict]) -> None:
    path.write_text(json.dumps(steps), encoding="utf-8")


def _run_supervisor(
    tmp_path: Path,
    plan: list[dict],
    *,
    max_cycles: int = 1,
    dry_run: bool = False,
    state: dict | None = None,
    session_id_file: Path | None = None,
):
    if POWERSHELL is None:
        pytest.skip("PowerShell is not available on this host")
    if not SUPERVISOR_SCRIPT.exists():
        pytest.fail(
            f"supervisor script not found at {SUPERVISOR_SCRIPT} "
            "(expected RED before implementation)"
        )

    plan_path = tmp_path / "plan.json"
    _write_plan(plan_path, plan)

    argv_log = tmp_path / "argv.log"
    call_index_file = tmp_path / "call-index.txt"
    retry_log = tmp_path / "retry.log"
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps(state or {"status": "in_progress"}), encoding="utf-8")
    session_file = session_id_file or (tmp_path / "session-id.txt")
    log_dir = tmp_path / "logs"

    env = {
        "FAKE_CLAUDE_ARGV_LOG": str(argv_log),
        "FAKE_CLAUDE_PLAN": str(plan_path),
        "FAKE_CLAUDE_CALL_INDEX": str(call_index_file),
    }
    import os

    full_env = {**os.environ, **env}

    args = [
        POWERSHELL,
        "-NoProfile",
        "-NonInteractive",
        "-ExecutionPolicy",
        "Bypass",
        "-File",
        str(SUPERVISOR_SCRIPT),
        "-ClaudeExecutable",
        POWERSHELL,
        "-ClaudeExecutableArgsPrefix",
        str(FAKE_CLAUDE),
        "-SessionIdFile",
        str(session_file),
        "-StateFile",
        str(state_file),
        "-RetryLogFile",
        str(retry_log),
        "-RetryDelaySeconds",
        "0",
        "-NoProgressDelaySeconds",
        "0",
        "-NoProgressLogFile",
        str(tmp_path / "no-progress.log"),
        "-MaxCycles",
        str(max_cycles),
        "-LogDir",
        str(log_dir),
    ]
    if dry_run:
        args.append("-DryRun")

    proc = subprocess.run(
        args, capture_output=True, text=True, timeout=60, env=full_env, stdin=subprocess.DEVNULL
    )
    return proc, argv_log, retry_log, session_file, call_index_file


LIMIT_STEP = {
    "stdout": "",
    "stderr": "Claude usage limit reached. Please try again later.",
    "exitCode": 1,
}
UNRELATED_FAILURE_STEP = {"stdout": "", "stderr": "boom: unrelated crash", "exitCode": 1}
SUCCESS_STEP = {"stdout": "ok", "stderr": "", "exitCode": 0}


class TestFirstCallUsesSessionId:
    def test_first_call_passes_session_id_not_resume(self, tmp_path):
        proc, argv_log, _, session_file, _ = _run_supervisor(tmp_path, [SUCCESS_STEP], max_cycles=1)
        assert proc.returncode == 0, proc.stderr
        assert session_file.exists()
        session_id = session_file.read_text(encoding="utf-8").strip()
        assert UUID_RE.fullmatch(session_id)
        lines = argv_log.read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) == 1
        assert "--session-id" in lines[0]
        assert session_id in lines[0]
        assert "--resume" not in lines[0]

    def test_noninteractive_calls_use_auto_permission_mode(self, tmp_path):
        proc, argv_log, _, _, _ = _run_supervisor(tmp_path, [SUCCESS_STEP], max_cycles=1)
        assert proc.returncode == 0, proc.stderr
        argv = argv_log.read_text(encoding="utf-8")
        assert "--permission-mode auto" in argv


class TestContinuationUsesExactResume:
    def test_second_invocation_resumes_exact_session(self, tmp_path):
        session_file = tmp_path / "session-id.txt"
        proc1, _, _, _, _ = _run_supervisor(
            tmp_path, [SUCCESS_STEP], max_cycles=1, session_id_file=session_file
        )
        assert proc1.returncode == 0, proc1.stderr
        first_id = session_file.read_text(encoding="utf-8").strip()

        tmp_path_2 = tmp_path / "second-run"
        tmp_path_2.mkdir()
        proc2, argv_log2, _, _, _ = _run_supervisor(
            tmp_path_2, [SUCCESS_STEP], max_cycles=1, session_id_file=session_file
        )
        assert proc2.returncode == 0, proc2.stderr
        lines = argv_log2.read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) == 1
        assert "--resume" in lines[0]
        assert first_id in lines[0]
        assert "--session-id" not in lines[0]


class TestQuotaRetry:
    def test_two_limit_responses_then_success_retries_twice(self, tmp_path):
        plan = [LIMIT_STEP, LIMIT_STEP, SUCCESS_STEP]
        proc, argv_log, retry_log, _, _ = _run_supervisor(tmp_path, plan, max_cycles=3)
        assert proc.returncode == 0, proc.stderr
        lines = argv_log.read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) == 3
        assert retry_log.exists()
        retry_lines = [
            line for line in retry_log.read_text(encoding="utf-8").splitlines() if line.strip()
        ]
        assert len(retry_lines) == 2


class TestNoProgressBackoff:
    def test_success_without_repository_or_state_change_records_no_progress(self, tmp_path):
        proc, argv_log, _, _, _ = _run_supervisor(
            tmp_path, [SUCCESS_STEP, SUCCESS_STEP], max_cycles=2
        )
        assert proc.returncode == 0, proc.stderr
        assert len(argv_log.read_text(encoding="utf-8").strip().splitlines()) == 2
        no_progress_log = tmp_path / "no-progress.log"
        assert no_progress_log.exists()
        lines = [line for line in no_progress_log.read_text(encoding="utf-8").splitlines() if line]
        assert len(lines) == 2
        assert all("NO_PROGRESS" in line for line in lines)


class TestUnrelatedFailureDoesNotRetry:
    def test_unrelated_failure_exits_nonzero_without_retry(self, tmp_path):
        proc, argv_log, retry_log, _, _ = _run_supervisor(
            tmp_path, [UNRELATED_FAILURE_STEP], max_cycles=3
        )
        assert proc.returncode != 0
        lines = argv_log.read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) == 1
        assert not retry_log.exists() or retry_log.read_text(encoding="utf-8").strip() == ""


class TestTerminalStateStops:
    @pytest.mark.parametrize("status", ["audit_ready", "human_required", "complete"])
    def test_terminal_state_stops_without_further_calls(self, tmp_path, status):
        proc, argv_log, _, _, _ = _run_supervisor(
            tmp_path, [SUCCESS_STEP, SUCCESS_STEP], max_cycles=5, state={"status": status}
        )
        assert proc.returncode == 0, proc.stderr
        lines = argv_log.read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) == 1


class TestDryRun:
    def test_dry_run_never_invokes_claude(self, tmp_path):
        proc, argv_log, _, session_file, _ = _run_supervisor(
            tmp_path, [SUCCESS_STEP], max_cycles=1, dry_run=True
        )
        assert proc.returncode == 0, proc.stderr
        assert not argv_log.exists()
        assert "would run" in (proc.stdout + proc.stderr).lower()
