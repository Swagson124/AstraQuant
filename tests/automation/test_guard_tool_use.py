"""Focused tests for automation/claude/guard-tool-use.ps1 (PreToolUse hook guard).

Strict TDD: written before the guard script exists, to capture RED first.
Each test invokes the real PowerShell script as a subprocess (no mocking of
PowerShell itself) and feeds it the same JSON-on-stdin shape Claude Code's
PreToolUse hook contract uses. Contract under test: exit 0 = allow,
exit 2 = block with a reason on stderr. Skips cleanly only if PowerShell is
genuinely unavailable.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
GUARD_SCRIPT = REPO_ROOT / "automation" / "claude" / "guard-tool-use.ps1"
PRIMARY_WORKTREE = r"C:\Projects\TradingBot"
ACTIVE_WORKTREE = r"C:\Projects\TradingBot\.worktrees\phase-8-5d-gateway"

POWERSHELL = shutil.which("powershell") or shutil.which("pwsh")


def _run_guard(hook_input: dict) -> subprocess.CompletedProcess:
    if POWERSHELL is None:
        pytest.skip("PowerShell is not available on this host")
    if not GUARD_SCRIPT.exists():
        pytest.fail(
            f"guard script not found at {GUARD_SCRIPT} (expected RED before implementation)"
        )
    return subprocess.run(
        [
            POWERSHELL,
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(GUARD_SCRIPT),
        ],
        input=json.dumps(hook_input),
        capture_output=True,
        text=True,
        timeout=30,
    )


def _hook(tool_name: str, tool_input: dict, cwd: str = ACTIVE_WORKTREE) -> dict:
    return {"tool_name": tool_name, "tool_input": tool_input, "cwd": cwd}


class TestAllowsSafeOperations:
    def test_edit_inside_active_worktree_is_allowed(self):
        result = _run_guard(
            _hook("Edit", {"file_path": str(Path(ACTIVE_WORKTREE) / "src" / "x.py")})
        )
        assert result.returncode == 0, result.stderr

    def test_write_inside_active_worktree_is_allowed(self):
        result = _run_guard(
            _hook("Write", {"file_path": str(Path(ACTIVE_WORKTREE) / "tests" / "y.py")})
        )
        assert result.returncode == 0, result.stderr

    def test_routine_git_status_is_allowed(self):
        result = _run_guard(_hook("Bash", {"command": "git status --short"}))
        assert result.returncode == 0, result.stderr

    def test_routine_pytest_is_allowed(self):
        result = _run_guard(_hook("Bash", {"command": "python -m pytest tests/automation -q"}))
        assert result.returncode == 0, result.stderr


class TestBlocksSecrets:
    def test_write_to_dot_env_is_blocked(self):
        result = _run_guard(_hook("Write", {"file_path": str(Path(ACTIVE_WORKTREE) / ".env")}))
        assert result.returncode == 2
        assert result.stderr.strip() != ""

    def test_edit_to_credentials_file_is_blocked(self):
        result = _run_guard(
            _hook("Edit", {"file_path": str(Path(ACTIVE_WORKTREE) / "config" / "credentials.json")})
        )
        assert result.returncode == 2

    def test_edit_to_secret_key_file_is_blocked(self):
        result = _run_guard(
            _hook("Edit", {"file_path": str(Path(ACTIVE_WORKTREE) / "secrets" / "id_rsa.pem")})
        )
        assert result.returncode == 2

    def test_write_to_dot_env_local_is_blocked(self):
        result = _run_guard(
            _hook("Write", {"file_path": str(Path(ACTIVE_WORKTREE) / ".env.local")})
        )
        assert result.returncode == 2

    def test_write_to_dot_env_production_is_blocked(self):
        result = _run_guard(
            _hook("Write", {"file_path": str(Path(ACTIVE_WORKTREE) / ".env.production")})
        )
        assert result.returncode == 2

    def test_write_to_nested_dot_env_local_is_blocked(self):
        result = _run_guard(
            _hook(
                "Write",
                {"file_path": str(Path(ACTIVE_WORKTREE) / "config" / "nested" / ".env.local")},
            )
        )
        assert result.returncode == 2

    def test_edit_to_deeply_nested_secret_filename_is_blocked(self):
        result = _run_guard(
            _hook(
                "Edit",
                {
                    "file_path": str(
                        Path(ACTIVE_WORKTREE)
                        / "deploy"
                        / "nested"
                        / "dir"
                        / "prod_api_credential.json"
                    )
                },
            )
        )
        assert result.returncode == 2


class TestBlocksConflictedPrimaryWorktree:
    def test_edit_outside_dot_worktrees_is_blocked(self):
        result = _run_guard(
            _hook("Edit", {"file_path": str(Path(PRIMARY_WORKTREE) / "src" / "tradebot" / "x.py")})
        )
        assert result.returncode == 2

    def test_bash_cd_into_primary_worktree_is_blocked(self):
        result = _run_guard(_hook("Bash", {"command": rf"cd {PRIMARY_WORKTREE} && git status"}))
        assert result.returncode == 2

    def test_edit_inside_a_different_named_worktree_is_allowed(self):
        other_worktree = str(
            Path(PRIMARY_WORKTREE) / ".worktrees" / "some-other-slice" / "src" / "x.py"
        )
        result = _run_guard(_hook("Edit", {"file_path": other_worktree}, cwd=other_worktree))
        assert result.returncode == 0, result.stderr

    def test_bash_command_mentioning_approved_worktree_elsewhere_still_blocks_primary_hit(self):
        # Attack: an approved `.worktrees` path appears somewhere in the command,
        # but a *separate* reference to the primary root is not under `.worktrees`
        # at all. A naive "does the text contain .worktrees anywhere" check would
        # wrongly allow this. Every occurrence of the primary root must be judged
        # independently.
        other_worktree_file = str(
            Path(PRIMARY_WORKTREE) / ".worktrees" / "some-other-slice" / "README.md"
        )
        command = (
            f'type "{other_worktree_file}" && '
            f'del "{Path(PRIMARY_WORKTREE) / "src" / "tradebot" / "risk.py"}"'
        )
        result = _run_guard(_hook("Bash", {"command": command}))
        assert result.returncode == 2

    def test_edit_path_with_decoy_worktrees_mention_before_primary_root_hit_is_blocked(self):
        # Attack: the file_path string itself contains a `.worktrees` segment
        # earlier, followed by a second, unrelated primary-root reference that
        # is not under `.worktrees`.
        decoy = str(Path(PRIMARY_WORKTREE) / ".worktrees" / "some-other-slice")
        file_path = f"{decoy};{Path(PRIMARY_WORKTREE) / 'src' / 'tradebot' / 'risk.py'}"
        result = _run_guard(_hook("Edit", {"file_path": file_path}))
        assert result.returncode == 2

    def test_primary_root_immediately_followed_by_forward_slash_worktrees_is_allowed(self):
        # The allowed suffix must accept both backslash and forward-slash
        # separators around `.worktrees`, not just the canonical backslash form.
        file_path = r"C:\Projects\TradingBot/.worktrees/some-other-slice/src/x.py"
        result = _run_guard(_hook("Edit", {"file_path": file_path}))
        assert result.returncode == 0, result.stderr


class TestBlocksNetworkAndBrokerCommands:
    @pytest.mark.parametrize(
        "command",
        [
            "curl https://api.alpaca.markets/v2/account",
            "wget https://example.com/payload",
            "Invoke-WebRequest -Uri https://example.com",
            "Invoke-RestMethod -Uri https://paper-api.alpaca.markets/v2/orders",
        ],
    )
    def test_network_commands_are_blocked(self, command):
        result = _run_guard(_hook("Bash", {"command": command}))
        assert result.returncode == 2

    @pytest.mark.parametrize(
        "command",
        [
            "python -m tradebot.live --mode live",
            "python scripts/run_paper_trading.py",
            "echo $env:ALPACA_LIVE_ENDPOINT",
        ],
    )
    def test_broker_paper_live_commands_are_blocked(self, command):
        result = _run_guard(_hook("Bash", {"command": command}))
        assert result.returncode == 2


class TestBlocksDestructiveGit:
    @pytest.mark.parametrize(
        "command",
        [
            "git reset --hard origin/master",
            "git checkout -- .",
            "git clean -fdx",
            "git push --force origin codex/phase-8-5d-gateway",
            "git branch -D codex/phase-8-5d-gateway",
        ],
    )
    def test_destructive_git_is_blocked(self, command):
        result = _run_guard(_hook("Bash", {"command": command}))
        assert result.returncode == 2
