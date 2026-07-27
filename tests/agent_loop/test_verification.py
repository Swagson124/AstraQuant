from __future__ import annotations

import hashlib
import subprocess
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from tradebot.automation.models import SliceManifest, canonical_json_bytes, sha256_hex
from tradebot.automation.verification import (
    ALPACA_ENV_KEYS,
    FORBIDDEN_GATE_SCRIPTS,
    ForbiddenGateCommandError,
    GateRunner,
    scrub_broker_environment,
)

from .factories import valid_manifest_dict


class _FakeCall:
    def __init__(self, argv: Sequence[str], kwargs: dict[str, Any]) -> None:
        self.argv = list(argv)
        self.kwargs = kwargs


class _FakeProcessRunner:
    """Records every invocation and returns/raises the next scripted response."""

    def __init__(self, responses: Sequence[Any]) -> None:
        self._responses = list(responses)
        self.calls: list[_FakeCall] = []

    def __call__(self, argv: Sequence[str], **kwargs: Any) -> Any:
        self.calls.append(_FakeCall(argv, kwargs))
        response = self._responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response


def _completed(
    argv: Sequence[str], *, returncode: int, stdout: bytes = b"", stderr: bytes = b""
) -> subprocess.CompletedProcess[bytes]:
    return subprocess.CompletedProcess(
        args=list(argv), returncode=returncode, stdout=stdout, stderr=stderr
    )


def _manifest_with_gates(gates: Sequence[dict[str, Any]]) -> SliceManifest:
    raw = valid_manifest_dict()
    raw["gates"] = list(gates)
    return SliceManifest.model_validate(raw)


def _clock(start: datetime, step: timedelta = timedelta(seconds=1)) -> Callable[[], datetime]:
    state = {"now": start}

    def _now() -> datetime:
        current = state["now"]
        state["now"] = current + step
        return current

    return _now


# ---------------------------------------------------------------------------
# scrub_broker_environment
# ---------------------------------------------------------------------------


def test_scrub_broker_environment_removes_every_alpaca_key() -> None:
    source: Mapping[str, str] = {
        "APCA_API_KEY_ID": "id",
        "APCA_API_SECRET_KEY": "secret",
        "APCA_API_BASE_URL": "https://paper-api.alpaca.markets",
        "ALPACA_API_KEY": "id2",
        "ALPACA_SECRET_KEY": "secret2",
        "ALPACA_BASE_URL": "https://paper-api.alpaca.markets",
        "PATH": "/usr/bin",
        "UNRELATED": "keep-me",
    }
    scrubbed = scrub_broker_environment(source)
    assert set(scrubbed) == {"PATH", "UNRELATED"}
    for key in ALPACA_ENV_KEYS:
        assert key not in scrubbed


def test_scrub_broker_environment_returns_new_dict_not_a_view() -> None:
    source = {"PATH": "/usr/bin"}
    scrubbed = scrub_broker_environment(source)
    scrubbed["PATH"] = "mutated"
    assert source["PATH"] == "/usr/bin"


# ---------------------------------------------------------------------------
# GateRunner: forbidden broker scripts rejected before process creation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("script", sorted(FORBIDDEN_GATE_SCRIPTS))
def test_gate_runner_rejects_forbidden_broker_script(script: str, tmp_path: Path) -> None:
    manifest = _manifest_with_gates(
        [{"name": "broker-gate", "argv": [".venv/Scripts/python.exe", script]}]
    )
    runner_calls = _FakeProcessRunner([])
    runner = GateRunner(
        tmp_path,
        tmp_path / ".agent-loop",
        process_runner=runner_calls,
        environ={"PATH": "/usr/bin"},
    )
    with pytest.raises(ForbiddenGateCommandError):
        runner.run(manifest, now=_clock(datetime(2026, 7, 26, tzinfo=UTC)))
    assert runner_calls.calls == []


def test_gate_runner_rejects_forbidden_script_with_backslash_separators(tmp_path: Path) -> None:
    manifest = _manifest_with_gates(
        [{"name": "broker-gate", "argv": [".venv/Scripts/python.exe", "scripts\\run_live.py"]}]
    )
    runner_calls = _FakeProcessRunner([])
    runner = GateRunner(tmp_path, tmp_path / ".agent-loop", process_runner=runner_calls, environ={})
    with pytest.raises(ForbiddenGateCommandError):
        runner.run(manifest, now=_clock(datetime(2026, 7, 26, tzinfo=UTC)))
    assert runner_calls.calls == []


def test_gate_runner_rejects_forbidden_script_with_dot_slash_prefix(tmp_path: Path) -> None:
    # F1 regression: "./scripts/run_live.py" is byte-different from the
    # canonical "scripts/run_live.py" spelling but names the same file.
    manifest = _manifest_with_gates(
        [{"name": "broker-gate", "argv": [".venv/Scripts/python.exe", "./scripts/run_live.py"]}]
    )
    runner_calls = _FakeProcessRunner([])
    runner = GateRunner(tmp_path, tmp_path / ".agent-loop", process_runner=runner_calls, environ={})
    with pytest.raises(ForbiddenGateCommandError):
        runner.run(manifest, now=_clock(datetime(2026, 7, 26, tzinfo=UTC)))
    assert runner_calls.calls == []


def test_gate_runner_rejects_forbidden_script_with_dot_dot_traversal(tmp_path: Path) -> None:
    # F1 regression: "scripts/../scripts/run_live.py" resolves to the same
    # file via a traversal spelling.
    manifest = _manifest_with_gates(
        [
            {
                "name": "broker-gate",
                "argv": [".venv/Scripts/python.exe", "scripts/../scripts/run_live.py"],
            }
        ]
    )
    runner_calls = _FakeProcessRunner([])
    runner = GateRunner(tmp_path, tmp_path / ".agent-loop", process_runner=runner_calls, environ={})
    with pytest.raises(ForbiddenGateCommandError):
        runner.run(manifest, now=_clock(datetime(2026, 7, 26, tzinfo=UTC)))
    assert runner_calls.calls == []


def test_gate_runner_rejects_forbidden_script_with_absolute_repo_path(tmp_path: Path) -> None:
    # F1 regression: an absolute path to the same repository file must be
    # rejected, not just the four literal relative spellings.
    absolute_script = str(tmp_path / "scripts" / "run_live.py")
    manifest = _manifest_with_gates(
        [{"name": "broker-gate", "argv": [".venv/Scripts/python.exe", absolute_script]}]
    )
    runner_calls = _FakeProcessRunner([])
    runner = GateRunner(tmp_path, tmp_path / ".agent-loop", process_runner=runner_calls, environ={})
    with pytest.raises(ForbiddenGateCommandError):
        runner.run(manifest, now=_clock(datetime(2026, 7, 26, tzinfo=UTC)))
    assert runner_calls.calls == []


def test_scrub_broker_environment_removes_mixed_and_lowercase_keys() -> None:
    # F1 regression: Windows can preserve a differently cased env var name;
    # scrubbing must be case-insensitive.
    source: Mapping[str, str] = {
        "apca_api_key_id": "leak-lower",
        "Apca_Api_Secret_Key": "leak-mixed",
        "PATH": "/usr/bin",
    }
    scrubbed = scrub_broker_environment(source)
    assert set(scrubbed) == {"PATH"}


def test_gate_runner_rejects_manifest_when_any_gate_is_forbidden(tmp_path: Path) -> None:
    manifest = _manifest_with_gates(
        [
            {"name": "focused", "argv": [".venv/Scripts/python.exe", "-m", "pytest"]},
            {"name": "broker-gate", "argv": [".venv/Scripts/python.exe", "scripts/run_paper.py"]},
        ]
    )
    runner_calls = _FakeProcessRunner([_completed(["ignored"], returncode=0)])
    runner = GateRunner(tmp_path, tmp_path / ".agent-loop", process_runner=runner_calls, environ={})
    with pytest.raises(ForbiddenGateCommandError):
        runner.run(manifest, now=_clock(datetime(2026, 7, 26, tzinfo=UTC)))
    assert runner_calls.calls == []


# ---------------------------------------------------------------------------
# GateRunner: safe execution, scrubbed environment, evidence
# ---------------------------------------------------------------------------


def test_gate_runner_invokes_fake_runner_with_scrubbed_env_and_no_shell(tmp_path: Path) -> None:
    manifest = _manifest_with_gates(
        [
            {
                "name": "focused",
                "argv": [".venv/Scripts/python.exe", "-m", "pytest", "-q"],
                "timeout_seconds": 120,
                "expected_exit_code": 0,
            }
        ]
    )
    fake = _FakeProcessRunner([_completed(["ignored"], returncode=0, stdout=b"ok\n", stderr=b"")])
    credential_env = {
        "APCA_API_KEY_ID": "leak",
        "PATH": "/usr/bin",
    }
    runner = GateRunner(
        tmp_path, tmp_path / ".agent-loop", process_runner=fake, environ=credential_env
    )
    report = runner.run(manifest, now=_clock(datetime(2026, 7, 26, tzinfo=UTC)))

    assert len(fake.calls) == 1
    call = fake.calls[0]
    assert call.argv == [".venv/Scripts/python.exe", "-m", "pytest", "-q"]
    assert call.kwargs["cwd"] == tmp_path
    assert call.kwargs["shell"] is False
    assert call.kwargs["capture_output"] is True
    assert call.kwargs["timeout"] == 120
    assert call.kwargs["check"] is False
    env = call.kwargs["env"]
    assert "APCA_API_KEY_ID" not in env
    assert env["PATH"] == "/usr/bin"
    assert report.passed is True
    assert report.manifest_sha256 == sha256_hex(canonical_json_bytes(manifest))


def test_gate_runner_writes_raw_evidence_and_hashes(tmp_path: Path) -> None:
    manifest = _manifest_with_gates(
        [{"name": "focused", "argv": [".venv/Scripts/python.exe", "-m", "pytest"]}]
    )
    stdout = b"1 passed\n"
    stderr = b""
    fake = _FakeProcessRunner([_completed(["ignored"], returncode=0, stdout=stdout, stderr=stderr)])
    raw_root = tmp_path / ".agent-loop"
    runner = GateRunner(tmp_path, raw_root, process_runner=fake, environ={})
    report = runner.run(manifest, now=_clock(datetime(2026, 7, 26, tzinfo=UTC)))

    evidence = report.commands[0]
    assert evidence.stdout_sha256 == hashlib.sha256(stdout).hexdigest()
    assert evidence.stderr_sha256 == hashlib.sha256(stderr).hexdigest()

    stdout_path = raw_root / manifest.slice_id / "raw" / "gates" / "0-focused.stdout"
    stderr_path = raw_root / manifest.slice_id / "raw" / "gates" / "0-focused.stderr"
    assert stdout_path.read_bytes() == stdout
    assert stderr_path.read_bytes() == stderr


def test_gate_runner_fails_when_exit_code_does_not_match_expected(tmp_path: Path) -> None:
    manifest = _manifest_with_gates(
        [
            {
                "name": "focused",
                "argv": [".venv/Scripts/python.exe", "-m", "pytest"],
                "expected_exit_code": 0,
            }
        ]
    )
    fake = _FakeProcessRunner([_completed(["ignored"], returncode=1, stdout=b"", stderr=b"boom")])
    runner = GateRunner(tmp_path, tmp_path / ".agent-loop", process_runner=fake, environ={})
    report = runner.run(manifest, now=_clock(datetime(2026, 7, 26, tzinfo=UTC)))
    assert report.passed is False
    assert report.commands[0].exit_code == 1


def test_gate_runner_represents_timeout_as_exit_code_124(tmp_path: Path) -> None:
    manifest = _manifest_with_gates(
        [
            {
                "name": "slow",
                "argv": [".venv/Scripts/python.exe", "-m", "pytest"],
                "timeout_seconds": 5,
            }
        ]
    )
    fake = _FakeProcessRunner(
        [subprocess.TimeoutExpired(cmd=[".venv/Scripts/python.exe", "-m", "pytest"], timeout=5)]
    )
    raw_root = tmp_path / ".agent-loop"
    runner = GateRunner(tmp_path, raw_root, process_runner=fake, environ={})
    report = runner.run(manifest, now=_clock(datetime(2026, 7, 26, tzinfo=UTC)))

    evidence = report.commands[0]
    assert evidence.exit_code == 124
    assert report.passed is False
    stderr_path = raw_root / manifest.slice_id / "raw" / "gates" / "0-slow.stderr"
    stderr_bytes = stderr_path.read_bytes()
    assert b"timed out" in stderr_bytes
    assert b"5" in stderr_bytes
    assert evidence.stderr_sha256 == hashlib.sha256(stderr_bytes).hexdigest()


def test_gate_runner_passes_multiple_gates_in_order(tmp_path: Path) -> None:
    manifest = _manifest_with_gates(
        [
            {"name": "focused", "argv": [".venv/Scripts/python.exe", "-m", "pytest"]},
            {"name": "ruff", "argv": [".venv/Scripts/python.exe", "-m", "ruff", "check", "."]},
        ]
    )
    fake = _FakeProcessRunner(
        [
            _completed(["ignored"], returncode=0),
            _completed(["ignored"], returncode=0),
        ]
    )
    runner = GateRunner(tmp_path, tmp_path / ".agent-loop", process_runner=fake, environ={})
    report = runner.run(manifest, now=_clock(datetime(2026, 7, 26, tzinfo=UTC)))
    assert report.passed is True
    assert [c.argv for c in report.commands] == [
        (".venv/Scripts/python.exe", "-m", "pytest"),
        (".venv/Scripts/python.exe", "-m", "ruff", "check", "."),
    ]
