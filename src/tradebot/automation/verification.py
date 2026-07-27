"""Deterministic, credential-safe gate execution for the autonomous slice loop.

``GateRunner`` executes a manifest's declared gate commands (focused tests,
full suite, formatting, etc.) exactly as specified, with the Alpaca broker
credential keys stripped from the child process environment and the four
broker-mutating scripts refused before any process is created. It never
interprets a shell, never widens the command beyond what the manifest
declares, and captures every command's raw stdout/stderr as durable,
content-hashed evidence rather than embedding raw output in the report
itself.
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Protocol

from tradebot.automation.models import (
    CommandEvidence,
    GateReport,
    SliceManifest,
    canonical_json_bytes,
    sha256_hex,
)

#: Alpaca/broker credential environment variables that must never reach a
#: gate's child process, whatever mode (paper or live) they happen to hold.
ALPACA_ENV_KEYS: frozenset[str] = frozenset(
    {
        "APCA_API_KEY_ID",
        "APCA_API_SECRET_KEY",
        "APCA_API_BASE_URL",
        "ALPACA_API_KEY",
        "ALPACA_SECRET_KEY",
        "ALPACA_BASE_URL",
    }
)

#: Case-folded lookup set backing :func:`scrub_broker_environment`. Windows
#: environments can preserve any casing for a variable name, so matching
#: must be case-insensitive even though the canonical spellings above are
#: uppercase.
_ALPACA_ENV_KEYS_CASEFOLDED: frozenset[str] = frozenset(key.upper() for key in ALPACA_ENV_KEYS)

#: Repository-relative scripts that place live/paper orders or call the
#: broker; a gate whose argv references one of these is refused outright.
FORBIDDEN_GATE_SCRIPTS: frozenset[str] = frozenset(
    {
        "scripts/run_live.py",
        "scripts/run_paper.py",
        "scripts/smoke_test_broker.py",
        "scripts/verify_alpaca.py",
    }
)


class ForbiddenGateCommandError(Exception):
    """Raised when a gate's argv references a broker-mutating or live-trading script."""


def scrub_broker_environment(source: Mapping[str, str]) -> dict[str, str]:
    """Return a copy of ``source`` with every Alpaca credential key removed.

    Matching is case-insensitive: Windows can preserve any casing for an
    environment variable name, so a lowercase or mixed-case spelling of a
    credential key must be stripped exactly like the canonical uppercase one.
    """
    return {
        key: value
        for key, value in source.items()
        if key.upper() not in _ALPACA_ENV_KEYS_CASEFOLDED
    }


class _ProcessRunner(Protocol):
    def __call__(
        self,
        argv: Sequence[str],
        *,
        cwd: Path,
        env: Mapping[str, str],
        shell: bool,
        capture_output: bool,
        timeout: int,
        check: bool,
    ) -> subprocess.CompletedProcess[bytes]: ...


def _forbidden_script_canonical_paths(repo: Path) -> frozenset[str]:
    """Canonical, case-folded absolute paths for the four forbidden scripts.

    Resolved relative to ``repo`` so every equivalent spelling of the same
    repository file (``./scripts/run_live.py``, ``scripts/../scripts/
    run_live.py``, an absolute in-repo path, ...) collapses onto the same
    comparison key. ``os.path.normcase`` is a no-op on POSIX and lowercases
    on Windows, matching the platform's actual filesystem case sensitivity.
    """
    return frozenset(
        os.path.normcase(str((repo / script).resolve())) for script in FORBIDDEN_GATE_SCRIPTS
    )


def _resolve_repo_relative_token(token: str, repo: Path) -> Path | None:
    """Best-effort canonical filesystem path for an argv token.

    Returns ``None`` when the token cannot plausibly be resolved as a path
    (e.g. it contains characters invalid on the current filesystem) --
    callers treat that as "not a match," never as an error, so ordinary
    flags and module names are never rejected merely for resembling a path.
    This resolution is used only to detect forbidden-script equivalence; it
    never changes the token actually passed to the child process.
    """
    if not token:
        return None
    normalized = token.replace("\\", "/")
    is_drive_qualified = len(normalized) >= 2 and normalized[1] == ":"
    if normalized.startswith("/") or is_drive_qualified:
        candidate = Path(normalized)
    else:
        candidate = repo / normalized
    try:
        return candidate.resolve()
    except (OSError, ValueError):
        return None


def _assert_gates_are_safe(manifest: SliceManifest, repo: Path) -> None:
    forbidden = _forbidden_script_canonical_paths(repo)
    for gate in manifest.gates:
        for token in gate.argv:
            resolved = _resolve_repo_relative_token(token, repo)
            if resolved is None:
                continue
            if os.path.normcase(str(resolved)) in forbidden:
                raise ForbiddenGateCommandError(
                    f"gate {gate.name!r} references forbidden broker script {token!r}"
                )


def _write_atomic_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(path.name + ".tmp")
    with open(tmp_path, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp_path, path)


class GateRunner:
    """Runs a manifest's declared gates with a scrubbed environment and no shell.

    Raw stdout/stderr for each command is written atomically under
    ``raw_root/<slice-id>/raw/gates/`` and referenced from ``CommandEvidence``
    by path and content hash only -- the durable audit trail never embeds
    raw command output directly.
    """

    def __init__(
        self,
        repo: Path,
        raw_root: Path,
        *,
        process_runner: _ProcessRunner = subprocess.run,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        self._repo = repo
        self._raw_root = raw_root
        self._process_runner = process_runner
        self._environ = dict(os.environ) if environ is None else dict(environ)

    def run(self, manifest: SliceManifest, *, now: Callable[[], datetime]) -> GateReport:
        """Execute every gate in ``manifest.gates`` in order and report the outcome."""
        _assert_gates_are_safe(manifest, self._repo)
        scrubbed_env = scrub_broker_environment(self._environ)
        gates_dir = self._raw_root / manifest.slice_id / "raw" / "gates"

        commands: list[CommandEvidence] = []
        all_passed = True
        for index, gate in enumerate(manifest.gates):
            argv = list(gate.argv)
            started_at = now()
            try:
                completed = self._process_runner(
                    argv,
                    cwd=self._repo,
                    env=scrubbed_env,
                    shell=False,
                    capture_output=True,
                    timeout=gate.timeout_seconds,
                    check=False,
                )
                stdout = completed.stdout or b""
                stderr = completed.stderr or b""
                exit_code = completed.returncode
            except subprocess.TimeoutExpired:
                stdout = b""
                stderr = f"gate {gate.name!r} timed out after {gate.timeout_seconds}s\n".encode()
                exit_code = 124
            finished_at = now()

            stdout_path = gates_dir / f"{index}-{gate.name}.stdout"
            stderr_path = gates_dir / f"{index}-{gate.name}.stderr"
            _write_atomic_bytes(stdout_path, stdout)
            _write_atomic_bytes(stderr_path, stderr)

            passed = exit_code == gate.expected_exit_code
            all_passed = all_passed and passed

            commands.append(
                CommandEvidence(
                    argv=tuple(argv),
                    exit_code=exit_code,
                    started_at=started_at,
                    finished_at=finished_at,
                    stdout_sha256=sha256_hex(stdout),
                    stderr_sha256=sha256_hex(stderr),
                    raw_stdout_path=f"{manifest.slice_id}/raw/gates/{index}-{gate.name}.stdout",
                    raw_stderr_path=f"{manifest.slice_id}/raw/gates/{index}-{gate.name}.stderr",
                )
            )

        return GateReport(
            manifest_sha256=sha256_hex(canonical_json_bytes(manifest)),
            passed=all_passed,
            commands=tuple(commands),
        )
