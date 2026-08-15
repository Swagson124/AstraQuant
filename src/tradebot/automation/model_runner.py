"""Bounded, customization-free Claude CLI execution."""

from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Literal

from pydantic import Field, ValidationError

from tradebot.automation.models import (
    ClaudeResult,
    ModelBudget,
    StrictModel,
    UsageRecord,
    canonical_json_bytes,
    sha256_hex,
)
from tradebot.automation.verification import scrub_broker_environment

_WORKER_SAFETY_FOOTER = """

## Non-negotiable worker authority boundary

- Do not run Git commands; the deterministic supervisor owns staging, commits, and pushes.
- Do not access brokers or trading APIs, and do not place paper or live orders.
- Do not read, print, or modify secrets or `.env`.
- Work only in the explicitly authorized paths and return the required structured result.
"""
_QUOTA_CODES = frozenset(
    {
        "rate_limit",
        "rate_limit_error",
        "quota_exceeded",
        "usage_limit",
        "usage_limit_error",
    }
)
_QUOTA_TEXT = re.compile(
    r"\b(?:rate[- _]?limit(?:ed| error)?|quota (?:exceeded|unavailable)|usage limit)\b",
    re.IGNORECASE,
)


class ModelRunnerError(Exception):
    """Base error for a bounded model invocation."""


class ModelQuotaError(ModelRunnerError):
    """The provider rejected a call because its usage quota is unavailable."""

    def __init__(self, message: str, *, retry_at: datetime | None = None) -> None:
        super().__init__(message)
        self.retry_at = retry_at


class ModelTurnLimitError(ModelRunnerError):
    """The child emitted more distinct assistant messages than authorized."""


class ModelResultError(ModelRunnerError):
    """The child failed or did not return one complete schema-valid result."""


class ModelEvidenceError(ModelRunnerError):
    """Persisted raw model-call evidence is missing, malformed, or tampered."""


class ModelCallEvidence(StrictModel):
    """Hashes and filenames binding one invocation's raw stdout and stderr."""

    schema_version: Literal[1] = 1
    raw_stdout_file: str = Field(min_length=1)
    raw_stderr_file: str = Field(min_length=1)
    stdout_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    stderr_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    return_code: int | None
    completed_at: datetime


def _evidence_paths(output_path: Path) -> tuple[Path, Path, Path]:
    stdout_path = output_path.with_name(f"{output_path.name}.stdout.jsonl")
    stderr_path = output_path.with_name(f"{output_path.name}.stderr.log")
    evidence_path = output_path.with_name(f"{output_path.name}.evidence.json")
    return stdout_path, stderr_path, evidence_path


def _exclusive_paths(paths: tuple[Path, ...]) -> None:
    for path in paths:
        if path.is_symlink() or path.exists():
            raise ModelResultError(f"refusing to overwrite existing model output: {path}")


def _write_exclusive(path: Path, content: bytes) -> None:
    try:
        with path.open("xb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
    except OSError as exc:
        raise ModelResultError(f"could not persist model output exclusively: {path}") from exc


def _parse_datetime(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC)


def _quota_details(event: dict[str, Any]) -> tuple[bool, datetime | None]:
    error = event.get("error")
    nested = error if isinstance(error, dict) else {}
    codes = (event.get("code"), event.get("subtype"), nested.get("code"))
    messages = (event.get("result"), event.get("message"), nested.get("message"))
    is_quota = any(
        isinstance(code, str) and code.casefold() in _QUOTA_CODES for code in codes
    ) or any(
        isinstance(message, str) and _QUOTA_TEXT.search(message) is not None for message in messages
    )
    retry_at = (
        _parse_datetime(nested.get("retry_at"))
        or _parse_datetime(nested.get("reset_at"))
        or _parse_datetime(event.get("retry_at"))
        or _parse_datetime(event.get("reset_at"))
    )
    return is_quota, retry_at


def _stderr_reports_quota(stderr: str) -> bool:
    return _QUOTA_TEXT.search(stderr) is not None


def _stop_process(process: Any) -> None:
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def _persist_evidence(
    *,
    output_path: Path,
    return_code: int | None,
    completed_at: datetime,
) -> ModelCallEvidence:
    stdout_path, stderr_path, evidence_path = _evidence_paths(output_path)
    evidence = ModelCallEvidence(
        raw_stdout_file=stdout_path.name,
        raw_stderr_file=stderr_path.name,
        stdout_sha256=sha256_hex(stdout_path.read_bytes()),
        stderr_sha256=sha256_hex(stderr_path.read_bytes()),
        return_code=return_code,
        completed_at=completed_at,
    )
    _write_exclusive(evidence_path, canonical_json_bytes(evidence))
    return evidence


def validate_model_evidence(output_path: Path) -> ModelCallEvidence:
    """Validate the canonical evidence record and both raw stream hashes."""
    stdout_path, stderr_path, evidence_path = _evidence_paths(output_path)
    try:
        evidence = ModelCallEvidence.model_validate_json(evidence_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ModelEvidenceError("model-call evidence is missing or malformed") from exc
    if evidence.raw_stdout_file != stdout_path.name or evidence.raw_stderr_file != stderr_path.name:
        raise ModelEvidenceError("model-call evidence names unexpected raw files")
    try:
        stdout_digest = sha256_hex(stdout_path.read_bytes())
        stderr_digest = sha256_hex(stderr_path.read_bytes())
    except OSError as exc:
        raise ModelEvidenceError("model-call raw evidence is missing") from exc
    if stdout_digest != evidence.stdout_sha256:
        raise ModelEvidenceError("model-call stdout evidence hash is invalid")
    if stderr_digest != evidence.stderr_sha256:
        raise ModelEvidenceError("model-call stderr evidence hash is invalid")
    return evidence


def _archive_prior_attempt(output_path: Path) -> None:
    """Preserve a complete failed-attempt transcript before a bounded retry."""
    stdout_path, stderr_path, evidence_path = _evidence_paths(output_path)
    paths = (stdout_path, stderr_path, evidence_path)
    if output_path.exists() or not any(path.exists() for path in paths):
        return
    if not all(path.is_file() and not path.is_symlink() for path in paths):
        raise ModelResultError("prior model attempt evidence is incomplete or unsafe")
    validate_model_evidence(output_path)
    attempts_root = output_path.parent / "attempts"
    attempts_root.mkdir(parents=True, exist_ok=True)
    attempt = 1
    while (attempts_root / f"{output_path.stem}-attempt-{attempt}").exists():
        attempt += 1
    destination = attempts_root / f"{output_path.stem}-attempt-{attempt}"
    destination.mkdir()
    try:
        for path in paths:
            os.replace(path, destination / path.name)
    except OSError as exc:
        raise ModelResultError("could not archive prior model attempt evidence") from exc
    validate_model_evidence(destination / output_path.name)


class ClaudeRunner:
    """Run one Claude worker with hard turn, cost, context, and environment bounds."""

    def __init__(
        self,
        executable: str = "claude",
        *,
        popen_factory: Callable[..., Any] = subprocess.Popen,
    ) -> None:
        self._executable = executable
        self._popen = popen_factory

    def run(
        self,
        *,
        cwd: Path | None = None,
        prompt_path: Path,
        schema_path: Path,
        output_path: Path,
        model: str,
        effort: Literal["medium", "high"],
        budget: ModelBudget,
    ) -> tuple[ClaudeResult, UsageRecord]:
        """Execute one worker and persist only a complete schema-valid result."""
        if effort not in ("medium", "high"):
            raise ModelResultError(f"unsupported Claude effort: {effort}")
        worker_cwd = cwd if cwd is not None else prompt_path.parent
        if worker_cwd.is_symlink() or not worker_cwd.is_dir():
            raise ModelResultError(f"worker cwd must be a real directory: {worker_cwd}")
        worker_cwd = worker_cwd.resolve()
        for label, path in (("prompt", prompt_path), ("schema", schema_path)):
            if path.is_symlink() or not path.is_file():
                raise ModelResultError(f"{label} path must be a regular file: {path}")
        try:
            prompt = prompt_path.read_text(encoding="utf-8")
            schema = json.loads(schema_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ModelResultError("prompt and schema must be readable UTF-8/JSON") from exc
        submitted_prompt = prompt + _WORKER_SAFETY_FOOTER
        if len(submitted_prompt.encode("utf-8")) > budget.max_context_bytes:
            raise ModelResultError("submitted worker prompt exceeds context byte budget")

        raw_stdout_path, raw_stderr_path, evidence_path = _evidence_paths(output_path)
        _archive_prior_attempt(output_path)
        _exclusive_paths((output_path, raw_stdout_path, raw_stderr_path, evidence_path))
        output_path.parent.mkdir(parents=True, exist_ok=True)

        mcp_descriptor, mcp_name = tempfile.mkstemp(
            dir=output_path.parent,
            prefix=".empty-mcp-",
            suffix=".json",
            text=True,
        )
        mcp_path = Path(mcp_name)
        try:
            with os.fdopen(mcp_descriptor, "w", encoding="utf-8", newline="\n") as stream:
                stream.write('{"mcpServers":{}}\n')
                stream.flush()
                os.fsync(stream.fileno())

            argv = [
                self._executable,
                "-p",
                "--model",
                model,
                "--effort",
                effort,
                "--permission-mode",
                "auto",
                "--safe-mode",
                "--strict-mcp-config",
                "--mcp-config",
                str(mcp_path),
                "--disable-slash-commands",
                "--no-chrome",
                "--tools",
                "Read,Edit,Write,Bash,Glob,Grep",
                "--output-format",
                "stream-json",
                "--verbose",
                "--json-schema",
                json.dumps(schema, sort_keys=True, separators=(",", ":")),
                "--no-session-persistence",
            ]
            if budget.max_budget_usd is not None:
                argv.extend(("--max-budget-usd", str(budget.max_budget_usd)))
            started_at = datetime.now(UTC)
            completed_at = started_at
            final_event: dict[str, Any] | None = None
            result_events = 0
            message_ids: set[str] = set()
            return_code: int | None = None
            process: Any | None = None
            invocation_error: ModelRunnerError | None = None

            try:
                child_env = scrub_broker_environment(os.environ)
                child_env["CONTEXT_PACKET_MODE"] = "1"
                with (
                    raw_stdout_path.open("x", encoding="utf-8", newline="\n") as raw_stdout,
                    raw_stderr_path.open("x", encoding="utf-8", newline="\n") as raw_stderr,
                ):
                    try:
                        process = self._popen(
                            argv,
                            cwd=worker_cwd,
                            shell=False,
                            text=True,
                            encoding="utf-8",
                            stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE,
                            stderr=raw_stderr,
                            env=child_env,
                            bufsize=1,
                        )
                        if process.stdin is None or process.stdout is None:
                            raise ModelResultError("Claude process did not expose required streams")
                        process.stdin.write(submitted_prompt)
                        process.stdin.close()
                        for line in process.stdout:
                            raw_stdout.write(line)
                            raw_stdout.flush()
                            try:
                                event = json.loads(line)
                            except json.JSONDecodeError as exc:
                                raise ModelResultError("malformed JSON in Claude stream") from exc
                            if not isinstance(event, dict):
                                raise ModelResultError("malformed event in Claude stream")
                            if event.get("type") == "assistant":
                                message = event.get("message")
                                message_id = (
                                    message.get("id") if isinstance(message, dict) else None
                                )
                                if not isinstance(message_id, str) or not message_id:
                                    raise ModelResultError(
                                        "assistant stream event is missing a message ID"
                                    )
                                message_ids.add(message_id)
                                if (
                                    budget.max_turns is not None
                                    and len(message_ids) > budget.max_turns
                                ):
                                    raise ModelTurnLimitError(
                                        f"Claude exceeded the {budget.max_turns}-turn limit"
                                    )
                            if event.get("type") == "result":
                                result_events += 1
                                final_event = event
                        return_code = process.wait()
                    except ModelRunnerError as exc:
                        invocation_error = exc
                    except (OSError, UnicodeError, ValueError) as exc:
                        invocation_error = ModelResultError("Claude launch or stream I/O failed")
                        invocation_error.__cause__ = exc
                    except Exception as exc:
                        invocation_error = ModelResultError("unexpected Claude process failure")
                        invocation_error.__cause__ = exc
                    finally:
                        if process is not None and process.returncode is None:
                            try:
                                _stop_process(process)
                                return_code = process.returncode
                            except (OSError, subprocess.SubprocessError) as exc:
                                invocation_error = ModelResultError(
                                    "Claude child could not be terminated and reaped"
                                )
                                invocation_error.__cause__ = exc
            finally:
                completed_at = datetime.now(UTC)
                if raw_stdout_path.exists() and raw_stderr_path.exists():
                    _persist_evidence(
                        output_path=output_path,
                        return_code=return_code,
                        completed_at=completed_at,
                    )

            if invocation_error is not None:
                raise invocation_error
            stderr_text = raw_stderr_path.read_text(encoding="utf-8")
            if final_event is None:
                if _stderr_reports_quota(stderr_text):
                    raise ModelQuotaError("Claude provider quota is unavailable")
                if return_code != 0:
                    raise ModelResultError(f"Claude process exited with status {return_code}")
                raise ModelResultError("Claude process exited without a result event")
            if result_events != 1:
                raise ModelResultError("Claude stream must contain exactly one result event")
            is_quota, retry_at = _quota_details(final_event)
            if final_event.get("is_error"):
                if is_quota:
                    raise ModelQuotaError(
                        "Claude provider quota is unavailable",
                        retry_at=retry_at,
                    )
                raise ModelResultError("Claude returned a non-quota error result")
            if return_code != 0:
                raise ModelResultError(f"Claude process exited with status {return_code}")

            structured = final_event.get("structured_output")
            if not isinstance(structured, dict):
                raise ModelResultError("Claude result is missing structured output")
            try:
                result = ClaudeResult.model_validate(structured)
                result_bytes = canonical_json_bytes(result)
                usage_payload = final_event.get("usage")
                usage = usage_payload if isinstance(usage_payload, dict) else {}
                reported_cost = (
                    Decimal(str(final_event["total_cost_usd"]))
                    if final_event.get("total_cost_usd") is not None
                    else None
                )
                if (
                    reported_cost is not None
                    and budget.max_budget_usd is not None
                    and reported_cost > budget.max_budget_usd
                ):
                    raise ModelResultError("reported Claude cost exceeds the authorized budget")
                usage_record = UsageRecord(
                    participant="claude",
                    model=model,
                    effort=effort,
                    turns=len(message_ids),
                    input_tokens=usage.get("input_tokens"),
                    output_tokens=usage.get("output_tokens"),
                    cache_read_tokens=usage.get(
                        "cache_read_input_tokens", usage.get("cache_read_tokens")
                    ),
                    cache_creation_tokens=usage.get(
                        "cache_creation_input_tokens",
                        usage.get("cache_creation_tokens"),
                    ),
                    cost_usd=reported_cost,
                    started_at=started_at,
                    completed_at=completed_at,
                    packet_sha256=sha256_hex(prompt.encode("utf-8")),
                    result_sha256=sha256_hex(result_bytes),
                )
            except (ValidationError, InvalidOperation, ValueError) as exc:
                raise ModelResultError(
                    "Claude structured result or usage failed validation"
                ) from exc

            _write_exclusive(output_path, result_bytes)
            validate_model_evidence(output_path)
            return result, usage_record
        finally:
            mcp_path.unlink(missing_ok=True)
