"""Canonical structured artifacts for audit, usage, and human handoffs."""

from __future__ import annotations

import os
import re
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ValidationError

from tradebot.automation.models import (
    CoworkAuditBundle,
    FinalResult,
    HumanRequest,
    UsageRecord,
    canonical_json_bytes,
)

_SLICE_ID = re.compile(r"^[a-z0-9][a-z0-9-]*$")
_SENSITIVE_VALUE = re.compile(
    r"(?:"
    r"\b(?:APCA_API_KEY_ID|APCA_API_SECRET_KEY|ALPACA_API_KEY|"
    r"ALPACA_SECRET_KEY)\s*[:=]\s*\S+"
    r"|\bBearer\s+[A-Za-z0-9._~+/=-]{8,}"
    r"|\b(?:password|api[_ -]?key|secret[_ -]?key|access[_ -]?token)"
    r"\s*[:=]\s*\S{6,}"
    r"|\binternal chain of thought\b"
    r"|\braw std(?:out|err)\s*:"
    r")",
    re.IGNORECASE,
)
_SENSITIVE_KEYS = frozenset(
    {"secret", "password", "token", "api_key", "alpaca_key", "raw_reasoning"}
)
_MAX_ARTIFACT_BYTES = 98_304
_MAX_TEXT_BYTES = 4_096
_MAX_PHONE_FIELD_CHARS = 480


class ArtifactError(Exception):
    """Base error for structured automation artifact persistence."""


class ArtifactConflictError(ArtifactError):
    """An immutable artifact path already contains different bytes."""


class ArtifactContentError(ArtifactError):
    """Structured artifact content is unsafe, unbounded, or internally inconsistent."""


def _walk(value: Any) -> Iterator[tuple[str | None, Any]]:
    if isinstance(value, dict):
        for key, child in value.items():
            yield key, child
            yield from _walk(child)
    elif isinstance(value, (list, tuple)):
        for child in value:
            yield None, child
            yield from _walk(child)


def _validate_bounded_safe_content(model: BaseModel) -> None:
    content = canonical_json_bytes(model)
    if len(content) > _MAX_ARTIFACT_BYTES:
        raise ArtifactContentError(f"structured artifact exceeds {_MAX_ARTIFACT_BYTES} bytes")
    for key, value in _walk(model.model_dump(mode="json")):
        if key is not None and key.casefold() in _SENSITIVE_KEYS:
            raise ArtifactContentError(f"structured artifact contains unsafe field {key!r}")
        if isinstance(value, str):
            if len(value.encode("utf-8")) > _MAX_TEXT_BYTES:
                raise ArtifactContentError("structured artifact contains unbounded text")
            if _SENSITIVE_VALUE.search(value) is not None:
                raise ArtifactContentError(
                    "structured artifact contains secret or raw-reasoning/output content"
                )


def _validate_slice_id(slice_id: str) -> None:
    if _SLICE_ID.fullmatch(slice_id) is None:
        raise ArtifactError(f"invalid slice ID: {slice_id!r}")


def _safe_path(repo: Path, relative_parts: tuple[str, ...]) -> Path:
    root = repo.resolve(strict=True)
    current = root
    for part in relative_parts:
        current /= part
        if current.is_symlink():
            raise ArtifactError(f"artifact path contains a symlink: {current}")
    if current.exists() and not current.resolve(strict=True).is_relative_to(root):
        raise ArtifactError("artifact path escapes the repository")
    return current


def _write_once(path: Path, model: BaseModel) -> Path:
    _validate_bounded_safe_content(model)
    content = canonical_json_bytes(model)
    if path.is_symlink():
        raise ArtifactError(f"artifact path is a symlink: {path}")
    if path.exists():
        if not path.is_file() or path.read_bytes() != content:
            raise ArtifactConflictError(
                f"refusing to overwrite different structured artifact: {path}"
            )
        return path
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, path)
    except FileExistsError:
        if path.is_symlink() or not path.is_file() or path.read_bytes() != content:
            raise ArtifactConflictError(
                f"refusing to overwrite different structured artifact: {path}"
            ) from None
    except OSError as exc:
        raise ArtifactError(f"could not atomically publish structured artifact: {path}") from exc
    finally:
        temporary.unlink(missing_ok=True)
    return path


@contextmanager
def _exclusive_lock(path: Path, *, timeout_seconds: float = 5.0) -> Iterator[None]:
    if path.is_symlink():
        raise ArtifactError(f"artifact lock path is a symlink: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    stream = path.open("a+b")
    stream.seek(0, os.SEEK_END)
    if stream.tell() == 0:
        stream.write(b"\0")
        stream.flush()
        os.fsync(stream.fileno())
    deadline = time.monotonic() + timeout_seconds
    acquired = False
    while not acquired:
        try:
            stream.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            acquired = True
        except OSError:
            if time.monotonic() >= deadline:
                stream.close()
                raise ArtifactError(f"timed out waiting for artifact lock: {path}") from None
            time.sleep(0.01)
    try:
        yield
    finally:
        stream.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
        stream.close()


def _replace_atomically(path: Path, content: bytes) -> None:
    descriptor, name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except OSError as exc:
        raise ArtifactError(f"could not atomically replace artifact: {path}") from exc
    finally:
        temporary.unlink(missing_ok=True)


def write_cowork_audit_bundle(repo: Path, bundle: CoworkAuditBundle) -> Path:
    """Write one immutable, tracked Cowork audit bundle."""
    _validate_slice_id(bundle.slice_id)
    if bundle.gate_report.manifest_sha256 != bundle.manifest_sha256:
        raise ArtifactContentError("Cowork bundle and gate report must bind the same manifest hash")
    path = _safe_path(
        repo,
        ("reports", "agent-loop", bundle.slice_id, "cowork-audit.json"),
    )
    return _write_once(path, bundle)


def write_final_result(repo: Path, result: FinalResult) -> Path:
    """Write one immutable, tracked terminal slice result."""
    _validate_slice_id(result.slice_id)
    path = _safe_path(
        repo,
        ("reports", "agent-loop", result.slice_id, "final-result.json"),
    )
    return _write_once(path, result)


def append_usage_record(repo: Path, slice_id: str, usage: UsageRecord) -> Path:
    """Append a canonical usage record once, treating exact replay as a no-op."""
    _validate_slice_id(slice_id)
    _validate_bounded_safe_content(usage)
    relative_parts = (".agent-loop", slice_id, "usage.jsonl")
    path = _safe_path(repo, relative_parts)
    line = canonical_json_bytes(usage)
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.parent / ".usage.lock"
    with _exclusive_lock(lock_path):
        path = _safe_path(repo, relative_parts)
        existing_bytes = b""
        if path.exists():
            if not path.is_file():
                raise ArtifactError(f"usage artifact is not a regular file: {path}")
            existing_bytes = path.read_bytes()
            for existing_line in existing_bytes.splitlines():
                try:
                    UsageRecord.model_validate_json(existing_line)
                except ValidationError as exc:
                    raise ArtifactContentError(
                        "usage artifact contains a malformed existing record"
                    ) from exc
            if line in existing_bytes.splitlines(keepends=True):
                return path
        _replace_atomically(path, existing_bytes + line)
    return path


def _phone_field(name: str, value: str, *, max_chars: int) -> str:
    stripped = value.strip()
    if not stripped:
        raise ArtifactContentError(f"human request {name} must contain meaningful text")
    if len(stripped) > max_chars:
        raise ArtifactContentError(f"human request {name} is too long for a phone handoff")
    if _SENSITIVE_VALUE.search(stripped) is not None:
        raise ArtifactContentError(f"human request {name} contains unsafe content")
    return stripped


def _validate_human_request(request: HumanRequest) -> None:
    for name in (
        "blocker",
        "recommendation",
        "alternative",
        "recommendation_risk",
        "alternative_risk",
    ):
        canonical = _phone_field(
            name,
            getattr(request, name),
            max_chars=_MAX_PHONE_FIELD_CHARS,
        )
        if canonical != getattr(request, name):
            raise ArtifactContentError(f"human request {name} contains noncanonical whitespace")
    canonical_target = _phone_field("target", request.target, max_chars=160)
    if canonical_target != request.target:
        raise ArtifactContentError("human request target contains noncanonical whitespace")
    if len(request.accepted_responses) != 2:
        raise ArtifactContentError("human request must have exactly two accepted responses")
    approve = _phone_field("approve_response", request.accepted_responses[0], max_chars=180)
    disapprove = _phone_field("disapprove_response", request.accepted_responses[1], max_chars=180)
    if approve != request.accepted_responses[0] or disapprove != request.accepted_responses[1]:
        raise ArtifactContentError(
            "human request accepted response contains noncanonical whitespace"
        )
    if not approve.casefold().startswith("approve "):
        raise ArtifactContentError("approve response must start with 'approve '")
    if not disapprove.casefold().startswith("disapprove "):
        raise ArtifactContentError("disapprove response must start with 'disapprove '")


def build_human_request(
    *,
    blocker: str,
    recommendation: str,
    alternative: str,
    recommendation_risk: str,
    alternative_risk: str,
    target: str,
    approve_response: str,
    disapprove_response: str,
) -> HumanRequest:
    """Build one complete phone-friendly human request with exact responses."""
    request = HumanRequest(
        blocker=_phone_field("blocker", blocker, max_chars=_MAX_PHONE_FIELD_CHARS),
        recommendation=_phone_field(
            "recommendation",
            recommendation,
            max_chars=_MAX_PHONE_FIELD_CHARS,
        ),
        alternative=_phone_field(
            "alternative",
            alternative,
            max_chars=_MAX_PHONE_FIELD_CHARS,
        ),
        recommendation_risk=_phone_field(
            "recommendation_risk",
            recommendation_risk,
            max_chars=_MAX_PHONE_FIELD_CHARS,
        ),
        alternative_risk=_phone_field(
            "alternative_risk",
            alternative_risk,
            max_chars=_MAX_PHONE_FIELD_CHARS,
        ),
        target=_phone_field("target", target, max_chars=160),
        accepted_responses=(
            _phone_field("approve_response", approve_response, max_chars=180),
            _phone_field(
                "disapprove_response",
                disapprove_response,
                max_chars=180,
            ),
        ),
    )
    _validate_human_request(request)
    return request


def write_human_request(
    repo: Path,
    slice_id: str,
    request: HumanRequest,
) -> Path:
    """Write the one canonical local NEEDS_HUMAN request for a slice."""
    _validate_slice_id(slice_id)
    _validate_human_request(request)
    path = _safe_path(repo, (".agent-loop", slice_id, "human-request.json"))
    return _write_once(path, request)
