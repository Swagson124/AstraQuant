"""Post-approval governance bootstrap, independent of Phase 9B research identities."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import stat
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictBool, ValidationError, field_validator

from tradebot.automation.artifacts import _write_once
from tradebot.automation.models import canonical_json_bytes

PLAN_PATH = "docs/superpowers/plans/2026-09-26-phase-9b-spy-redesign-validation-plan.md"
APPROVAL_PATH = Path("reports/phase9b/phase9b_plan_approval.json")
SPECIFICATION_COMMIT = "e5dfa8142e3bf2c5d4dec89bdd7002da910b186a"
_REPOSITORY = Path(__file__).resolve().parents[3]


class Phase9BGovernanceError(ValueError):
    """Approval input, committed bindings, or canonical record failed verification."""


def _require_commit(value: str) -> str:
    if type(value) is not str or re.fullmatch(r"[0-9a-f]{40}", value) is None:
        raise Phase9BGovernanceError("expected a full lowercase 40-character Git commit")
    return value


class Phase9BPlanApproval(BaseModel):
    """Immutable predecessor-only approval granting implementation and nothing else."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    schema_version: int = Field(strict=True, ge=1, le=1)
    plan_package_commit: str
    plan_path: Literal["docs/superpowers/plans/2026-09-26-phase-9b-spy-redesign-validation-plan.md"]
    plan_sha256: str = Field(pattern=r"^[0-9a-f]{64}$", min_length=64, max_length=64)
    plan_bytes: int = Field(strict=True, gt=0)
    specification_commit: Literal["e5dfa8142e3bf2c5d4dec89bdd7002da910b186a"]
    user_reply_verbatim: Literal["yes"]
    implementation_authorized: StrictBool
    data_access_authorized: StrictBool
    gate_a_authorized: StrictBool
    paper_authorized: StrictBool
    live_authorized: StrictBool

    @field_validator("plan_package_commit")
    @classmethod
    def _validate_commit(cls, value: str) -> str:
        return _require_commit(value)

    @field_validator("implementation_authorized")
    @classmethod
    def _implementation_only(cls, value: bool) -> bool:
        if value is not True:
            raise ValueError("implementation must be authorized")
        return value

    @field_validator(
        "data_access_authorized", "gate_a_authorized", "paper_authorized", "live_authorized"
    )
    @classmethod
    def _withheld_authority(cls, value: bool) -> bool:
        if value is not False:
            raise ValueError("data, Gate A, paper and live authority must remain false")
        return value


def record_phase9b_plan_approval(
    *,
    plan_package_commit: str,
    human_response: str | None,
    git_show: Callable[[str, str], bytes],
    write_once: Callable[[Path, bytes], None],
) -> Phase9BPlanApproval:
    """Validate the externally received response before any callback or artifact write."""
    if type(human_response) is not str or human_response != "yes":
        raise Phase9BGovernanceError("exact human plan approval response must be yes")
    commit = _require_commit(plan_package_commit)
    plan_blob = git_show(commit, PLAN_PATH)
    if type(plan_blob) is not bytes or not plan_blob:
        raise Phase9BGovernanceError("committed plan must contain nonempty bytes")
    approval = Phase9BPlanApproval(
        schema_version=1,
        plan_package_commit=commit,
        plan_path=PLAN_PATH,
        plan_sha256=hashlib.sha256(plan_blob).hexdigest(),
        plan_bytes=len(plan_blob),
        specification_commit=SPECIFICATION_COMMIT,
        user_reply_verbatim=human_response,
        implementation_authorized=True,
        data_access_authorized=False,
        gate_a_authorized=False,
        paper_authorized=False,
        live_authorized=False,
    )
    write_once(APPROVAL_PATH, canonical_json_bytes(approval))
    return approval


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise Phase9BGovernanceError("duplicate JSON object key")
        result[key] = value
    return result


def _reject_number(value: str) -> Any:
    raise Phase9BGovernanceError("nonfinite or noninteger JSON number")


def _parse_approval(content: bytes) -> Phase9BPlanApproval:
    try:
        payload = json.loads(
            content.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=_reject_number,
            parse_float=_reject_number,
        )
        approval = Phase9BPlanApproval.model_validate(payload)
    except Phase9BGovernanceError:
        raise
    except (UnicodeError, ValueError, ValidationError):
        raise Phase9BGovernanceError("invalid plan approval JSON or schema") from None
    if content != canonical_json_bytes(approval):
        raise Phase9BGovernanceError("plan approval bytes must be canonical JSON")
    return approval


def _git(*args: str) -> bytes:
    try:
        return subprocess.run(
            ["git", "--no-replace-objects", *args],
            cwd=_REPOSITORY,
            check=True,
            capture_output=True,
            timeout=30,
        ).stdout
    except (OSError, subprocess.SubprocessError) as exc:
        raise Phase9BGovernanceError("could not verify committed plan package") from exc


def _git_show_committed_blob(commit: str, path: str) -> bytes:
    _require_commit(commit)
    if path != PLAN_PATH:
        raise Phase9BGovernanceError("unexpected committed plan path")
    if _git("cat-file", "-t", commit).strip() != b"commit":
        raise Phase9BGovernanceError("plan package must be a commit")
    if _git("ls-tree", "--name-only", commit, "--", APPROVAL_PATH.as_posix()):
        raise Phase9BGovernanceError("approval must not exist in its predecessor package")
    _git("merge-base", "--is-ancestor", SPECIFICATION_COMMIT, commit)
    return _git("show", f"{commit}:{path}")


def _require_local_approval_path(path: Path, *, allow_missing: bool = False) -> None:
    if (
        str(path).startswith(("\\\\", "//"))
        or path.suffix != ".json"
        or (path.drive and not path.is_absolute())
        or any(part.casefold() in {"..", ".env", "data"} for part in path.parts)
        or any(":" in part for part in path.parts if part != path.anchor)
    ):
        raise Phase9BGovernanceError("approval path must be a local JSON file without traversal")
    absolute = path.absolute()
    try:
        for component in (*reversed(absolute.parents), absolute):
            try:
                metadata = component.lstat()
            except FileNotFoundError:
                if allow_missing:
                    continue
                raise
            if stat.S_ISLNK(metadata.st_mode) or getattr(metadata, "st_file_attributes", 0) & 0x400:
                raise Phase9BGovernanceError("approval path contains a symlink or reparse point")
    except OSError as exc:
        raise Phase9BGovernanceError("could not inspect local approval path") from exc


def load_verified_plan_approval(path: Path, expected_package_commit: str) -> Phase9BPlanApproval:
    """Strictly verify canonical approval and committed predecessor plan bindings."""
    expected = _require_commit(expected_package_commit)
    _require_local_approval_path(path)
    try:
        content = path.read_bytes()
    except OSError as exc:
        raise Phase9BGovernanceError("could not read plan approval") from exc
    approval = _parse_approval(content)
    if approval.plan_package_commit != expected:
        raise Phase9BGovernanceError("plan approval package differs from expected commit")
    plan_blob = _git_show_committed_blob(expected, approval.plan_path)
    if (
        len(plan_blob) != approval.plan_bytes
        or hashlib.sha256(plan_blob).hexdigest() != approval.plan_sha256
    ):
        raise Phase9BGovernanceError("committed plan hash or byte length differs from approval")
    return approval


def _persist_approval(path: Path, content: bytes) -> None:
    if path != APPROVAL_PATH:
        raise Phase9BGovernanceError("unexpected approval output path")
    _require_local_approval_path(_REPOSITORY / path, allow_missing=True)
    _write_once(_REPOSITORY / path, _parse_approval(content))


def main() -> None:
    """Record an explicit command-line response using existing immutable persistence."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan_package_commit")
    parser.add_argument("human_response", nargs="?")
    arguments = parser.parse_args()
    record_phase9b_plan_approval(
        plan_package_commit=arguments.plan_package_commit,
        human_response=arguments.human_response,
        git_show=_git_show_committed_blob,
        write_once=_persist_approval,
    )
    load_verified_plan_approval(_REPOSITORY / APPROVAL_PATH, arguments.plan_package_commit)


if __name__ == "__main__":
    main()
