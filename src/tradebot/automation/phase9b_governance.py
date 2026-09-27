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

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    RootModel,
    StrictBool,
    ValidationError,
    field_validator,
)

from tradebot.automation.artifacts import _write_once
from tradebot.automation.models import ContextSource, GateSpec, SliceManifest, canonical_json_bytes

PLAN_PATH = "docs/superpowers/plans/2026-09-26-phase-9b-spy-redesign-validation-plan.md"
APPROVAL_PATH = Path("reports/phase9b/phase9b_plan_approval.json")
SPECIFICATION_COMMIT = "e5dfa8142e3bf2c5d4dec89bdd7002da910b186a"
_REPOSITORY = Path(__file__).resolve().parents[3]
_PLAN_PACKAGE_COMMIT = "d8de0f4d5701b891cc504fbfd81a70b5cdd978ec"
_GOVERNANCE_SOURCE_COMMIT = "ed08a0655779e7fa66630d6b8aba9760cdc1d63c"
_GOVERNANCE_SOURCE_PATH = "automation/manifests/phase-9b-implementation.json"
_GOVERNANCE_MODULE_PATH = "src/tradebot/automation/phase9b_governance.py"
_PYTEST_ENTRY = (
    "import sys; sys.path.insert(0, 'src'); import pytest; "
    "raise SystemExit(pytest.main(sys.argv[1:]))"
)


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


def _require_local_approval_path(
    path: Path, *, allow_missing: bool = False, suffix: str = ".json"
) -> None:
    if (
        str(path).startswith(("\\\\", "//"))
        or path.suffix != suffix
        or (path.drive and not path.is_absolute())
        or any(part.endswith((".", " ")) for part in path.parts if part != path.anchor)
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


def _implementation_task(task_id: int) -> int:
    if type(task_id) is not int or not 1 <= task_id <= 17:
        raise Phase9BGovernanceError("expected implementation task integer 1 through 17")
    return task_id


def _strict_governance_object(content: bytes) -> dict[str, Any]:
    try:
        payload = json.loads(
            content.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=_reject_number,
            parse_float=_reject_number,
        )
    except Phase9BGovernanceError:
        raise
    except (UnicodeError, ValueError):
        raise Phase9BGovernanceError("invalid governance JSON") from None
    if not isinstance(payload, dict):
        raise Phase9BGovernanceError("governance JSON must be an object")
    if content != canonical_json_bytes(RootModel[dict[str, Any]](payload)):
        raise Phase9BGovernanceError("governance JSON must be canonical")
    return payload


def _read_local_governance(path: Path, *, suffix: str = ".json") -> bytes:
    _require_local_approval_path(path, suffix=suffix)
    try:
        return path.read_bytes()
    except OSError as exc:
        raise Phase9BGovernanceError("could not read local governance source") from exc


def _verified_slice_sources() -> tuple[dict[str, Any], bytes, bytes]:
    content = _read_local_governance(_REPOSITORY / _GOVERNANCE_SOURCE_PATH)
    pinned = _git("show", f"{_GOVERNANCE_SOURCE_COMMIT}:{_GOVERNANCE_SOURCE_PATH}")
    if content != pinned:
        raise Phase9BGovernanceError("immutable governance source drift")
    source = _strict_governance_object(content)
    approval = load_verified_plan_approval(_REPOSITORY / APPROVAL_PATH, _PLAN_PACKAGE_COMMIT)
    if source["baseline_commit"] != approval.plan_package_commit:
        raise Phase9BGovernanceError("governance source baseline differs from approval")
    plan = _git("show", f"{approval.plan_package_commit}:{approval.plan_path}")
    if _read_local_governance(_REPOSITORY / PLAN_PATH, suffix=".md") != plan:
        raise Phase9BGovernanceError("approved plan checkout drift")
    return source, content, plan


def _task_contract(plan: bytes, task_id: int) -> tuple[str, tuple[str, ...], str, str]:
    text = plan.decode("utf-8")
    match = re.search(rf"^(### Task {task_id}: [^\n]+)\n(.*?)(?=^### Task |\Z)", text, re.M | re.S)
    if match is None:
        raise Phase9BGovernanceError("approved implementation task is absent")
    heading, section = match.groups()
    files = section.split("**Files:**", 1)[1].split("**Interfaces:**", 1)[0]
    paths = re.findall(r"^- (?:Create|Modify)[^`\n]*`([^`]+)`", files, re.M)
    if task_id == 17:
        paths.append(_GOVERNANCE_MODULE_PATH)
    # The binding immutability ruling supersedes Task 16/17 source-write entries.
    locked = {_GOVERNANCE_SOURCE_PATH, APPROVAL_PATH.as_posix()}
    allowed = tuple(path for path in paths if path not in locked)
    commands = re.findall(r"^Run: `(python (?:-O )?-m pytest [^`\n]+)`", section, re.M)
    normal = [command for command in commands if command.startswith("python -m pytest ")]
    optimized = [command for command in commands if command.startswith("python -O -m pytest ")]
    if not allowed or not normal:
        raise Phase9BGovernanceError("approved task lacks a closed scope or focused gate")
    return (
        heading,
        allowed,
        normal[-1],
        optimized[-1] if optimized else normal[-1].replace("python -m", "python -O -m", 1),
    )


def build_phase9b_slice_manifest(task_id: int) -> SliceManifest:
    """Derive one read-only, source-bound packet at the current Git predecessor.

    Identical immutable sources, task ID and predecessor produce identical bytes.
    Build immediately before a task, then freeze the returned bytes for review.
    Construction does not authorize execution, data access, or roadmap advancement.
    """
    task_id = _implementation_task(task_id)
    source, source_bytes, plan = _verified_slice_sources()
    baseline = _require_commit(_git("rev-parse", "HEAD").decode("ascii").strip())
    _git("merge-base", "--is-ancestor", _GOVERNANCE_SOURCE_COMMIT, baseline)
    heading, allowed, normal, optimized = _task_contract(plan, task_id)
    if not set(allowed) <= set(source["allowed_paths"]):
        raise Phase9BGovernanceError("task scope exceeds immutable governance source")
    for path in allowed:
        if path.endswith("/") or re.search(r"[?*\[\\]", path):
            raise Phase9BGovernanceError("task scope must contain literal closed paths")
        if any(
            path.startswith(forbidden) if forbidden.endswith("/") else path == forbidden
            for forbidden in source["forbidden_paths"]
        ):
            raise Phase9BGovernanceError("task scope crosses a forbidden source boundary")
    forbidden = sorted(
        (
            set(source["forbidden_paths"])
            | set(source["allowed_paths"])
            | set(source["artifact_paths"])
            | set(source["requirement_sources"])
            | {_GOVERNANCE_SOURCE_PATH, "src/tradebot/automation/models.py"}
        )
        - set(allowed)
    )
    python_paths = tuple(path for path in allowed if path.endswith(".py"))
    gates = (
        GateSpec(name="normal", argv=("python", "-c", _PYTEST_ENTRY, *normal.split()[3:])),
        GateSpec(
            name="optimized", argv=("python", "-O", "-c", _PYTEST_ENTRY, *optimized.split()[4:])
        ),
        GateSpec(name="ruff", argv=("python", "-m", "ruff", "check", *python_paths)),
        GateSpec(name="black", argv=("python", "-m", "black", "--check", *python_paths)),
        GateSpec(name="diff", argv=("git", "diff", "--check")),
    )
    slice_id = f"{source['slice_id']}-task-{task_id:02d}"
    payload = dict(source)
    payload.update(
        slice_id=slice_id,
        baseline_commit=baseline,
        objective=f"{heading.removeprefix('### ')}. {source['objective']}",
        allowed_paths=allowed,
        forbidden_paths=forbidden,
        artifact_paths=(
            f"reports/agent-loop/{slice_id}/cowork-audit.json",
            f"reports/agent-loop/{slice_id}/final-result.json",
        ),
        gates=gates,
        requirement_sources=(*source["requirement_sources"], _GOVERNANCE_SOURCE_PATH),
        context_sources=(
            ContextSource(
                path=PLAN_PATH,
                headings=("## Global Constraints", heading),
                max_bytes=source["implementation_budget"]["max_context_bytes"],
            ),
        ),
        invariants=(
            *source["invariants"],
            f"Immutable governance source: {_GOVERNANCE_SOURCE_COMMIT}:{_GOVERNANCE_SOURCE_PATH}; "
            f"sha256={hashlib.sha256(source_bytes).hexdigest()}; bytes={len(source_bytes)}.",
            f"Approved plan package: {_PLAN_PACKAGE_COMMIT}; "
            f"sha256={hashlib.sha256(plan).hexdigest()}; bytes={len(plan)}.",
            f"Task predecessor: {baseline}; regenerate and review packets after HEAD changes.",
            "Task 17 precedes Tasks 1-16 in numeric order; Tasks 18-26 require their separate "
            "authority and review boundaries. Packet construction grants no execution authority.",
            "Rich governance and approval sources are immutable. Generic supervisor outputs "
            "are task-local only and cannot substitute for Phase 9B authority or evidence "
            "artifacts.",
            "Use an isolated worktree and CONTEXT_PACKET_MODE=1; Claude Sonnet High performs "
            "task-local TDD and self-review, followed by independent exact-candidate Codex review. "
            "Run focused normal/optimized tests, scoped style and diff gates before integration. "
            "Shared-engine, risk, execution, calendar or artifact-schema defects require "
            "adjudication.",
        ),
        reviewer_criteria=(
            *source["reviewer_criteria"],
            "Only the deterministic adapted packet is submitted to generic SliceManifest; "
            "verify source equivalence with load_verified_phase9b_slice_manifest before dispatch.",
        ),
    )
    packet = SliceManifest.model_validate(payload)
    if _git("rev-parse", "HEAD").decode("ascii").strip() != baseline:
        raise Phase9BGovernanceError("task predecessor changed during packet construction")
    return packet


def load_verified_phase9b_slice_manifest(path: Path, task_id: int) -> SliceManifest:
    """Reject even schema-valid packets unless they equal the current source derivation."""
    _implementation_task(task_id)
    content = _read_local_governance(path)
    payload = _strict_governance_object(content)
    try:
        packet = SliceManifest.model_validate(payload)
    except (ValueError, ValidationError):
        raise Phase9BGovernanceError("invalid generic Phase 9B slice manifest") from None
    expected = build_phase9b_slice_manifest(task_id)
    if content != canonical_json_bytes(expected):
        raise Phase9BGovernanceError("slice packet differs from deterministic source derivation")
    return packet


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
