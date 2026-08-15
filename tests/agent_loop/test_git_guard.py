from __future__ import annotations

import hashlib
import inspect
import subprocess
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.automation import git_guard as git_guard_module
from tradebot.automation.git_guard import (
    AdoptedChangeMismatchError,
    CommitEligibilityError,
    GitGuard,
    GitOperationError,
    PreservedChangeMismatchError,
    UnexpectedWorktreeChangeError,
)
from tradebot.automation.models import (
    GateReport,
    ReviewDecision,
    ReviewVerdict,
    SliceManifest,
    canonical_json_bytes,
    sha256_hex,
)

from .factories import valid_manifest_dict


def _git(cwd: Path, *args: str) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        ["git", *args], cwd=cwd, text=True, capture_output=True, check=False, shell=False
    )
    assert result.returncode == 0, f"git {args} failed: {result.stderr}"
    return result


def _init_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    _git(path, "init", "-b", "master")
    _git(path, "config", "user.email", "test@example.com")
    _git(path, "config", "user.name", "Test")
    return path


def _write(path: Path, relative: str, content: str) -> Path:
    target = path / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    # write_bytes (not write_text) so Windows never translates "\n" to "\r\n" --
    # tests hash this exact content with _sha256_text and must match on disk.
    target.write_bytes(content.encode("utf-8"))
    return target


def _commit_all(repo: Path, message: str) -> str:
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", message)
    return _head(repo)


def _head(repo: Path) -> str:
    return _git(repo, "rev-parse", "HEAD").stdout.strip()


def _sha256_text(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    repo_dir = _init_repo(tmp_path / "repo")
    _write(repo_dir, "PROJECT.md", "baseline\n")
    _write(repo_dir, "src/allowed.py", "x = 1\n")
    _commit_all(repo_dir, "baseline")
    return repo_dir


def _manifest(
    *,
    allowed_paths: list[str],
    forbidden_paths: list[str] | None = None,
    artifact_paths: list[str] | None = None,
    adopted_changes: list[dict[str, str]] | None = None,
    preserved_changes: list[dict[str, str]] | None = None,
    baseline_commit: str,
    candidate_commit: str | None = None,
    slice_id: str = "guard-slice",
) -> SliceManifest:
    raw = valid_manifest_dict()
    raw["slice_id"] = slice_id
    raw["baseline_commit"] = baseline_commit
    raw["candidate_commit"] = candidate_commit
    raw["allowed_paths"] = allowed_paths
    raw["forbidden_paths"] = forbidden_paths or [".env"]
    raw["artifact_paths"] = [
        f"reports/agent-loop/{slice_id}/cowork-audit.json",
        f"reports/agent-loop/{slice_id}/final-result.json",
    ]
    if artifact_paths is not None:
        raw["artifact_paths"] = artifact_paths
    raw["adopted_changes"] = adopted_changes or []
    raw["preserved_changes"] = preserved_changes or []
    return SliceManifest.model_validate(raw)


def _approved_review(digest: str) -> ReviewVerdict:
    return ReviewVerdict(decision=ReviewDecision.APPROVE, candidate_digest=digest, findings=())


def _eligible_guard(
    repo: Path, manifest: SliceManifest, expected_changed: tuple[str, ...]
) -> GitGuard:
    """Build a GitGuard that has passed a real worktree-candidate eligibility check.

    Used by the F4 stage_exact()/commit() lifecycle tests, which require a
    prior successful assert_commit_eligible() call before staging is ever
    permitted.
    """
    guard = GitGuard(repo)
    changed = guard.assert_candidate_scope(
        manifest, baseline=manifest.baseline_commit, candidate=None
    )
    assert changed == expected_changed
    digest = guard._compute_candidate_digest(
        baseline=manifest.baseline_commit, candidate=None, changed_paths=changed
    )
    gate_report = GateReport(
        manifest_sha256=sha256_hex(canonical_json_bytes(manifest)), passed=True, commands=()
    )
    guard.assert_commit_eligible(manifest, gate_report, _approved_review(digest))
    return guard


# ---------------------------------------------------------------------------
# snapshot() / assert_candidate_scope(): worktree-candidate mode
# ---------------------------------------------------------------------------


def test_assert_candidate_scope_returns_exact_allowed_paths(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    guard = GitGuard(repo)
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    changed = guard.assert_candidate_scope(
        manifest, baseline=manifest.baseline_commit, candidate=None
    )
    assert changed == ("src/allowed.py",)


def test_snapshot_ignores_only_exact_declared_runtime_artifact(repo: Path) -> None:
    artifact = "reports/agent-loop/guard-slice/cowork-audit.json"
    _write(repo, artifact, "{}\n")
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        artifact_paths=[
            artifact,
            "reports/agent-loop/guard-slice/final-result.json",
        ],
        baseline_commit=_head(repo),
    )

    snapshot = GitGuard(repo).snapshot(manifest)

    assert snapshot.candidate_paths == ()


def test_snapshot_does_not_hide_undeclared_sibling_of_runtime_artifact(repo: Path) -> None:
    artifact = "reports/agent-loop/guard-slice/cowork-audit.json"
    _write(repo, artifact, "{}\n")
    _write(repo, "reports/agent-loop/guard-slice/unexpected.json", "{}\n")
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        artifact_paths=[
            artifact,
            "reports/agent-loop/guard-slice/final-result.json",
        ],
        baseline_commit=_head(repo),
    )

    with pytest.raises(UnexpectedWorktreeChangeError, match="unexpected.json"):
        GitGuard(repo).assert_candidate_scope(
            manifest, baseline=manifest.baseline_commit, candidate=_head(repo)
        )


def test_worktree_remediation_binds_committed_candidate_and_stages_only_new_edits(
    repo: Path,
) -> None:
    baseline = _head(repo)
    _write(repo, "PROJECT.md", "candidate milestone\n")
    candidate = _commit_all(repo, "candidate")
    _write(repo, "src/allowed.py", "x = 2\n")
    manifest = _manifest(
        allowed_paths=["PROJECT.md", "src/allowed.py"],
        baseline_commit=baseline,
        candidate_commit=candidate,
    )
    guard = GitGuard(repo)

    paths, digest = guard.candidate_digest(manifest, worktree=True)
    gate_report = GateReport(
        manifest_sha256=sha256_hex(canonical_json_bytes(manifest)),
        passed=True,
        commands=(),
    )
    guard.assert_commit_eligible(manifest, gate_report, _approved_review(digest), worktree=True)
    guard.stage_exact(("src/allowed.py",))
    remediated = guard.commit("fix: remediate candidate", candidate)

    assert paths == ("PROJECT.md", "src/allowed.py")
    assert remediated == _head(repo)


def test_committed_candidate_scope_requires_candidate_to_be_current_head(repo: Path) -> None:
    baseline = _head(repo)
    _write(repo, "src/allowed.py", "x = 2\n")
    candidate = _commit_all(repo, "candidate")
    _git(repo, "switch", "--detach", baseline)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        baseline_commit=baseline,
        candidate_commit=candidate,
    )

    with pytest.raises(UnexpectedWorktreeChangeError, match="current clean HEAD"):
        GitGuard(repo).candidate_digest(manifest)


def test_assert_candidate_scope_rejects_unexpected_path(repo: Path) -> None:
    _write(repo, "src/unexpected.py", "y = 1\n")
    guard = GitGuard(repo)
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    with pytest.raises(UnexpectedWorktreeChangeError):
        guard.assert_candidate_scope(manifest, baseline=manifest.baseline_commit, candidate=None)


def test_assert_candidate_scope_rejects_forbidden_prefix_even_if_allowed(repo: Path) -> None:
    _write(repo, "config/settings.yaml", "risk: 1\n")
    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py", "config/settings.yaml"],
        forbidden_paths=["config/"],
        baseline_commit=_head(repo),
    )
    with pytest.raises(UnexpectedWorktreeChangeError):
        guard.assert_candidate_scope(manifest, baseline=manifest.baseline_commit, candidate=None)


def test_assert_candidate_scope_rejects_adopted_change_hash_mismatch(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        adopted_changes=[{"path": "src/allowed.py", "sha256": "a" * 64}],
        baseline_commit=_head(repo),
    )
    with pytest.raises(AdoptedChangeMismatchError):
        guard.assert_candidate_scope(manifest, baseline=manifest.baseline_commit, candidate=None)


def test_assert_candidate_scope_accepts_adopted_change_with_correct_hash(repo: Path) -> None:
    new_content = "x = 2\n"
    _write(repo, "src/allowed.py", new_content)
    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        adopted_changes=[{"path": "src/allowed.py", "sha256": _sha256_text(new_content)}],
        baseline_commit=_head(repo),
    )
    changed = guard.assert_candidate_scope(
        manifest, baseline=manifest.baseline_commit, candidate=None
    )
    assert changed == ("src/allowed.py",)


def test_assert_candidate_scope_rejects_adopted_change_missing_from_worktree_status(
    repo: Path,
) -> None:
    # F6 regression: src/allowed.py is unmodified relative to HEAD, so it
    # produces no `git status` entry at all. A declared adopted change must
    # not be silently accepted just because nothing looks wrong.
    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        adopted_changes=[{"path": "src/allowed.py", "sha256": "a" * 64}],
        baseline_commit=_head(repo),
    )
    with pytest.raises(AdoptedChangeMismatchError):
        guard.assert_candidate_scope(manifest, baseline=manifest.baseline_commit, candidate=None)


# ---------------------------------------------------------------------------
# preserved_changes fail-closed matrix
# ---------------------------------------------------------------------------


def test_preserved_path_excluded_from_candidate_changed_set(repo: Path) -> None:
    preserved_content = "# agent instructions\n"
    _write(repo, "AGENTS.md", preserved_content)
    _write(repo, "src/allowed.py", "x = 2\n")
    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        preserved_changes=[{"path": "AGENTS.md", "sha256": _sha256_text(preserved_content)}],
        baseline_commit=_head(repo),
    )
    changed = guard.assert_candidate_scope(
        manifest, baseline=manifest.baseline_commit, candidate=None
    )
    assert changed == ("src/allowed.py",)


def test_preserved_missing_path_fails_closed(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        preserved_changes=[{"path": "AGENTS.md", "sha256": "a" * 64}],
        baseline_commit=_head(repo),
    )
    with pytest.raises(PreservedChangeMismatchError):
        guard.assert_candidate_scope(manifest, baseline=manifest.baseline_commit, candidate=None)


def test_preserved_staged_path_fails_closed(repo: Path) -> None:
    preserved_content = "# agent instructions\n"
    _write(repo, "AGENTS.md", preserved_content)
    _git(repo, "add", "AGENTS.md")
    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        preserved_changes=[{"path": "AGENTS.md", "sha256": _sha256_text(preserved_content)}],
        baseline_commit=_head(repo),
    )
    with pytest.raises(PreservedChangeMismatchError):
        guard.assert_candidate_scope(manifest, baseline=manifest.baseline_commit, candidate=None)


def test_preserved_tracked_modified_path_fails_closed(repo: Path) -> None:
    # PROJECT.md is already tracked and committed by the `repo` fixture's
    # baseline commit, so modifying it produces a tracked ("M ") entry, not
    # an untracked ("??") one.
    _write(repo, "PROJECT.md", "modified\n")
    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        preserved_changes=[{"path": "PROJECT.md", "sha256": _sha256_text("modified\n")}],
        baseline_commit=_head(repo),
    )
    with pytest.raises(PreservedChangeMismatchError):
        guard.assert_candidate_scope(manifest, baseline=manifest.baseline_commit, candidate=None)


def test_preserved_non_regular_path_fails_closed(repo: Path) -> None:
    directory = repo / "AGENTS.md"
    directory.mkdir()
    (directory / "inner.txt").write_text("x", encoding="utf-8")
    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        preserved_changes=[{"path": "AGENTS.md", "sha256": "a" * 64}],
        baseline_commit=_head(repo),
    )
    with pytest.raises(PreservedChangeMismatchError):
        guard.assert_candidate_scope(manifest, baseline=manifest.baseline_commit, candidate=None)


def test_preserved_hash_drift_fails_closed(repo: Path) -> None:
    _write(repo, "AGENTS.md", "original\n")
    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        preserved_changes=[{"path": "AGENTS.md", "sha256": _sha256_text("different\n")}],
        baseline_commit=_head(repo),
    )
    with pytest.raises(PreservedChangeMismatchError):
        guard.assert_candidate_scope(manifest, baseline=manifest.baseline_commit, candidate=None)


def test_preserved_path_never_staged_by_stage_exact(repo: Path) -> None:
    preserved_content = "# agent instructions\n"
    _write(repo, "AGENTS.md", preserved_content)
    _write(repo, "src/allowed.py", "x = 2\n")
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        preserved_changes=[{"path": "AGENTS.md", "sha256": _sha256_text(preserved_content)}],
        baseline_commit=_head(repo),
    )
    guard = _eligible_guard(repo, manifest, ("src/allowed.py",))
    guard.stage_exact(["src/allowed.py"])
    staged = _git(repo, "diff", "--cached", "--name-only").stdout.split()
    assert "AGENTS.md" not in staged
    assert staged == ["src/allowed.py"]
    status = _git(repo, "status", "--porcelain=v1").stdout
    assert "?? AGENTS.md" in status


# ---------------------------------------------------------------------------
# committed-candidate mode must still validate current worktree/preserved state
# ---------------------------------------------------------------------------


def test_committed_candidate_scope_tolerates_only_preserved_worktree_state(repo: Path) -> None:
    baseline = _head(repo)
    _write(repo, "src/allowed.py", "x = 2\n")
    candidate = _commit_all(repo, "candidate change")
    preserved_content = "# agent instructions\n"
    _write(repo, "AGENTS.md", preserved_content)

    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        preserved_changes=[{"path": "AGENTS.md", "sha256": _sha256_text(preserved_content)}],
        baseline_commit=baseline,
        candidate_commit=candidate,
    )
    changed = guard.assert_candidate_scope(manifest, baseline=baseline, candidate=candidate)
    assert changed == ("src/allowed.py",)


def test_committed_candidate_scope_rejects_unexplained_worktree_change(repo: Path) -> None:
    baseline = _head(repo)
    _write(repo, "src/allowed.py", "x = 2\n")
    candidate = _commit_all(repo, "candidate change")
    _write(repo, "src/unexpected.py", "y = 1\n")

    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        baseline_commit=baseline,
        candidate_commit=candidate,
    )
    with pytest.raises(UnexpectedWorktreeChangeError):
        guard.assert_candidate_scope(manifest, baseline=baseline, candidate=candidate)


def test_committed_candidate_scope_rejects_preserved_hash_drift(repo: Path) -> None:
    baseline = _head(repo)
    _write(repo, "src/allowed.py", "x = 2\n")
    candidate = _commit_all(repo, "candidate change")
    _write(repo, "AGENTS.md", "original\n")

    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        preserved_changes=[{"path": "AGENTS.md", "sha256": _sha256_text("different\n")}],
        baseline_commit=baseline,
        candidate_commit=candidate,
    )
    with pytest.raises(PreservedChangeMismatchError):
        guard.assert_candidate_scope(manifest, baseline=baseline, candidate=candidate)


# ---------------------------------------------------------------------------
# SliceManifest preserved_changes contract
# ---------------------------------------------------------------------------


def test_manifest_rejects_duplicate_preserved_paths() -> None:
    raw = valid_manifest_dict()
    raw["preserved_changes"] = [
        {"path": "AGENTS.md", "sha256": "a" * 64},
        {"path": "AGENTS.md", "sha256": "b" * 64},
    ]
    with pytest.raises(ValidationError):
        SliceManifest.model_validate(raw)


def test_manifest_rejects_preserved_overlap_with_allowed_paths() -> None:
    raw = valid_manifest_dict()
    raw["preserved_changes"] = [{"path": "PROJECT.md", "sha256": "a" * 64}]
    with pytest.raises(ValidationError):
        SliceManifest.model_validate(raw)


def test_manifest_rejects_preserved_overlap_with_forbidden_paths() -> None:
    raw = valid_manifest_dict()
    raw["preserved_changes"] = [{"path": ".env", "sha256": "a" * 64}]
    with pytest.raises(ValidationError):
        SliceManifest.model_validate(raw)


def test_manifest_rejects_preserved_overlap_with_artifact_paths() -> None:
    raw = valid_manifest_dict()
    raw["preserved_changes"] = [
        {"path": raw["artifact_paths"][0], "sha256": "a" * 64},
    ]
    with pytest.raises(ValidationError):
        SliceManifest.model_validate(raw)


def test_manifest_rejects_preserved_overlap_with_adopted_changes() -> None:
    raw = valid_manifest_dict()
    raw["adopted_changes"] = [{"path": "some/adopted.py", "sha256": "a" * 64}]
    raw["preserved_changes"] = [{"path": "some/adopted.py", "sha256": "b" * 64}]
    with pytest.raises(ValidationError):
        SliceManifest.model_validate(raw)


def test_manifest_accepts_disjoint_preserved_changes() -> None:
    raw = valid_manifest_dict()
    raw["preserved_changes"] = [{"path": "AGENTS.md", "sha256": "a" * 64}]
    manifest = SliceManifest.model_validate(raw)
    assert manifest.preserved_changes[0].path == "AGENTS.md"


# ---------------------------------------------------------------------------
# F3: stage_exact() path-safety validation (unsafe spellings, no Git mutation)
# ---------------------------------------------------------------------------


_UNSAFE_PATHS = [
    "..\\outside",
    "\\\\server\\share\\file.txt",
    "C:\\Windows\\System32\\evil.txt",
    "C:/Windows/evil.txt",
    "/etc/passwd",
    "../outside.py",
    "a/../../outside.py",
    "",
    ".",
    "..",
    "a/./b.py",
    "a//b.py",
    "a/b/",
    "src/\x00allowed.py",
]


@pytest.mark.parametrize("unsafe_path", _UNSAFE_PATHS)
def test_stage_exact_rejects_unsafe_path_forms(repo: Path, unsafe_path: str) -> None:
    # Must be rejected by GitGuard's own path validation -- specifically
    # UnexpectedWorktreeChangeError -- not merely by `git add` happening to
    # refuse the pathspec (GitOperationError) or a raw, untyped exception
    # (e.g. ValueError from a NUL byte reaching subprocess). Relying on git's
    # own refusal is exactly the F3 bypass: it means our validation never
    # actually ran.
    guard = GitGuard(repo)
    status_before = _git(repo, "status", "--porcelain=v1").stdout
    with pytest.raises(UnexpectedWorktreeChangeError):
        guard.stage_exact([unsafe_path])
    status_after = _git(repo, "status", "--porcelain=v1").stdout
    assert status_after == status_before
    assert _git(repo, "diff", "--cached", "--name-only").stdout == ""


# ---------------------------------------------------------------------------
# F4: stage_exact() must bind to a validated eligibility check on this guard
# ---------------------------------------------------------------------------


def test_stage_exact_rejects_before_eligibility_check(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    guard = GitGuard(repo)
    status_before = _git(repo, "status", "--porcelain=v1").stdout
    with pytest.raises(CommitEligibilityError):
        guard.stage_exact(["src/allowed.py"])
    assert _git(repo, "status", "--porcelain=v1").stdout == status_before
    assert _git(repo, "diff", "--cached", "--name-only").stdout == ""


def test_stage_exact_rejects_preserved_path_in_request(repo: Path) -> None:
    preserved_content = "# agent instructions\n"
    _write(repo, "AGENTS.md", preserved_content)
    _write(repo, "src/allowed.py", "x = 2\n")
    manifest = _manifest(
        allowed_paths=["src/allowed.py"],
        preserved_changes=[{"path": "AGENTS.md", "sha256": _sha256_text(preserved_content)}],
        baseline_commit=_head(repo),
    )
    guard = _eligible_guard(repo, manifest, ("src/allowed.py",))
    with pytest.raises(CommitEligibilityError):
        guard.stage_exact(["src/allowed.py", "AGENTS.md"])
    assert _git(repo, "diff", "--cached", "--name-only").stdout == ""


def test_stage_exact_rejects_partial_path_list(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    _write(repo, "src/other_allowed.py", "y = 2\n")
    manifest = _manifest(
        allowed_paths=["src/allowed.py", "src/other_allowed.py"], baseline_commit=_head(repo)
    )
    guard = _eligible_guard(repo, manifest, ("src/allowed.py", "src/other_allowed.py"))
    with pytest.raises(CommitEligibilityError):
        guard.stage_exact(["src/allowed.py"])
    assert _git(repo, "diff", "--cached", "--name-only").stdout == ""


def test_stage_exact_rejects_superset_path_list(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    manifest = _manifest(
        allowed_paths=["src/allowed.py", "src/extra.py"], baseline_commit=_head(repo)
    )
    guard = _eligible_guard(repo, manifest, ("src/allowed.py",))
    _write(repo, "src/extra.py", "z = 1\n")  # appears only after eligibility was approved
    with pytest.raises(CommitEligibilityError):
        guard.stage_exact(["src/allowed.py", "src/extra.py"])
    assert _git(repo, "diff", "--cached", "--name-only").stdout == ""


def test_stage_exact_rejects_content_drift_after_approval(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    guard = _eligible_guard(repo, manifest, ("src/allowed.py",))
    _write(repo, "src/allowed.py", "x = 3\n")  # content drifts after approval, before staging
    with pytest.raises(CommitEligibilityError):
        guard.stage_exact(["src/allowed.py"])
    assert _git(repo, "diff", "--cached", "--name-only").stdout == ""


def test_stage_exact_succeeds_after_valid_eligibility_check(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    guard = _eligible_guard(repo, manifest, ("src/allowed.py",))
    guard.stage_exact(["src/allowed.py"])
    staged = set(_git(repo, "diff", "--cached", "--name-only").stdout.split())
    assert staged == {"src/allowed.py"}


def test_stage_exact_canonicalizes_mixed_tracked_and_untracked_paths(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    _write(repo, "aaa/new.py", "value = 1\n")
    manifest = _manifest(
        allowed_paths=["aaa/new.py", "src/allowed.py"], baseline_commit=_head(repo)
    )
    guard = _eligible_guard(repo, manifest, ("aaa/new.py", "src/allowed.py"))

    guard.stage_exact(["src/allowed.py", "aaa/new.py"])

    assert _git(repo, "diff", "--cached", "--name-only").stdout.splitlines() == [
        "aaa/new.py",
        "src/allowed.py",
    ]


# ---------------------------------------------------------------------------
# commit()
# ---------------------------------------------------------------------------


def test_commit_rejects_without_prior_successful_stage(repo: Path) -> None:
    guard = GitGuard(repo)
    expected_head = _head(repo)
    with pytest.raises(GitOperationError):
        guard.commit("no staging happened", expected_head=expected_head)
    assert _head(repo) == expected_head


def test_commit_rejects_moved_head(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    guard = _eligible_guard(repo, manifest, ("src/allowed.py",))
    expected_head = _head(repo)
    guard.stage_exact(["src/allowed.py"])

    # A concurrent writer moves HEAD after staging but before our commit.
    _write(repo, "PROJECT.md", "someone else committed\n")
    _commit_all(repo, "concurrent writer")

    with pytest.raises(GitOperationError):
        guard.commit("attempted commit", expected_head=expected_head)


def test_commit_rejects_index_drift_after_exact_staging(repo: Path) -> None:
    """A path staged after approval must never enter the reviewed commit."""
    _write(repo, "src/allowed.py", "x = 2\n")
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    guard = _eligible_guard(repo, manifest, ("src/allowed.py",))
    expected_head = _head(repo)
    guard.stage_exact(["src/allowed.py"])

    _write(repo, "PROJECT.md", "externally staged after approval\n")
    _git(repo, "add", "--", "PROJECT.md")

    with pytest.raises(CommitEligibilityError, match="staged path set drifted"):
        guard.commit("attempted commit", expected_head=expected_head)
    assert _head(repo) == expected_head

    _git(repo, "restore", "--staged", "PROJECT.md")
    with pytest.raises(GitOperationError, match="requires a successful stage_exact"):
        guard.commit("second attempted commit", expected_head=expected_head)


def test_commit_rejects_staged_blob_drift_after_exact_staging(repo: Path) -> None:
    """Reviewed worktree bytes must equal the bytes in the eventual commit."""
    _write(repo, "src/allowed.py", "x = 2\n")
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    guard = _eligible_guard(repo, manifest, ("src/allowed.py",))
    expected_head = _head(repo)
    guard.stage_exact(["src/allowed.py"])

    _write(repo, "src/allowed.py", "x = 3\n")
    _git(repo, "add", "--", "src/allowed.py")
    _write(repo, "src/allowed.py", "x = 2\n")

    with pytest.raises(CommitEligibilityError, match="staged candidate digest drifted"):
        guard.commit("attempted commit", expected_head=expected_head)
    assert _head(repo) == expected_head


def test_commit_succeeds_and_returns_new_head(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    guard = _eligible_guard(repo, manifest, ("src/allowed.py",))
    expected_head = _head(repo)
    guard.stage_exact(["src/allowed.py"])
    new_head = guard.commit("feat: change allowed", expected_head=expected_head)
    assert new_head != expected_head
    assert new_head == _head(repo)


# ---------------------------------------------------------------------------
# push_fast_forward()
# ---------------------------------------------------------------------------


def test_current_branch_returns_checked_out_feature_branch(repo: Path) -> None:
    _git(repo, "checkout", "-b", "codex/phase-9")

    assert GitGuard(repo).current_branch() == "codex/phase-9"


def test_current_branch_rejects_detached_head(repo: Path) -> None:
    _git(repo, "checkout", "--detach", _head(repo))

    with pytest.raises(GitOperationError, match="detached HEAD"):
        GitGuard(repo).current_branch()


def test_push_fast_forward_succeeds_for_descendant(tmp_path: Path) -> None:
    origin = tmp_path / "origin.git"
    origin.mkdir()
    _git(origin, "init", "--bare", "-b", "master")

    repo_dir = _init_repo(tmp_path / "repo")
    _write(repo_dir, "PROJECT.md", "baseline\n")
    _commit_all(repo_dir, "baseline")
    _git(repo_dir, "remote", "add", "origin", str(origin))
    _git(repo_dir, "push", "origin", "master")

    _write(repo_dir, "PROJECT.md", "advanced\n")
    new_head = _commit_all(repo_dir, "advance")

    guard = GitGuard(repo_dir)
    guard.push_fast_forward("origin", "master", new_head)

    remote_head = _git(origin, "rev-parse", "master").stdout.strip()
    assert remote_head == new_head


def test_push_fast_forward_rejects_divergence(tmp_path: Path) -> None:
    origin = tmp_path / "origin.git"
    origin.mkdir()
    _git(origin, "init", "--bare", "-b", "master")

    repo_dir = _init_repo(tmp_path / "repo")
    _write(repo_dir, "PROJECT.md", "baseline\n")
    _commit_all(repo_dir, "baseline")
    _git(repo_dir, "remote", "add", "origin", str(origin))
    _git(repo_dir, "push", "origin", "master")

    other_clone = tmp_path / "other"
    _git(tmp_path, "clone", str(origin), str(other_clone))
    _git(other_clone, "config", "user.email", "test@example.com")
    _git(other_clone, "config", "user.name", "Test")
    _write(other_clone, "PROJECT.md", "diverged\n")
    _commit_all(other_clone, "diverged change")
    _git(other_clone, "push", "origin", "master")

    _write(repo_dir, "PROJECT.md", "sibling\n")
    sibling_head = _commit_all(repo_dir, "sibling change")

    guard = GitGuard(repo_dir)
    with pytest.raises(GitOperationError):
        guard.push_fast_forward("origin", "master", sibling_head)


# ---------------------------------------------------------------------------
# F5: push_fast_forward() input validation (no option-like remote/branch/sha)
# ---------------------------------------------------------------------------


def _spy_on_git_guard_subprocess(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    """Record every argv GitGuard itself passes to subprocess.run, while still
    executing the real call -- proves validation ran *before* any `git
    fetch`/`push`/`merge-base` process was created, not merely that git's own
    option parser happened to refuse a hostile argv.
    """
    calls: list[list[str]] = []
    real_run = git_guard_module.subprocess.run

    def _spy(argv: object, **kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(list(argv))  # type: ignore[arg-type]
        return real_run(argv, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(git_guard_module.subprocess, "run", _spy)
    return calls


@pytest.mark.parametrize(
    "remote,branch,commit_sha",
    [
        ("-oProxyCommand=touch pwned", "master", "0" * 40),
        ("origin", "--force", "0" * 40),
        ("origin", "-x", "0" * 40),
        ("origin", "master", "not-a-sha"),
        ("origin", "master", "0" * 39),
        ("origin", "master", "F" * 40),
        ("", "master", "0" * 40),
        ("origin", "", "0" * 40),
        ("origin master", "master", "0" * 40),
        ("origin", "mas ter", "0" * 40),
    ],
)
def test_push_fast_forward_rejects_option_like_inputs(
    tmp_path: Path,
    remote: str,
    branch: str,
    commit_sha: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    origin = tmp_path / "origin.git"
    origin.mkdir()
    _git(origin, "init", "--bare", "-b", "master")

    repo_dir = _init_repo(tmp_path / "repo")
    _write(repo_dir, "PROJECT.md", "baseline\n")
    _commit_all(repo_dir, "baseline")
    _git(repo_dir, "remote", "add", "origin", str(origin))
    _git(repo_dir, "push", "origin", "master")

    guard = GitGuard(repo_dir)
    calls = _spy_on_git_guard_subprocess(monkeypatch)
    remote_head_before = _git(origin, "rev-parse", "master").stdout.strip()
    with pytest.raises(GitOperationError):
        guard.push_fast_forward(remote, branch, commit_sha)
    remote_head_after = _git(origin, "rev-parse", "master").stdout.strip()
    assert remote_head_after == remote_head_before
    mutating_calls = [c for c in calls if len(c) >= 2 and c[1] in ("fetch", "push", "merge-base")]
    assert mutating_calls == []


def test_push_fast_forward_rejects_commit_sha_that_does_not_resolve(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin = tmp_path / "origin.git"
    origin.mkdir()
    _git(origin, "init", "--bare", "-b", "master")

    repo_dir = _init_repo(tmp_path / "repo")
    _write(repo_dir, "PROJECT.md", "baseline\n")
    _commit_all(repo_dir, "baseline")
    _git(repo_dir, "remote", "add", "origin", str(origin))
    _git(repo_dir, "push", "origin", "master")

    guard = GitGuard(repo_dir)
    calls = _spy_on_git_guard_subprocess(monkeypatch)
    remote_head_before = _git(origin, "rev-parse", "master").stdout.strip()
    with pytest.raises(GitOperationError):
        guard.push_fast_forward("origin", "master", "a" * 40)
    remote_head_after = _git(origin, "rev-parse", "master").stdout.strip()
    assert remote_head_after == remote_head_before
    mutating_calls = [c for c in calls if len(c) >= 2 and c[1] in ("fetch", "push")]
    assert mutating_calls == []


# ---------------------------------------------------------------------------
# assert_commit_eligible()
# ---------------------------------------------------------------------------


def test_assert_commit_eligible_accepts_matching_evidence(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    guard = GitGuard(repo)
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    changed = guard.assert_candidate_scope(
        manifest, baseline=manifest.baseline_commit, candidate=None
    )
    digest = guard._compute_candidate_digest(
        baseline=manifest.baseline_commit, candidate=None, changed_paths=changed
    )
    gate_report = GateReport(
        manifest_sha256=sha256_hex(canonical_json_bytes(manifest)), passed=True, commands=()
    )
    guard.assert_commit_eligible(manifest, gate_report, _approved_review(digest))


def test_assert_commit_eligible_accepts_matching_evidence_for_committed_candidate(
    repo: Path,
) -> None:
    baseline = _head(repo)
    _write(repo, "src/allowed.py", "x = 2\n")
    candidate = _commit_all(repo, "candidate change")
    guard = GitGuard(repo)
    manifest = _manifest(
        allowed_paths=["src/allowed.py"], baseline_commit=baseline, candidate_commit=candidate
    )
    changed = guard.assert_candidate_scope(manifest, baseline=baseline, candidate=candidate)
    digest = guard._compute_candidate_digest(
        baseline=baseline, candidate=candidate, changed_paths=changed
    )
    gate_report = GateReport(
        manifest_sha256=sha256_hex(canonical_json_bytes(manifest)), passed=True, commands=()
    )
    guard.assert_commit_eligible(manifest, gate_report, _approved_review(digest))


# ---------------------------------------------------------------------------
# Branch binding: assert_commit_eligible() must reject a caller-expected
# branch that no longer matches the checked-out branch (worktree mode only).
# ---------------------------------------------------------------------------


def test_assert_commit_eligible_rejects_expected_branch_mismatch(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    guard = GitGuard(repo)
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    changed = guard.assert_candidate_scope(
        manifest, baseline=manifest.baseline_commit, candidate=None
    )
    digest = guard._compute_candidate_digest(
        baseline=manifest.baseline_commit, candidate=None, changed_paths=changed
    )
    gate_report = GateReport(
        manifest_sha256=sha256_hex(canonical_json_bytes(manifest)), passed=True, commands=()
    )
    with pytest.raises(CommitEligibilityError, match="branch drifted"):
        guard.assert_commit_eligible(
            manifest, gate_report, _approved_review(digest), branch="some-other-branch"
        )


def test_assert_commit_eligible_accepts_matching_expected_branch(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    guard = GitGuard(repo)
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    changed = guard.assert_candidate_scope(
        manifest, baseline=manifest.baseline_commit, candidate=None
    )
    digest = guard._compute_candidate_digest(
        baseline=manifest.baseline_commit, candidate=None, changed_paths=changed
    )
    gate_report = GateReport(
        manifest_sha256=sha256_hex(canonical_json_bytes(manifest)), passed=True, commands=()
    )
    guard.assert_commit_eligible(
        manifest, gate_report, _approved_review(digest), branch=guard.current_branch()
    )


# ---------------------------------------------------------------------------
# F2: candidate digest must bind the exact candidate bytes
# ---------------------------------------------------------------------------


def test_candidate_digest_changes_when_untracked_file_bytes_change(repo: Path) -> None:
    manifest = _manifest(allowed_paths=["src/new_file.py"], baseline_commit=_head(repo))
    guard = GitGuard(repo)
    _write(repo, "src/new_file.py", "content-a\n")
    changed = guard.assert_candidate_scope(
        manifest, baseline=manifest.baseline_commit, candidate=None
    )
    digest_a = guard._compute_candidate_digest(
        baseline=manifest.baseline_commit, candidate=None, changed_paths=changed
    )

    _write(repo, "src/new_file.py", "content-b\n")
    digest_b = guard._compute_candidate_digest(
        baseline=manifest.baseline_commit, candidate=None, changed_paths=changed
    )

    assert digest_a != digest_b


def test_untracked_file_content_change_invalidates_earlier_review_approval(repo: Path) -> None:
    manifest = _manifest(allowed_paths=["src/new_file.py"], baseline_commit=_head(repo))
    guard = GitGuard(repo)
    _write(repo, "src/new_file.py", "content-a\n")
    changed = guard.assert_candidate_scope(
        manifest, baseline=manifest.baseline_commit, candidate=None
    )
    approved_digest = guard._compute_candidate_digest(
        baseline=manifest.baseline_commit, candidate=None, changed_paths=changed
    )

    # Content changes after the review approved `approved_digest`.
    _write(repo, "src/new_file.py", "content-b\n")

    gate_report = GateReport(
        manifest_sha256=sha256_hex(canonical_json_bytes(manifest)), passed=True, commands=()
    )
    with pytest.raises(CommitEligibilityError):
        guard.assert_commit_eligible(manifest, gate_report, _approved_review(approved_digest))


def test_candidate_digest_differs_for_different_binary_contents(repo: Path) -> None:
    manifest = _manifest(allowed_paths=["src/blob.bin"], baseline_commit=_head(repo))
    guard = GitGuard(repo)
    (repo / "src" / "blob.bin").write_bytes(b"\xff\xfe\x00\x01binary-a")
    changed = guard.assert_candidate_scope(
        manifest, baseline=manifest.baseline_commit, candidate=None
    )
    digest_a = guard._compute_candidate_digest(
        baseline=manifest.baseline_commit, candidate=None, changed_paths=changed
    )

    (repo / "src" / "blob.bin").write_bytes(b"\xff\xfe\x00\x02binary-b")
    digest_b = guard._compute_candidate_digest(
        baseline=manifest.baseline_commit, candidate=None, changed_paths=changed
    )

    assert digest_a != digest_b


def test_candidate_digest_binds_deletion_state(repo: Path) -> None:
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    guard = GitGuard(repo)
    _write(repo, "src/allowed.py", "x = 2\n")
    changed = guard.assert_candidate_scope(
        manifest, baseline=manifest.baseline_commit, candidate=None
    )
    digest_present = guard._compute_candidate_digest(
        baseline=manifest.baseline_commit, candidate=None, changed_paths=changed
    )

    (repo / "src" / "allowed.py").unlink()
    digest_deleted = guard._compute_candidate_digest(
        baseline=manifest.baseline_commit, candidate=None, changed_paths=changed
    )

    assert digest_present != digest_deleted


def test_assert_commit_eligible_rejects_digest_mismatch(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    guard = GitGuard(repo)
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    gate_report = GateReport(
        manifest_sha256=sha256_hex(canonical_json_bytes(manifest)), passed=True, commands=()
    )
    with pytest.raises(CommitEligibilityError):
        guard.assert_commit_eligible(manifest, gate_report, _approved_review("0" * 64))


def test_assert_commit_eligible_rejects_manifest_hash_mismatch(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    guard = GitGuard(repo)
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    gate_report = GateReport(manifest_sha256="1" * 64, passed=True, commands=())
    with pytest.raises(CommitEligibilityError):
        guard.assert_commit_eligible(manifest, gate_report, _approved_review("0" * 64))


def test_assert_commit_eligible_rejects_failed_gate_report(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    guard = GitGuard(repo)
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    gate_report = GateReport(
        manifest_sha256=sha256_hex(canonical_json_bytes(manifest)), passed=False, commands=()
    )
    with pytest.raises(CommitEligibilityError):
        guard.assert_commit_eligible(manifest, gate_report, _approved_review("0" * 64))


def test_assert_commit_eligible_rejects_revise_review(repo: Path) -> None:
    _write(repo, "src/allowed.py", "x = 2\n")
    guard = GitGuard(repo)
    manifest = _manifest(allowed_paths=["src/allowed.py"], baseline_commit=_head(repo))
    gate_report = GateReport(
        manifest_sha256=sha256_hex(canonical_json_bytes(manifest)), passed=True, commands=()
    )
    revise = ReviewVerdict(
        decision=ReviewDecision.REVISE,
        candidate_digest="0" * 64,
        findings=(
            {
                "fingerprint": "a" * 64,
                "severity": "critical",
                "requirement": "scope",
                "path": "src/allowed.py",
                "line": None,
                "explanation": "example",
                "remediation_criteria": "fix it",
            },
        ),
    )
    with pytest.raises(CommitEligibilityError):
        guard.assert_commit_eligible(manifest, gate_report, revise)


# ---------------------------------------------------------------------------
# Narrow public API: no arbitrary argv, no destructive Git verbs
# ---------------------------------------------------------------------------


def test_git_guard_public_api_is_narrow_and_has_no_dangerous_operations(tmp_path: Path) -> None:
    guard = GitGuard(tmp_path)
    public_methods = [
        name for name in dir(guard) if not name.startswith("_") and callable(getattr(guard, name))
    ]
    assert set(public_methods) == {
        "snapshot",
        "assert_candidate_scope",
        "assert_commit_eligible",
        "stage_exact",
        "commit",
        "push_fast_forward",
        "candidate_digest",
        "current_head",
        "current_branch",
        "commit_parent",
        "commit_tree",
        "staged_tree",
        "remote_branch_head",
    }
    forbidden_words = {"amend", "force", "tag", "rebase", "reset"}
    for name in public_methods:
        tokens = set(name.lower().split("_"))
        assert not (tokens & forbidden_words)
        params = inspect.signature(getattr(guard, name)).parameters
        for param_name in params:
            assert param_name not in {"argv", "args", "git_args", "extra_args", "extra"}
