"""Fail-closed Git safety guard for the autonomous slice loop.

``GitGuard`` is the only component permitted to touch Git state on behalf of
the loop. Every call shells out to a fixed, narrow ``git`` invocation --
never an arbitrary caller-supplied argv -- and it never amends, force-pushes,
tags, rebases, or resets. Scope checks are fail-closed: any worktree path
that is not exactly explained as an allowed candidate change, a hash-pinned
adopted change, or a hash-pinned preserved (user-owned, never-candidate)
change raises a typed error instead of silently proceeding.
"""

from __future__ import annotations

import hashlib
import re
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from tradebot.automation.models import (
    AdoptedChange,
    GateReport,
    ReviewDecision,
    ReviewVerdict,
    SliceManifest,
    canonical_json_bytes,
    sha256_hex,
)


class GitGuardError(Exception):
    """Base class for every fail-closed Git safety violation raised by :class:`GitGuard`."""


class UnexpectedWorktreeChangeError(GitGuardError):
    """Raised when a changed path is not exactly explained by the manifest's scope."""


class AdoptedChangeMismatchError(GitGuardError):
    """Raised when an adopted worktree file's content hash does not match the manifest."""


class PreservedChangeMismatchError(GitGuardError):
    """Raised when a preserved path's status or content hash does not match the manifest."""


class CommitEligibilityError(GitGuardError):
    """Raised when gate evidence, review verdict, or candidate digest do not support a commit."""


class GitOperationError(GitGuardError):
    """Raised when a narrow Git mutation (stage, commit, push) fails its safety check."""


@dataclass(frozen=True)
class WorktreeSnapshot:
    """A validated, point-in-time view of the worktree relative to one slice manifest.

    ``candidate_paths`` is every changed worktree path that is not a
    verified preserved path; ``preserved_paths`` is every manifest-declared
    preserved path that was confirmed untracked, regular, and exactly
    hash-matching. Both are already normalized to safe POSIX-relative paths.
    """

    head_commit: str
    candidate_paths: tuple[str, ...]
    preserved_paths: tuple[str, ...]


@dataclass(frozen=True)
class _ScopeRecord:
    """The exact scope validated by the most recent :meth:`GitGuard.assert_candidate_scope` call."""

    manifest: SliceManifest
    mode: str  # "worktree" or "committed"
    baseline: str
    candidate: str | None
    candidate_paths: tuple[str, ...]
    worktree_paths: tuple[str, ...]
    preserved_paths: tuple[str, ...]
    head_commit: str


@dataclass(frozen=True)
class _ApprovedEligibility:
    """The manifest/review binding from a successful ``assert_commit_eligible()`` call.

    Only a record with ``mode == "worktree"`` may ever back a
    :meth:`GitGuard.stage_exact` call; a committed candidate is already
    committed and has nothing to stage. ``branch`` is the checked-out branch
    validated at approval time for a worktree-mode record (``None`` for a
    committed candidate, which never stages or commits); :meth:`stage_exact`
    and :meth:`commit` each re-read the checked-out branch fresh and compare
    it against this value immediately before their Git mutation, closing the
    window in which a concurrent checkout could retarget a same-HEAD commit
    at a different local branch.
    """

    manifest: SliceManifest
    mode: str
    baseline: str
    candidate_paths: tuple[str, ...]
    stage_paths: tuple[str, ...]
    preserved_paths: tuple[str, ...]
    head_commit: str
    digest: str
    branch: str | None


def _reject_unsafe_path_forms(raw: str) -> None:
    """Reject every unsafe path spelling common to both Git-produced and
    caller-supplied paths, before any separator-specific parsing happens.

    Backslashes are rejected outright rather than reinterpreted as ``/`` --
    treating a backslash-containing string as a single opaque path segment
    (the previous behavior) let spellings like ``..\\outside`` or a rooted
    ``\\\\server\\share`` UNC path skip every subsequent ``/``-based check
    entirely, since Windows filenames can never themselves contain a literal
    backslash. A drive-qualified path (``C:...``) is rejected regardless of
    which separator follows the colon.
    """
    if not raw:
        raise UnexpectedWorktreeChangeError("empty path")
    if "\x00" in raw:
        raise UnexpectedWorktreeChangeError(f"NUL byte in path: {raw!r}")
    if "\\" in raw:
        raise UnexpectedWorktreeChangeError(f"path must not contain backslashes: {raw!r}")
    if raw.startswith("/"):
        raise UnexpectedWorktreeChangeError(f"path must not be absolute: {raw!r}")
    if len(raw) >= 2 and raw[1] == ":":
        raise UnexpectedWorktreeChangeError(f"path must not be drive-qualified: {raw!r}")


def _reject_unsafe_segments(path: str, *, raw_for_error: str) -> None:
    for segment in path.split("/"):
        if segment in ("", ".", ".."):
            raise UnexpectedWorktreeChangeError(f"unsafe path segment in path: {raw_for_error!r}")


def _normalize_git_output_path(raw: str) -> str:
    """Parse one path from ``git status``/``git diff`` output.

    Git always emits ``/``-separated paths internally. A trailing slash is
    accepted defensively for a directory record and stripped before the
    caller's own regular-file validation fails closed. Normal status reads
    request ``--untracked-files=all`` so declared files inside a new runtime
    artifact directory are reported individually. No other trailing or
    embedded empty segment is tolerated.
    """
    _reject_unsafe_path_forms(raw)
    body = raw[:-1] if raw.endswith("/") and len(raw) > 1 else raw
    _reject_unsafe_segments(body, raw_for_error=raw)
    return body


def _normalize_candidate_path(raw: str) -> str:
    """Validate one caller-supplied path for the public ``stage_exact()`` API.

    Stricter than :func:`_normalize_git_output_path`: candidate paths always
    name a single regular file, so no trailing slash is tolerated here even
    though the Git-status parsing boundary allows exactly one for a reported
    untracked directory.
    """
    _reject_unsafe_path_forms(raw)
    if raw.endswith("/"):
        raise UnexpectedWorktreeChangeError(f"path must not have a trailing slash: {raw!r}")
    _reject_unsafe_segments(raw, raw_for_error=raw)
    return raw


def _matches_forbidden_prefix(path: str, forbidden_paths: Sequence[str]) -> bool:
    for prefix in forbidden_paths:
        normalized_prefix = prefix if prefix.endswith("/") else prefix + "/"
        if path == prefix or path.startswith(normalized_prefix):
            return True
    return False


def _sha256_of_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


#: Framing magic for :meth:`GitGuard._compute_candidate_digest` (algorithm v1).
_CANDIDATE_DIGEST_MAGIC: bytes = b"agent-loop-candidate-digest-v1\n"


def _length_prefixed(data: bytes) -> bytes:
    return len(data).to_bytes(4, "big") + data


#: Conservative safe-name charset for a Git remote: must start with an
#: alphanumeric character (so it can never begin with ``-`` and be parsed as
#: an option) and contain only alphanumerics, dot, underscore, or dash.
_SAFE_REMOTE_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")

#: A commit_sha must be exactly a full 40-character lowercase hex object id.
_FULL_LOWERCASE_SHA_PATTERN = re.compile(r"^[0-9a-f]{40}$")


def _validate_remote_name(remote: str) -> None:
    if not remote or remote.startswith("-"):
        raise GitOperationError(f"invalid remote name: {remote!r}")
    if any(char.isspace() for char in remote) or "\x00" in remote:
        raise GitOperationError(f"invalid remote name: {remote!r}")
    if not _SAFE_REMOTE_NAME_PATTERN.match(remote):
        raise GitOperationError(f"invalid remote name: {remote!r}")


def _validate_commit_sha(commit_sha: str) -> None:
    if not _FULL_LOWERCASE_SHA_PATTERN.match(commit_sha):
        raise GitOperationError(
            f"commit_sha must be exactly 40 lowercase hexadecimal characters: {commit_sha!r}"
        )


class GitGuard:
    """Fail-closed, narrow Git access bound to one repository working tree."""

    def __init__(self, repo: Path) -> None:
        self._repo = repo
        self._last_scope: _ScopeRecord | None = None
        self._approved: _ApprovedEligibility | None = None
        self._staged_ready: bool = False

    def _run_git(self, *args: str) -> subprocess.CompletedProcess[str]:
        # stdin is explicitly closed: no `git` invocation here ever reads
        # input, and leaving stdin to the default (inherit from this
        # process) makes every call pay for duplicating the parent's stdin
        # handle for no benefit.
        return subprocess.run(
            ["git", *args],
            cwd=self._repo,
            text=True,
            capture_output=True,
            check=False,
            shell=False,
            stdin=subprocess.DEVNULL,
        )

    def _rev_parse_head(self) -> str:
        result = self._run_git("rev-parse", "HEAD")
        if result.returncode != 0:
            raise GitOperationError(f"git rev-parse HEAD failed: {result.stderr.strip()}")
        return result.stdout.strip()

    def current_head(self) -> str:
        """Return the exact current ``HEAD`` commit SHA."""
        return self._rev_parse_head()

    def current_branch(self) -> str:
        """Return the exact checked-out branch name, or fail closed on detached HEAD.

        Uses ``git symbolic-ref --short HEAD``, which fails with a non-zero
        exit code whenever ``HEAD`` does not point at a branch ref -- this is
        the only source of truth for "what branch is this candidate on", so a
        detached ``HEAD`` must never silently resolve to an empty or guessed
        branch name.
        """
        result = self._run_git("symbolic-ref", "--short", "HEAD")
        if result.returncode != 0:
            raise GitOperationError(
                f"cannot determine current branch: repository is in a detached HEAD "
                f"state: {result.stderr.strip()}"
            )
        branch = result.stdout.strip()
        if not branch:
            raise GitOperationError("cannot determine current branch: detached HEAD")
        return branch

    def commit_parent(self, commit: str) -> str:
        """Return the sole first parent of ``commit`` for recovery checks."""
        return self._resolve_commit(f"{commit}^")

    def commit_tree(self, commit: str) -> str:
        """Return the tree object SHA recorded by ``commit``."""
        result = self._run_git("rev-parse", f"{commit}^{{tree}}")
        if result.returncode != 0:
            raise GitOperationError(f"failed to resolve commit tree for {commit!r}")
        return result.stdout.strip()

    def staged_tree(self) -> str:
        """Write and return the index tree SHA without changing a ref."""
        result = self._run_git("write-tree")
        if result.returncode != 0:
            raise GitOperationError(f"git write-tree failed: {result.stderr.strip()}")
        return result.stdout.strip()

    def remote_branch_head(self, remote: str, branch: str) -> str | None:
        """Return the exact remote branch SHA, or ``None`` when it is absent."""
        _validate_remote_name(remote)
        self._validate_branch_name(branch)
        result = self._run_git("ls-remote", "--heads", remote, f"refs/heads/{branch}")
        if result.returncode != 0:
            raise GitOperationError(f"git ls-remote failed: {result.stderr.strip()}")
        line = result.stdout.strip()
        if not line:
            return None
        sha, separator, ref = line.partition("\t")
        if separator != "\t" or ref != f"refs/heads/{branch}":
            raise GitOperationError("git ls-remote returned an unexpected branch record")
        _validate_commit_sha(sha)
        return sha

    def _read_worktree_status(self) -> list[tuple[str, str]]:
        result = self._run_git("status", "--porcelain=v1", "-z", "--untracked-files=all")
        if result.returncode != 0:
            raise GitOperationError(f"git status failed: {result.stderr.strip()}")
        entries: list[tuple[str, str]] = []
        for token in result.stdout.split("\0"):
            if not token:
                continue
            status = token[:2]
            path = token[3:]
            if "R" in status or "C" in status:
                raise UnexpectedWorktreeChangeError(
                    f"unsupported rename/copy status entry in worktree: {token!r}"
                )
            entries.append((status, _normalize_git_output_path(path)))
        return entries

    def _verify_preserved_entry(self, change: AdoptedChange, status: str) -> None:
        if status != "??":
            raise PreservedChangeMismatchError(
                f"preserved path {change.path!r} must be untracked ('??'), found status {status!r}"
            )
        full_path = self._repo / change.path
        if not full_path.is_file() or full_path.is_symlink():
            raise PreservedChangeMismatchError(
                f"preserved path {change.path!r} is not a regular file"
            )
        actual_sha256 = _sha256_of_file(full_path)
        if actual_sha256 != change.sha256:
            raise PreservedChangeMismatchError(
                f"preserved path {change.path!r} content hash drifted: "
                f"expected {change.sha256}, found {actual_sha256}"
            )

    def _verify_adopted_entry(self, change: AdoptedChange) -> None:
        full_path = self._repo / change.path
        if not full_path.is_file() or full_path.is_symlink():
            raise AdoptedChangeMismatchError(f"adopted path {change.path!r} is not a regular file")
        actual_sha256 = _sha256_of_file(full_path)
        if actual_sha256 != change.sha256:
            raise AdoptedChangeMismatchError(
                f"adopted path {change.path!r} content hash mismatch: "
                f"expected {change.sha256}, found {actual_sha256}"
            )

    def _verify_artifact_entry(self, path: str, status: str) -> None:
        """Require a manifest-declared runtime artifact to remain an untracked regular file."""
        if status != "??":
            raise UnexpectedWorktreeChangeError(
                f"runtime artifact {path!r} must be untracked ('??'), found status {status!r}"
            )
        full_path = self._repo / path
        if not full_path.is_file() or full_path.is_symlink():
            raise UnexpectedWorktreeChangeError(f"runtime artifact {path!r} is not a regular file")

    def snapshot(self, manifest: SliceManifest) -> WorktreeSnapshot:
        """Capture and validate the current worktree state against the manifest.

        Every declared preserved path is confirmed untracked, regular, and
        exactly hash-matching before being excluded from ``candidate_paths``;
        every present runtime artifact is confirmed to be the exact declared
        path and an untracked regular file before exclusion; every declared
        adopted path present in the worktree is confirmed exactly
        hash-matching before being included in ``candidate_paths``.
        A declared preserved or adopted path that is not found at all in the
        worktree status -- e.g. because it is missing, or because it is
        already clean relative to ``HEAD`` -- fails closed rather than being
        silently treated as satisfied.
        """
        entries = self._read_worktree_status()
        preserved_by_path = {change.path: change for change in manifest.preserved_changes}
        adopted_by_path = {change.path: change for change in manifest.adopted_changes}
        artifact_paths = set(manifest.artifact_paths)

        preserved_paths: list[str] = []
        candidate_paths: list[str] = []
        seen_preserved: set[str] = set()
        seen_adopted: set[str] = set()

        for status, path in entries:
            if path in artifact_paths:
                self._verify_artifact_entry(path, status)
                continue
            if path in preserved_by_path:
                self._verify_preserved_entry(preserved_by_path[path], status)
                preserved_paths.append(path)
                seen_preserved.add(path)
                continue
            if path in adopted_by_path:
                self._verify_adopted_entry(adopted_by_path[path])
                seen_adopted.add(path)
            candidate_paths.append(path)

        missing_preserved = sorted(set(preserved_by_path) - seen_preserved)
        if missing_preserved:
            raise PreservedChangeMismatchError(
                f"preserved path(s) not found as untracked worktree files: {missing_preserved}"
            )

        missing_adopted = sorted(set(adopted_by_path) - seen_adopted)
        if missing_adopted:
            raise AdoptedChangeMismatchError(
                f"adopted path(s) not found in worktree status (missing or already "
                f"clean relative to HEAD): {missing_adopted}"
            )

        return WorktreeSnapshot(
            head_commit=self._rev_parse_head(),
            candidate_paths=tuple(sorted(candidate_paths)),
            preserved_paths=tuple(sorted(preserved_paths)),
        )

    def _diff_name_only(self, baseline: str, candidate: str) -> tuple[str, ...]:
        result = self._run_git("diff", "--name-only", f"{baseline}..{candidate}")
        if result.returncode != 0:
            raise GitOperationError(f"git diff --name-only failed: {result.stderr.strip()}")
        paths = [line for line in result.stdout.split("\n") if line]
        return tuple(_normalize_git_output_path(path) for path in paths)

    def _assert_paths_in_scope(self, paths: Sequence[str], manifest: SliceManifest) -> None:
        allowed = set(manifest.allowed_paths)
        for path in paths:
            if path not in allowed:
                raise UnexpectedWorktreeChangeError(f"path is outside allowed_paths: {path!r}")
            if _matches_forbidden_prefix(path, manifest.forbidden_paths):
                raise UnexpectedWorktreeChangeError(f"path matches a forbidden prefix: {path!r}")

    def assert_candidate_scope(
        self, manifest: SliceManifest, *, baseline: str, candidate: str | None
    ) -> tuple[str, ...]:
        """Return the exact, in-scope candidate changed-file set, or fail closed.

        The current worktree is always snapshotted first, so preserved
        paths and any unexplained worktree pollution are validated whether
        the candidate is the uncommitted worktree (``candidate is None``) or
        an already-committed candidate (``candidate`` is a commit-ish). On
        success, the exact validated manifest, mode, candidate/preserved
        paths, and worktree ``HEAD`` are recorded on this instance so a
        later :meth:`stage_exact` call can prove nothing drifted since this
        check ran.
        """
        worktree = self.snapshot(manifest)

        if candidate is None:
            committed_paths = self._diff_name_only(baseline, worktree.head_commit)
            changed = tuple(set(committed_paths) | set(worktree.candidate_paths))
        else:
            if worktree.candidate_paths:
                raise UnexpectedWorktreeChangeError(
                    "worktree contains unexplained changes while reviewing committed "
                    f"candidate {candidate}: {worktree.candidate_paths}"
                )
            candidate_sha = self._resolve_commit(candidate)
            if worktree.head_commit != candidate_sha:
                raise UnexpectedWorktreeChangeError(
                    "committed candidate must be the current clean HEAD before gates run"
                )
            changed = self._diff_name_only(baseline, candidate)

        changed = tuple(sorted(set(changed)))
        self._assert_paths_in_scope(changed, manifest)

        self._last_scope = _ScopeRecord(
            manifest=manifest,
            mode="worktree" if candidate is None else "committed",
            baseline=baseline,
            candidate=candidate,
            candidate_paths=changed,
            worktree_paths=worktree.candidate_paths,
            preserved_paths=worktree.preserved_paths,
            head_commit=worktree.head_commit,
        )
        return changed

    def _resolve_commit(self, ref: str) -> str:
        result = self._run_git("rev-parse", f"{ref}^{{commit}}")
        if result.returncode != 0:
            raise GitOperationError(f"failed to resolve commit {ref!r}: {result.stderr.strip()}")
        return result.stdout.strip()

    def _run_git_bytes(self, *args: str) -> subprocess.CompletedProcess[bytes]:
        return subprocess.run(
            ["git", *args],
            cwd=self._repo,
            capture_output=True,
            check=False,
            shell=False,
            stdin=subprocess.DEVNULL,
        )

    def _file_state_and_hash(self, path: str, *, candidate: str | None) -> tuple[bool, str | None]:
        """Return ``(present, sha256_hex_of_exact_bytes)`` for one changed path.

        For a worktree candidate, bytes are read directly off disk (the
        exact bytes ``stage_exact`` would later ``git add``). For a
        committed candidate, bytes come from ``git show <candidate>:<path>``
        in binary mode -- never through ``git diff`` text mode, so there is
        no newline/CRLF normalization and no risk of two different binary
        contents producing an identical diff summary.
        """
        if candidate is None:
            full_path = self._repo / path
            if full_path.is_file() and not full_path.is_symlink():
                return True, hashlib.sha256(full_path.read_bytes()).hexdigest()
            return False, None
        exists = self._run_git("cat-file", "-e", f"{candidate}:{path}")
        if exists.returncode != 0:
            return False, None
        show = self._run_git_bytes("show", f"{candidate}:{path}")
        if show.returncode != 0:
            raise GitOperationError(f"git show failed for {candidate}:{path}: {show.stderr!r}")
        return True, hashlib.sha256(show.stdout).hexdigest()

    def _compute_candidate_digest(
        self, *, baseline: str, candidate: str | None, changed_paths: Sequence[str]
    ) -> str:
        """Deterministically bind the exact candidate tree to one SHA-256 digest.

        Algorithm (v1 -- any future reviewer integration must reproduce this
        byte-for-byte through this same ``GitGuard`` code path):

            digest = SHA-256(
                b"agent-loop-candidate-digest-v1\\n"
                + length_prefixed(full 40-hex baseline commit SHA, resolved
                  via ``git rev-parse <baseline>^{commit}``)
                + length_prefixed(b"WORKTREE" for a worktree candidate,
                  else the full 40-hex candidate commit SHA)
                + big-endian uint32(number of sorted, de-duplicated changed
                  paths)
                + for each path in ascending sorted order:
                    length_prefixed(UTF-8 path bytes)
                    + one byte: 0x01 if the path exists in the candidate
                      tree, else 0x00 for a deletion
                    + if present: the raw 32-byte SHA-256 digest of the
                      file's exact bytes (see :meth:`_file_state_and_hash`)
            )

        where ``length_prefixed(data) = big-endian uint32(len(data)) +
        data``. Binding sorted paths, a presence/deletion byte, and the
        exact content hash per path (rather than hashing ``git diff`` text
        output) means a brand-new untracked file's content is always bound
        even though ``git diff`` shows nothing for it, and no newline/text
        normalization or binary-diff-summary collision is possible.
        """
        baseline_sha = self._resolve_commit(baseline)
        candidate_marker = self._resolve_commit(candidate) if candidate is not None else "WORKTREE"
        sorted_paths = tuple(sorted(set(changed_paths)))

        parts = [
            _CANDIDATE_DIGEST_MAGIC,
            _length_prefixed(baseline_sha.encode("utf-8")),
            _length_prefixed(candidate_marker.encode("utf-8")),
            len(sorted_paths).to_bytes(4, "big"),
        ]
        for path in sorted_paths:
            present, content_sha256 = self._file_state_and_hash(path, candidate=candidate)
            parts.append(_length_prefixed(path.encode("utf-8")))
            if present and content_sha256 is not None:
                parts.append(b"\x01")
                parts.append(bytes.fromhex(content_sha256))
            else:
                parts.append(b"\x00")
        return sha256_hex(b"".join(parts))

    def candidate_digest(
        self, manifest: SliceManifest, *, worktree: bool = False
    ) -> tuple[tuple[str, ...], str]:
        """Return the freshly scoped paths and exact digest for one candidate.

        This is the public, read-only binding used by the supervisor before and
        after verification.  It deliberately performs the complete scope check
        on every call so stale gate evidence cannot survive candidate drift.
        """
        selected = None if worktree else manifest.candidate_commit
        changed_paths = self.assert_candidate_scope(
            manifest,
            baseline=manifest.baseline_commit,
            candidate=selected,
        )
        digest = self._compute_candidate_digest(
            baseline=manifest.baseline_commit,
            candidate=selected,
            changed_paths=changed_paths,
        )
        return changed_paths, digest

    def _read_staged_paths(self) -> tuple[str, ...]:
        result = self._run_git("diff", "--cached", "--name-only", "-z")
        if result.returncode != 0:
            raise GitOperationError(f"git diff --cached failed: {result.stderr.strip()}")
        return tuple(
            sorted(_normalize_git_output_path(path) for path in result.stdout.split("\0") if path)
        )

    def _compute_staged_candidate_digest(
        self, *, baseline: str, changed_paths: Sequence[str]
    ) -> str:
        """Bind the exact index bytes using the worktree candidate marker."""
        baseline_sha = self._resolve_commit(baseline)
        sorted_paths = tuple(sorted(set(changed_paths)))
        parts = [
            _CANDIDATE_DIGEST_MAGIC,
            _length_prefixed(baseline_sha.encode("utf-8")),
            _length_prefixed(b"WORKTREE"),
            len(sorted_paths).to_bytes(4, "big"),
        ]
        for path in sorted_paths:
            parts.append(_length_prefixed(path.encode("utf-8")))
            exists = self._run_git("cat-file", "-e", f":{path}")
            if exists.returncode != 0:
                parts.append(b"\x00")
                continue
            show = self._run_git_bytes("show", f":{path}")
            if show.returncode != 0:
                raise GitOperationError(f"git show failed for staged path {path!r}")
            parts.append(b"\x01")
            parts.append(hashlib.sha256(show.stdout).digest())
        return sha256_hex(b"".join(parts))

    def assert_commit_eligible(
        self,
        manifest: SliceManifest,
        gate_report: GateReport,
        review: ReviewVerdict,
        *,
        worktree: bool = False,
        branch: str | None = None,
    ) -> None:
        """Raise unless gates, review, and the exact candidate digest all agree.

        Requires: ``gate_report.manifest_sha256`` equals the manifest's own
        canonical hash; ``gate_report.passed``; ``review.decision`` is
        ``APPROVE`` with no findings; and ``review.candidate_digest`` equals
        a freshly recomputed candidate digest (see
        :meth:`_compute_candidate_digest`), scoped to the verified candidate
        changed-file set. For a worktree-mode candidate, the checked-out
        branch is freshly read here and, if the caller supplied an expected
        ``branch``, must exactly equal it -- this is the caller's durable,
        previously-recorded expectation (e.g. a persisted commit intent),
        never a value read earlier in the same call, so a concurrent
        checkout of a different branch at the same ``HEAD`` commit is
        rejected rather than silently adopted as the new approval. On
        success, the manifest/review/branch binding and approved digest are
        recorded on this instance -- the only state :meth:`stage_exact` is
        permitted to act on. Any call to this method, successful or not,
        invalidates a previously recorded approval.
        """
        self._approved = None
        self._staged_ready = False

        expected_manifest_hash = sha256_hex(canonical_json_bytes(manifest))
        if gate_report.manifest_sha256 != expected_manifest_hash:
            raise CommitEligibilityError("gate report manifest hash does not match the manifest")
        if not gate_report.passed:
            raise CommitEligibilityError("gate report did not pass")
        if review.decision != ReviewDecision.APPROVE or review.findings:
            raise CommitEligibilityError("review is not an unconditional APPROVE")

        changed_paths = self.assert_candidate_scope(
            manifest,
            baseline=manifest.baseline_commit,
            candidate=None if worktree else manifest.candidate_commit,
        )
        actual_digest = self._compute_candidate_digest(
            baseline=manifest.baseline_commit,
            candidate=None if worktree else manifest.candidate_commit,
            changed_paths=changed_paths,
        )
        if review.candidate_digest != actual_digest:
            raise CommitEligibilityError(
                "review candidate digest does not match the recomputed candidate diff"
            )

        scope = self._last_scope
        if scope is None:
            raise CommitEligibilityError("internal error: candidate scope was not recorded")

        approved_branch: str | None = None
        if scope.mode == "worktree":
            current_branch = self.current_branch()
            if branch is not None and branch != current_branch:
                raise CommitEligibilityError(
                    "checked-out branch drifted since the expected branch was recorded: "
                    f"expected {branch!r}, found {current_branch!r}"
                )
            approved_branch = current_branch

        self._approved = _ApprovedEligibility(
            manifest=manifest,
            mode=scope.mode,
            baseline=scope.baseline,
            candidate_paths=scope.candidate_paths,
            stage_paths=scope.worktree_paths,
            preserved_paths=scope.preserved_paths,
            head_commit=scope.head_commit,
            digest=actual_digest,
            branch=approved_branch,
        )

    def stage_exact(self, paths: Sequence[str]) -> None:
        """Stage exactly the approved worktree-candidate path set, or fail closed.

        Requires a prior successful :meth:`assert_commit_eligible` call on
        this same instance for a worktree candidate
        (``manifest.candidate_commit is None``); the requested paths must
        exactly equal that approval's candidate path set; a freshly
        recomputed scope, preserved-path set, and ``HEAD`` must still match;
        and the freshly recomputed candidate digest must still equal the
        approved digest. The digest is rechecked once more immediately after
        ``git add`` completes, before this call is considered to have
        succeeded.
        """
        requested = tuple(sorted({_normalize_candidate_path(path) for path in paths}))
        if not requested:
            raise GitOperationError("stage_exact requires at least one path")

        approved = self._approved
        if approved is None:
            raise CommitEligibilityError(
                "stage_exact requires a prior successful assert_commit_eligible() call"
            )
        if approved.mode != "worktree":
            raise CommitEligibilityError(
                "stage_exact requires a worktree-candidate eligibility check "
                "(manifest.candidate_commit must be None)"
            )
        if requested != approved.stage_paths:
            raise CommitEligibilityError(
                f"requested paths {list(requested)} do not exactly match the approved "
                f"stageable path set {list(approved.stage_paths)}"
            )

        fresh_candidate_paths = self.assert_candidate_scope(
            approved.manifest, baseline=approved.baseline, candidate=None
        )
        fresh_scope = self._last_scope
        if fresh_candidate_paths != approved.candidate_paths:
            raise CommitEligibilityError(
                "worktree candidate scope drifted since the approved eligibility check"
            )
        if fresh_scope is None or fresh_scope.preserved_paths != approved.preserved_paths:
            raise CommitEligibilityError(
                "preserved-path set drifted since the approved eligibility check"
            )
        if fresh_scope.worktree_paths != approved.stage_paths:
            raise CommitEligibilityError(
                "stageable worktree path set drifted since the approved eligibility check"
            )
        if fresh_scope.head_commit != approved.head_commit:
            raise CommitEligibilityError("HEAD moved since the approved eligibility check")

        fresh_digest = self._compute_candidate_digest(
            baseline=approved.baseline, candidate=None, changed_paths=approved.candidate_paths
        )
        if fresh_digest != approved.digest:
            raise CommitEligibilityError(
                "candidate content drifted since the approved eligibility check "
                "(digest mismatch)"
            )

        # Re-read the checked-out branch immediately before the mutating
        # `git add` below -- a concurrent checkout to a different branch at
        # this same HEAD commit would pass every SHA-based check above, so
        # branch identity must be its own freshly-rechecked fact, not
        # inferred from anything read earlier in this call.
        if approved.branch is None or self.current_branch() != approved.branch:
            raise CommitEligibilityError(
                "checked-out branch drifted since the approved eligibility check"
            )

        result = self._run_git("add", "--", *requested)
        if result.returncode != 0:
            raise GitOperationError(f"git add failed: {result.stderr.strip()}")
        staged = self._run_git("diff", "--cached", "--name-only")
        if staged.returncode != 0:
            raise GitOperationError(f"git diff --cached failed: {staged.stderr.strip()}")
        staged_paths = tuple(sorted(line for line in staged.stdout.split("\n") if line))
        if staged_paths != requested:
            raise GitOperationError(
                f"staged path set {list(staged_paths)} does not match requested {list(requested)}"
            )

        post_digest = self._compute_candidate_digest(
            baseline=approved.baseline, candidate=None, changed_paths=approved.candidate_paths
        )
        if post_digest != approved.digest:
            raise GitOperationError(
                "candidate digest no longer matches the approved digest after staging"
            )

        self._staged_ready = True

    def commit(self, message: str, expected_head: str) -> str:
        """Commit staged changes with ``git commit -m``.

        Refuses unless a successful :meth:`stage_exact` call already
        validated this exact candidate on this instance. Immediately before
        commit, ``HEAD``, the complete staged path set, every staged blob,
        and the checked-out branch are rebound to the approved eligibility
        record -- ``git commit`` advances whatever branch is currently
        checked out, so a concurrent checkout between :meth:`stage_exact`
        and this call must be caught here even though it changes no SHA.
        """
        approved = self._approved
        if not self._staged_ready or approved is None:
            raise GitOperationError(
                "commit() requires a successful stage_exact() call on this GitGuard instance"
            )
        self._staged_ready = False
        head = self._rev_parse_head()
        if expected_head != approved.head_commit or head != approved.head_commit:
            raise GitOperationError(
                f"HEAD moved before commit: expected {approved.head_commit}, found {head}"
            )
        staged_paths = self._read_staged_paths()
        if staged_paths != approved.stage_paths:
            raise CommitEligibilityError(
                f"staged path set drifted after approval: expected "
                f"{list(approved.stage_paths)}, found {list(staged_paths)}"
            )
        staged_digest = self._compute_staged_candidate_digest(
            baseline=approved.baseline, changed_paths=approved.candidate_paths
        )
        if staged_digest != approved.digest:
            raise CommitEligibilityError("staged candidate digest drifted after approval")
        if approved.branch is None or self.current_branch() != approved.branch:
            raise CommitEligibilityError(
                "checked-out branch drifted since the approved eligibility check"
            )
        result = self._run_git("commit", "-m", message)
        if result.returncode != 0:
            raise GitOperationError(f"git commit failed: {result.stderr.strip()}")
        self._approved = None
        return self._rev_parse_head()

    def push_fast_forward(self, remote: str, branch: str, commit_sha: str) -> None:
        """Fetch ``remote``, verify a fast-forward, and push only that exact commit.

        ``remote`` and ``branch`` are validated as safe, non-option-like
        names before any fetch; ``commit_sha`` must be exactly a 40-character
        lowercase hex object id that resolves to a real commit.
        """
        _validate_remote_name(remote)
        self._validate_branch_name(branch)
        _validate_commit_sha(commit_sha)
        verify = self._run_git("cat-file", "-e", f"{commit_sha}^{{commit}}")
        if verify.returncode != 0:
            raise GitOperationError(f"commit_sha does not resolve to a commit: {commit_sha!r}")

        fetch = self._run_git("fetch", "--", remote, branch)
        if fetch.returncode != 0:
            raise GitOperationError(f"git fetch failed: {fetch.stderr.strip()}")
        ancestor = self._run_git("merge-base", "--is-ancestor", "FETCH_HEAD", commit_sha)
        if ancestor.returncode != 0:
            raise GitOperationError(
                f"remote {remote}/{branch} is not an ancestor of {commit_sha}; "
                "refusing a non-fast-forward push"
            )
        push = self._run_git("push", "--", remote, f"{commit_sha}:refs/heads/{branch}")
        if push.returncode != 0:
            raise GitOperationError(f"git push failed: {push.stderr.strip()}")

    def _validate_branch_name(self, branch: str) -> None:
        if not branch or branch.startswith("-"):
            raise GitOperationError(f"invalid branch name: {branch!r}")
        if any(char.isspace() for char in branch) or "\x00" in branch:
            raise GitOperationError(f"invalid branch name: {branch!r}")
        result = self._run_git("check-ref-format", "--branch", branch)
        if result.returncode != 0:
            raise GitOperationError(f"invalid branch name: {branch!r}: {result.stderr.strip()}")
