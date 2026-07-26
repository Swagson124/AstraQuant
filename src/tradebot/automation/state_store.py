"""Atomic, resumable state-machine persistence for the autonomous slice loop.

Each slice run's authoritative state lives in ``state.json`` (the full,
frozen ``RunRecord`` including its embedded event tuple), written with a
temp-file-then-``os.replace`` pattern so a crash mid-write never leaves a
partially written file behind. ``events.jsonl`` is a derived,
one-line-per-event mirror of ``state.json``'s events for convenient tailing;
it is never authoritative and is repaired from ``state.json`` whenever it is
missing or stale.
"""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path
from uuid import UUID

from pydantic import ValidationError

from tradebot.automation.models import (
    RunPhase,
    RunRecord,
    SliceManifest,
    TransitionEvent,
    canonical_json_bytes,
    sha256_hex,
)

_CANDIDATE_COMMIT_PATTERN = re.compile(r"^[0-9a-f]{7,40}$")
_FINDING_FINGERPRINT_PATTERN = re.compile(r"^[0-9a-f]{64}$")

_CLAUDE_PASS_EDGES = frozenset(
    {
        (RunPhase.IMPLEMENTING, RunPhase.VERIFYING),
        (RunPhase.REMEDIATING, RunPhase.VERIFYING),
    }
)
_FINDING_EDGES = frozenset(
    {
        (RunPhase.REVIEWING, RunPhase.REMEDIATING),
        (RunPhase.AWAITING_COWORK, RunPhase.REMEDIATING),
    }
)
_CANDIDATE_COMMIT_EDGE = (RunPhase.COMMITTING, RunPhase.AWAITING_COWORK)

#: The only edges a run may advance along. Terminal states (``APPROVED``,
#: ``HUMAN_REQUIRED``, ``BUDGET_EXHAUSTED``, ``BLOCKED``) have no outgoing
#: edges and are absent as keys, so any transition attempted from one is
#: rejected as an unknown edge.
ALLOWED_TRANSITIONS: Mapping[RunPhase, frozenset[RunPhase]] = {
    RunPhase.PREFLIGHT: frozenset(
        {RunPhase.IMPLEMENTING, RunPhase.HUMAN_REQUIRED, RunPhase.BLOCKED}
    ),
    RunPhase.IMPLEMENTING: frozenset(
        {
            RunPhase.VERIFYING,
            RunPhase.HUMAN_REQUIRED,
            RunPhase.BUDGET_EXHAUSTED,
            RunPhase.BLOCKED,
        }
    ),
    RunPhase.VERIFYING: frozenset(
        {
            RunPhase.REVIEWING,
            RunPhase.REMEDIATING,
            RunPhase.HUMAN_REQUIRED,
            RunPhase.BLOCKED,
        }
    ),
    RunPhase.REVIEWING: frozenset(
        {RunPhase.COMMITTING, RunPhase.REMEDIATING, RunPhase.HUMAN_REQUIRED}
    ),
    RunPhase.REMEDIATING: frozenset(
        {
            RunPhase.VERIFYING,
            RunPhase.HUMAN_REQUIRED,
            RunPhase.BUDGET_EXHAUSTED,
            RunPhase.BLOCKED,
        }
    ),
    RunPhase.COMMITTING: frozenset({RunPhase.AWAITING_COWORK, RunPhase.BLOCKED}),
    RunPhase.AWAITING_COWORK: frozenset(
        {RunPhase.APPROVED, RunPhase.REMEDIATING, RunPhase.HUMAN_REQUIRED}
    ),
}


class StateStoreError(Exception):
    """Base class for all :class:`RunStateStore` errors."""


class InvalidRunTransitionError(StateStoreError):
    """Raised when a requested state transition is not currently valid."""


class DuplicateEventError(StateStoreError):
    """Raised when an ``event_id`` is reused with different transition content."""


class CorruptRunStateError(StateStoreError):
    """Raised when persisted run state is missing, unreadable, or malformed."""


def _write_atomic(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(path.name + ".tmp")
    with open(tmp_path, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    # os.replace() can transiently raise PermissionError on Windows when
    # another process (commonly antivirus) briefly holds the just-written
    # temp file open; a short bounded retry keeps the write atomic without
    # masking a genuine, persistent filesystem failure.
    attempts_remaining = 5
    while True:
        try:
            os.replace(tmp_path, path)
            return
        except PermissionError:
            attempts_remaining -= 1
            if attempts_remaining <= 0:
                raise
            time.sleep(0.05)


def _events_jsonl_bytes(events: tuple[TransitionEvent, ...]) -> bytes:
    return b"".join(canonical_json_bytes(event) for event in events)


def _find_event(events: tuple[TransitionEvent, ...], event_id: UUID) -> TransitionEvent | None:
    for event in events:
        if event.event_id == event_id:
            return event
    return None


def _compute_request_sha256(
    *,
    manifest_sha256: str,
    expected: RunPhase | None,
    target: RunPhase,
    reason: str,
    now: datetime,
    evidence_path: str | None,
    claude_pass_increment: int,
    finding_fingerprints: Sequence[str],
    candidate_commit: str | None,
) -> str:
    """Hash the full requested transition, independent of any ceiling override.

    ``target`` must be the caller's requested target, not the actual
    (possibly ceiling-overridden) ``to_state`` that gets persisted, so an
    exact replay of a ceiling-overridden request still hashes identically.
    """
    payload = {
        "manifest_sha256": manifest_sha256,
        "expected": expected.value if expected is not None else None,
        "target": target.value,
        "reason": reason,
        "occurred_at": now.isoformat(),
        "evidence_path": evidence_path,
        "claude_pass_increment": claude_pass_increment,
        "finding_fingerprints": sorted(finding_fingerprints),
        "candidate_commit": candidate_commit,
    }
    data = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return sha256_hex(data)


class RunStateStore:
    """Atomic, resumable persistence for one slice run's state machine.

    Run state is rooted at ``root/<slice-id>/`` and split across an
    authoritative ``state.json`` and a derived ``events.jsonl`` mirror.
    """

    def __init__(self, root: Path) -> None:
        self._root = root

    def _run_dir(self, slice_id: str) -> Path:
        return self._root / slice_id

    def _state_path(self, slice_id: str) -> Path:
        return self._run_dir(slice_id) / "state.json"

    def _events_path(self, slice_id: str) -> Path:
        return self._run_dir(slice_id) / "events.jsonl"

    def _read_state(self, slice_id: str) -> RunRecord:
        state_path = self._state_path(slice_id)
        try:
            raw = state_path.read_bytes()
        except FileNotFoundError as exc:
            raise CorruptRunStateError(f"no run state found for slice {slice_id!r}") from exc
        try:
            return RunRecord.model_validate_json(raw)
        except ValidationError as exc:
            raise CorruptRunStateError(
                f"run state for slice {slice_id!r} is invalid: {exc}"
            ) from exc

    def _persist(self, record: RunRecord) -> None:
        _write_atomic(self._state_path(record.slice_id), canonical_json_bytes(record))
        _write_atomic(self._events_path(record.slice_id), _events_jsonl_bytes(record.events))

    def _repair_events_mirror(self, slice_id: str, record: RunRecord) -> None:
        events_path = self._events_path(slice_id)
        expected = _events_jsonl_bytes(record.events)
        try:
            current = events_path.read_bytes()
        except FileNotFoundError:
            current = None
        if current != expected:
            _write_atomic(events_path, expected)

    def initialize(self, manifest: SliceManifest, *, now: datetime, run_id: UUID) -> RunRecord:
        """Create the initial ``PREFLIGHT`` run record for a slice.

        Idempotent: if the slice was already initialized with the same
        manifest, the existing record is returned unchanged rather than
        recreated.
        """
        manifest_hash = sha256_hex(canonical_json_bytes(manifest))
        if self._state_path(manifest.slice_id).exists():
            existing = self._read_state(manifest.slice_id)
            if existing.manifest_sha256 != manifest_hash:
                raise InvalidRunTransitionError(
                    f"slice {manifest.slice_id!r} is already initialized "
                    "with a different manifest"
                )
            self._repair_events_mirror(manifest.slice_id, existing)
            return existing

        initial_request_sha256 = _compute_request_sha256(
            manifest_sha256=manifest_hash,
            expected=None,
            target=RunPhase.PREFLIGHT,
            reason="run initialized",
            now=now,
            evidence_path=None,
            claude_pass_increment=0,
            finding_fingerprints=(),
            candidate_commit=None,
        )
        initial_event = TransitionEvent(
            sequence=1,
            event_id=run_id,
            from_state=None,
            to_state=RunPhase.PREFLIGHT,
            occurred_at=now,
            reason="run initialized",
            request_sha256=initial_request_sha256,
        )
        record = RunRecord(
            schema_version=1,
            run_id=run_id,
            slice_id=manifest.slice_id,
            manifest_sha256=manifest_hash,
            current_state=RunPhase.PREFLIGHT,
            baseline_commit=manifest.baseline_commit,
            candidate_commit=manifest.candidate_commit,
            claude_passes=0,
            finding_counts={},
            created_at=now,
            updated_at=now,
            events=(initial_event,),
        )
        self._persist(record)
        return record

    def load(self, slice_id: str, *, manifest: SliceManifest) -> RunRecord:
        """Load the current run record, repairing a missing or stale events mirror."""
        record = self._read_state(slice_id)
        manifest_hash = sha256_hex(canonical_json_bytes(manifest))
        if record.manifest_sha256 != manifest_hash:
            raise InvalidRunTransitionError(
                f"slice {slice_id!r} manifest hash does not match persisted state"
            )
        self._repair_events_mirror(slice_id, record)
        return record

    def transition(
        self,
        slice_id: str,
        *,
        manifest: SliceManifest,
        expected: RunPhase,
        target: RunPhase,
        reason: str,
        now: datetime,
        event_id: UUID,
        evidence_path: str | None = None,
        claude_pass_increment: int = 0,
        finding_fingerprints: Sequence[str] = (),
        candidate_commit: str | None = None,
    ) -> RunRecord:
        """Apply one validated, idempotently-replayable transition.

        Replaying the same ``event_id`` with identical transition content
        returns the current record without appending a duplicate event;
        reusing an ``event_id`` with different content is rejected. A
        seventh Claude pass or a third repeated finding fingerprint is
        recorded as an actual transition to ``HUMAN_REQUIRED`` instead of
        the requested target.
        """
        record = self._read_state(slice_id)

        manifest_hash = sha256_hex(canonical_json_bytes(manifest))
        if record.manifest_sha256 != manifest_hash:
            raise InvalidRunTransitionError("manifest hash does not match persisted state")

        request_sha256 = _compute_request_sha256(
            manifest_sha256=manifest_hash,
            expected=expected,
            target=target,
            reason=reason,
            now=now,
            evidence_path=evidence_path,
            claude_pass_increment=claude_pass_increment,
            finding_fingerprints=finding_fingerprints,
            candidate_commit=candidate_commit,
        )

        replay = _find_event(record.events, event_id)
        if replay is not None:
            if replay.request_sha256 == request_sha256:
                return record
            raise DuplicateEventError(
                f"event_id {event_id} was already recorded with different content"
            )

        if record.current_state != expected:
            raise InvalidRunTransitionError(
                f"expected state {expected!r} is stale; "
                f"current state is {record.current_state!r}"
            )

        allowed_targets = ALLOWED_TRANSITIONS.get(expected, frozenset())
        if target not in allowed_targets:
            raise InvalidRunTransitionError(f"transition {expected!r} -> {target!r} is not allowed")

        if now <= record.updated_at:
            raise InvalidRunTransitionError(
                "transition timestamp must be strictly later than the last update"
            )

        if claude_pass_increment not in (0, 1):
            raise InvalidRunTransitionError("claude_pass_increment must be 0 or 1")
        pass_edge = (expected, target) in _CLAUDE_PASS_EDGES
        if claude_pass_increment == 1 and not pass_edge:
            raise InvalidRunTransitionError(
                "claude_pass_increment is only valid on " "IMPLEMENTING|REMEDIATING -> VERIFYING"
            )

        finding_edge = (expected, target) in _FINDING_EDGES
        if finding_fingerprints and not finding_edge:
            raise InvalidRunTransitionError(
                "finding_fingerprints are only valid on " "REVIEWING|AWAITING_COWORK -> REMEDIATING"
            )
        for fingerprint in finding_fingerprints:
            if not _FINDING_FINGERPRINT_PATTERN.fullmatch(fingerprint):
                raise InvalidRunTransitionError(
                    f"finding fingerprint {fingerprint!r} is not a "
                    "64-character lowercase hex digest"
                )

        candidate_edge = (expected, target) == _CANDIDATE_COMMIT_EDGE
        if candidate_edge:
            if candidate_commit is None or not _CANDIDATE_COMMIT_PATTERN.fullmatch(
                candidate_commit
            ):
                raise InvalidRunTransitionError(
                    "candidate_commit is required on COMMITTING -> AWAITING_COWORK and "
                    "must be a 7-40 character lowercase hex SHA"
                )
        elif candidate_commit is not None:
            raise InvalidRunTransitionError(
                "candidate_commit may only be set on " "COMMITTING -> AWAITING_COWORK"
            )

        new_claude_passes = record.claude_passes + claude_pass_increment
        new_finding_counts = dict(record.finding_counts)
        for fingerprint in finding_fingerprints:
            new_finding_counts[fingerprint] = new_finding_counts.get(fingerprint, 0) + 1

        actual_target = target
        if claude_pass_increment == 1 and new_claude_passes > manifest.max_claude_passes:
            actual_target = RunPhase.HUMAN_REQUIRED
        if finding_fingerprints and any(
            new_finding_counts[fingerprint] >= manifest.repeated_finding_limit
            for fingerprint in finding_fingerprints
        ):
            actual_target = RunPhase.HUMAN_REQUIRED

        new_candidate_commit = record.candidate_commit
        if candidate_commit is not None:
            new_candidate_commit = candidate_commit

        new_event = TransitionEvent(
            sequence=len(record.events) + 1,
            event_id=event_id,
            from_state=expected,
            to_state=actual_target,
            occurred_at=now,
            reason=reason,
            evidence_path=evidence_path,
            request_sha256=request_sha256,
        )

        new_record = record.model_copy(
            update={
                "current_state": actual_target,
                "candidate_commit": new_candidate_commit,
                "claude_passes": new_claude_passes,
                "finding_counts": new_finding_counts,
                "updated_at": now,
                "events": record.events + (new_event,),
            }
        )
        self._persist(new_record)
        return new_record
