from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from tradebot.automation.models import RunPhase, SliceManifest
from tradebot.automation.state_store import (
    CorruptRunStateError,
    DuplicateEventError,
    InvalidRunTransitionError,
    RunStateStore,
)

from .factories import valid_manifest_dict

RUN_ID = UUID("11111111-1111-4111-8111-111111111111")
FINGERPRINT = "a" * 64


@pytest.fixture
def state_store(tmp_path: Path) -> RunStateStore:
    return RunStateStore(tmp_path / ".agent-loop")


def test_forbidden_transition_does_not_mutate_files(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    before = state_store.initialize(
        manifest,
        now=utc_now,
        run_id=UUID("11111111-1111-4111-8111-111111111111"),
    )
    with pytest.raises(InvalidRunTransitionError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.PREFLIGHT,
            target=RunPhase.APPROVED,
            reason="cannot skip gates",
            now=utc_now + timedelta(seconds=1),
            event_id=UUID("22222222-2222-4222-8222-222222222222"),
        )
    assert state_store.load(manifest.slice_id, manifest=manifest) == before


def test_replayed_event_id_is_idempotent(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    event_id = UUID("22222222-2222-4222-8222-222222222222")
    transition_now = utc_now + timedelta(seconds=1)
    first = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=transition_now,
        event_id=event_id,
    )
    replay = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=transition_now,
        event_id=event_id,
    )
    assert replay == first
    assert len(replay.events) == 2


def test_transition_rejects_manifest_hash_mismatch(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    drifted_raw = valid_manifest_dict()
    drifted_raw["objective"] = "A materially different objective."
    drifted_manifest = SliceManifest.model_validate(drifted_raw)
    with pytest.raises(InvalidRunTransitionError):
        state_store.transition(
            manifest.slice_id,
            manifest=drifted_manifest,
            expected=RunPhase.PREFLIGHT,
            target=RunPhase.IMPLEMENTING,
            reason="preflight passed",
            now=utc_now + timedelta(seconds=1),
            event_id=uuid4(),
        )


def test_transition_rejects_stale_expected_state(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now + timedelta(seconds=1),
        event_id=uuid4(),
    )
    with pytest.raises(InvalidRunTransitionError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.PREFLIGHT,
            target=RunPhase.IMPLEMENTING,
            reason="stale retry",
            now=utc_now + timedelta(seconds=2),
            event_id=uuid4(),
        )


def test_transition_rejects_non_identical_event_reuse(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    event_id = uuid4()
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now + timedelta(seconds=1),
        event_id=event_id,
    )
    with pytest.raises(DuplicateEventError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.PREFLIGHT,
            target=RunPhase.IMPLEMENTING,
            reason="a different reason entirely",
            now=utc_now + timedelta(seconds=1),
            event_id=event_id,
        )


def test_load_repairs_missing_events_mirror(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    before = state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    events_path = state_store._events_path(manifest.slice_id)
    events_path.unlink()
    assert not events_path.exists()
    loaded = state_store.load(manifest.slice_id, manifest=manifest)
    assert loaded == before
    assert events_path.exists()
    assert events_path.read_text(encoding="utf-8").strip() != ""


def test_load_repairs_stale_events_mirror(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    before = state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    events_path = state_store._events_path(manifest.slice_id)
    events_path.write_bytes(b'{"stale": true}\n')
    loaded = state_store.load(manifest.slice_id, manifest=manifest)
    assert loaded == before
    assert events_path.read_bytes() != b'{"stale": true}\n'


def test_load_recovers_from_stale_temp_file(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    before = state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    state_path = state_store._state_path(manifest.slice_id)
    tmp_path = state_path.with_name(state_path.name + ".tmp")
    tmp_path.write_bytes(b"not valid json at all")
    loaded = state_store.load(manifest.slice_id, manifest=manifest)
    assert loaded == before


def test_load_rejects_invalid_json(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    state_path = state_store._state_path(manifest.slice_id)
    state_path.write_bytes(b"not valid json at all")
    with pytest.raises(CorruptRunStateError):
        state_store.load(manifest.slice_id, manifest=manifest)


def test_seventh_claude_pass_becomes_human_required(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    tick = 1
    record = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
    )
    tick += 1
    for pass_number in range(1, manifest.max_claude_passes + 2):
        source = RunPhase.IMPLEMENTING if pass_number == 1 else RunPhase.REMEDIATING
        record = state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=source,
            target=RunPhase.VERIFYING,
            reason=f"pass {pass_number} complete",
            now=utc_now + timedelta(seconds=tick),
            event_id=uuid4(),
            claude_pass_increment=1,
        )
        tick += 1
        if pass_number <= manifest.max_claude_passes:
            assert record.current_state == RunPhase.VERIFYING
            assert record.claude_passes == pass_number
            record = state_store.transition(
                manifest.slice_id,
                manifest=manifest,
                expected=RunPhase.VERIFYING,
                target=RunPhase.REMEDIATING,
                reason="findings outstanding",
                now=utc_now + timedelta(seconds=tick),
                event_id=uuid4(),
            )
            tick += 1
        else:
            assert record.current_state == RunPhase.HUMAN_REQUIRED
            assert record.claude_passes == manifest.max_claude_passes + 1


def test_third_repeated_finding_becomes_human_required(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    tick = 1
    record = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
    )
    tick += 1
    record = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.IMPLEMENTING,
        target=RunPhase.VERIFYING,
        reason="implementation complete",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
        claude_pass_increment=1,
    )
    tick += 1
    for occurrence in range(1, manifest.repeated_finding_limit + 1):
        record = state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.VERIFYING,
            target=RunPhase.REVIEWING,
            reason="gates passed",
            now=utc_now + timedelta(seconds=tick),
            event_id=uuid4(),
        )
        tick += 1
        record = state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.REVIEWING,
            target=RunPhase.REMEDIATING,
            reason=f"finding occurrence {occurrence}",
            now=utc_now + timedelta(seconds=tick),
            event_id=uuid4(),
            finding_fingerprints=(FINGERPRINT,),
        )
        tick += 1
        if occurrence < manifest.repeated_finding_limit:
            assert record.current_state == RunPhase.REMEDIATING
            record = state_store.transition(
                manifest.slice_id,
                manifest=manifest,
                expected=RunPhase.REMEDIATING,
                target=RunPhase.VERIFYING,
                reason="remediation pass complete",
                now=utc_now + timedelta(seconds=tick),
                event_id=uuid4(),
                claude_pass_increment=1,
            )
            tick += 1
        else:
            assert record.current_state == RunPhase.HUMAN_REQUIRED
            assert record.finding_counts[FINGERPRINT] == manifest.repeated_finding_limit


def test_candidate_commit_preserves_identical_manifest_candidate(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    tick = 1
    for expected, target, reason in (
        (RunPhase.PREFLIGHT, RunPhase.IMPLEMENTING, "preflight passed"),
        (RunPhase.IMPLEMENTING, RunPhase.VERIFYING, "implementation complete"),
        (RunPhase.VERIFYING, RunPhase.REVIEWING, "gates passed"),
        (RunPhase.REVIEWING, RunPhase.COMMITTING, "review approved"),
    ):
        record = state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=expected,
            target=target,
            reason=reason,
            now=utc_now + timedelta(seconds=tick),
            event_id=uuid4(),
        )
        tick += 1
    record = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.COMMITTING,
        target=RunPhase.AWAITING_COWORK,
        reason="commit and push complete",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
        candidate_commit=manifest.candidate_commit,
    )
    assert record.candidate_commit == manifest.candidate_commit


def test_exact_replay_of_ceiling_overridden_transition_is_idempotent(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    ceiling_manifest = manifest.model_copy(update={"max_claude_passes": 1})
    state_store.initialize(ceiling_manifest, now=utc_now, run_id=RUN_ID)
    tick = 1
    state_store.transition(
        ceiling_manifest.slice_id,
        manifest=ceiling_manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
    )
    tick += 1
    state_store.transition(
        ceiling_manifest.slice_id,
        manifest=ceiling_manifest,
        expected=RunPhase.IMPLEMENTING,
        target=RunPhase.VERIFYING,
        reason="pass 1 complete",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
        claude_pass_increment=1,
    )
    tick += 1
    state_store.transition(
        ceiling_manifest.slice_id,
        manifest=ceiling_manifest,
        expected=RunPhase.VERIFYING,
        target=RunPhase.REMEDIATING,
        reason="findings outstanding",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
    )
    tick += 1
    ceiling_event_id = uuid4()
    ceiling_now = utc_now + timedelta(seconds=tick)
    first = state_store.transition(
        ceiling_manifest.slice_id,
        manifest=ceiling_manifest,
        expected=RunPhase.REMEDIATING,
        target=RunPhase.VERIFYING,
        reason="pass 2 complete",
        now=ceiling_now,
        event_id=ceiling_event_id,
        claude_pass_increment=1,
    )
    assert first.current_state == RunPhase.HUMAN_REQUIRED

    replay = state_store.transition(
        ceiling_manifest.slice_id,
        manifest=ceiling_manifest,
        expected=RunPhase.REMEDIATING,
        target=RunPhase.VERIFYING,
        reason="pass 2 complete",
        now=ceiling_now,
        event_id=ceiling_event_id,
        claude_pass_increment=1,
    )
    assert replay == first
    assert len(replay.events) == len(first.events)


def test_replay_with_different_claude_pass_increment_raises_duplicate(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now + timedelta(seconds=1),
        event_id=uuid4(),
    )
    event_id = uuid4()
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.IMPLEMENTING,
        target=RunPhase.VERIFYING,
        reason="implementation complete",
        now=utc_now + timedelta(seconds=2),
        event_id=event_id,
        claude_pass_increment=1,
    )
    with pytest.raises(DuplicateEventError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.IMPLEMENTING,
            target=RunPhase.VERIFYING,
            reason="implementation complete",
            now=utc_now + timedelta(seconds=2),
            event_id=event_id,
            claude_pass_increment=0,
        )


def test_replay_with_drifted_manifest_raises_invalid_transition_before_replay(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    event_id = uuid4()
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now + timedelta(seconds=1),
        event_id=event_id,
    )
    drifted_raw = valid_manifest_dict()
    drifted_raw["objective"] = "A materially different objective."
    drifted_manifest = SliceManifest.model_validate(drifted_raw)
    with pytest.raises(InvalidRunTransitionError):
        state_store.transition(
            manifest.slice_id,
            manifest=drifted_manifest,
            expected=RunPhase.PREFLIGHT,
            target=RunPhase.IMPLEMENTING,
            reason="preflight passed",
            now=utc_now + timedelta(seconds=1),
            event_id=event_id,
        )


def test_replay_with_different_finding_fingerprints_raises_duplicate(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    tick = 1
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
    )
    tick += 1
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.IMPLEMENTING,
        target=RunPhase.VERIFYING,
        reason="implementation complete",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
        claude_pass_increment=1,
    )
    tick += 1
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.VERIFYING,
        target=RunPhase.REVIEWING,
        reason="gates passed",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
    )
    tick += 1
    event_id = uuid4()
    now = utc_now + timedelta(seconds=tick)
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.REVIEWING,
        target=RunPhase.REMEDIATING,
        reason="finding occurrence 1",
        now=now,
        event_id=event_id,
        finding_fingerprints=(FINGERPRINT,),
    )
    with pytest.raises(DuplicateEventError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.REVIEWING,
            target=RunPhase.REMEDIATING,
            reason="finding occurrence 1",
            now=now,
            event_id=event_id,
            finding_fingerprints=("b" * 64,),
        )


def test_replay_with_different_candidate_commit_raises_duplicate(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    tick = 1
    for expected, target, reason in (
        (RunPhase.PREFLIGHT, RunPhase.IMPLEMENTING, "preflight passed"),
        (RunPhase.IMPLEMENTING, RunPhase.VERIFYING, "implementation complete"),
        (RunPhase.VERIFYING, RunPhase.REVIEWING, "gates passed"),
        (RunPhase.REVIEWING, RunPhase.COMMITTING, "review approved"),
    ):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=expected,
            target=target,
            reason=reason,
            now=utc_now + timedelta(seconds=tick),
            event_id=uuid4(),
        )
        tick += 1
    event_id = uuid4()
    now = utc_now + timedelta(seconds=tick)
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.COMMITTING,
        target=RunPhase.AWAITING_COWORK,
        reason="commit and push complete",
        now=now,
        event_id=event_id,
        candidate_commit=manifest.candidate_commit,
    )
    with pytest.raises(DuplicateEventError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.COMMITTING,
            target=RunPhase.AWAITING_COWORK,
            reason="commit and push complete",
            now=now,
            event_id=event_id,
            candidate_commit="abc1234",
        )


def test_candidate_commit_rejected_on_wrong_edge(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    with pytest.raises(InvalidRunTransitionError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.PREFLIGHT,
            target=RunPhase.IMPLEMENTING,
            reason="preflight passed",
            now=utc_now + timedelta(seconds=1),
            event_id=uuid4(),
            candidate_commit="fbee3da",
        )


def test_second_committing_transition_replaces_prior_candidate_commit(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    tick = 1
    for expected, target, reason in (
        (RunPhase.PREFLIGHT, RunPhase.IMPLEMENTING, "preflight passed"),
        (RunPhase.IMPLEMENTING, RunPhase.VERIFYING, "implementation complete"),
        (RunPhase.VERIFYING, RunPhase.REVIEWING, "gates passed"),
        (RunPhase.REVIEWING, RunPhase.COMMITTING, "review approved"),
    ):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=expected,
            target=target,
            reason=reason,
            now=utc_now + timedelta(seconds=tick),
            event_id=uuid4(),
        )
        tick += 1
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.COMMITTING,
        target=RunPhase.AWAITING_COWORK,
        reason="commit and push complete",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
        candidate_commit=manifest.candidate_commit,
    )
    tick += 1
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.AWAITING_COWORK,
        target=RunPhase.REMEDIATING,
        reason="cowork requested revisions",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
        finding_fingerprints=(FINGERPRINT,),
    )
    tick += 1
    for expected, target, reason, kwargs in (
        (
            RunPhase.REMEDIATING,
            RunPhase.VERIFYING,
            "remediation pass complete",
            {"claude_pass_increment": 1},
        ),
        (RunPhase.VERIFYING, RunPhase.REVIEWING, "gates passed again", {}),
        (RunPhase.REVIEWING, RunPhase.COMMITTING, "review approved again", {}),
    ):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=expected,
            target=target,
            reason=reason,
            now=utc_now + timedelta(seconds=tick),
            event_id=uuid4(),
            **kwargs,
        )
        tick += 1
    new_candidate_commit = "c0ffee1"
    record = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.COMMITTING,
        target=RunPhase.AWAITING_COWORK,
        reason="remediation commit and push complete",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
        candidate_commit=new_candidate_commit,
    )
    assert record.candidate_commit == new_candidate_commit
    assert record.candidate_commit != manifest.candidate_commit


def test_committing_transition_rejects_none_candidate_commit(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    tick = 1
    for expected, target, reason in (
        (RunPhase.PREFLIGHT, RunPhase.IMPLEMENTING, "preflight passed"),
        (RunPhase.IMPLEMENTING, RunPhase.VERIFYING, "implementation complete"),
        (RunPhase.VERIFYING, RunPhase.REVIEWING, "gates passed"),
        (RunPhase.REVIEWING, RunPhase.COMMITTING, "review approved"),
    ):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=expected,
            target=target,
            reason=reason,
            now=utc_now + timedelta(seconds=tick),
            event_id=uuid4(),
        )
        tick += 1
    before = state_store.load(manifest.slice_id, manifest=manifest)
    with pytest.raises(InvalidRunTransitionError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.COMMITTING,
            target=RunPhase.AWAITING_COWORK,
            reason="commit and push complete",
            now=utc_now + timedelta(seconds=tick),
            event_id=uuid4(),
        )
    assert state_store.load(manifest.slice_id, manifest=manifest) == before


def test_malformed_finding_fingerprint_rejected_without_mutation(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    tick = 1
    for expected, target, reason in (
        (RunPhase.PREFLIGHT, RunPhase.IMPLEMENTING, "preflight passed"),
        (RunPhase.IMPLEMENTING, RunPhase.VERIFYING, "implementation complete"),
        (RunPhase.VERIFYING, RunPhase.REVIEWING, "gates passed"),
    ):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=expected,
            target=target,
            reason=reason,
            now=utc_now + timedelta(seconds=tick),
            event_id=uuid4(),
        )
        tick += 1
    before = state_store.load(manifest.slice_id, manifest=manifest)
    with pytest.raises(InvalidRunTransitionError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.REVIEWING,
            target=RunPhase.REMEDIATING,
            reason="finding reported",
            now=utc_now + timedelta(seconds=tick),
            event_id=uuid4(),
            finding_fingerprints=("not-a-valid-fingerprint",),
        )
    assert state_store.load(manifest.slice_id, manifest=manifest) == before
