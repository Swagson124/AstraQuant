from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from tradebot.automation.models import HumanRequest, RunPhase, SliceManifest, UsageRecord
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


def _write_human_request(state_store: RunStateStore, manifest: SliceManifest) -> str:
    request = HumanRequest(
        blocker="Autonomous remediation ceiling reached.",
        recommendation="Use one Codex Ultra adjudication.",
        alternative="Stop the project loop.",
        recommendation_risk="Consumes one high-reasoning review call.",
        alternative_risk="Delays the project without resolving the finding.",
        target="automation remediation decision",
        accepted_responses=("APPROVE ADJUDICATION", "STOP"),
    )
    path = state_store._run_dir(manifest.slice_id) / "human-request.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(request.model_dump_json(), encoding="utf-8")
    return f".agent-loop/{manifest.slice_id}/human-request.json"


def _usage(utc_now, *, turns: int = 2) -> UsageRecord:
    return UsageRecord(
        participant="claude",
        model="sonnet",
        effort="medium",
        turns=turns,
        started_at=utc_now,
        completed_at=utc_now + timedelta(seconds=30),
        packet_sha256="a" * 64,
        result_sha256="b" * 64,
    )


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


def test_third_remediation_pass_becomes_needs_human(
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
    max_total_passes = 1 + manifest.max_remediation_passes
    evidence_path = _write_human_request(state_store, manifest)
    for pass_number in range(1, max_total_passes + 2):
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
            evidence_path=evidence_path if pass_number > max_total_passes else None,
        )
        tick += 1
        if pass_number <= max_total_passes:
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
            assert record.current_state == RunPhase.NEEDS_HUMAN
            assert record.claude_passes == max_total_passes + 1


def test_null_remediation_pass_limit_allows_provider_quota_only_continuation(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    unbounded = manifest.model_copy(update={"max_remediation_passes": None})
    state_store.initialize(unbounded, now=utc_now, run_id=RUN_ID)
    tick = 1
    state_store.transition(
        unbounded.slice_id,
        manifest=unbounded,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
    )
    tick += 1

    for pass_number in range(1, 13):
        source = RunPhase.IMPLEMENTING if pass_number == 1 else RunPhase.REMEDIATING
        record = state_store.transition(
            unbounded.slice_id,
            manifest=unbounded,
            expected=source,
            target=RunPhase.VERIFYING,
            reason=f"pass {pass_number} complete",
            now=utc_now + timedelta(seconds=tick),
            event_id=uuid4(),
            claude_pass_increment=1,
        )
        tick += 1
        assert record.current_state == RunPhase.VERIFYING
        assert record.claude_passes == pass_number
        if pass_number < 12:
            state_store.transition(
                unbounded.slice_id,
                manifest=unbounded,
                expected=RunPhase.VERIFYING,
                target=RunPhase.REMEDIATING,
                reason="distinct findings remain",
                now=utc_now + timedelta(seconds=tick),
                event_id=uuid4(),
            )
            tick += 1


def test_second_repeated_finding_becomes_needs_human(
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
    evidence_path = _write_human_request(state_store, manifest)
    for occurrence in range(1, manifest.same_finding_limit + 1):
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
            evidence_path=evidence_path if occurrence == manifest.same_finding_limit else None,
        )
        tick += 1
        if occurrence < manifest.same_finding_limit:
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
            assert record.current_state == RunPhase.NEEDS_HUMAN
            assert record.finding_counts[FINGERPRINT] == manifest.same_finding_limit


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
    ceiling_manifest = manifest.model_copy(update={"max_remediation_passes": 1})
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
    state_store.transition(
        ceiling_manifest.slice_id,
        manifest=ceiling_manifest,
        expected=RunPhase.REMEDIATING,
        target=RunPhase.VERIFYING,
        reason="pass 2 complete",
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
        reason="findings still outstanding",
        now=utc_now + timedelta(seconds=tick),
        event_id=uuid4(),
    )
    tick += 1
    ceiling_event_id = uuid4()
    ceiling_now = utc_now + timedelta(seconds=tick)
    evidence_path = _write_human_request(state_store, ceiling_manifest)
    first = state_store.transition(
        ceiling_manifest.slice_id,
        manifest=ceiling_manifest,
        expected=RunPhase.REMEDIATING,
        target=RunPhase.VERIFYING,
        reason="pass 3 complete",
        now=ceiling_now,
        event_id=ceiling_event_id,
        claude_pass_increment=1,
        evidence_path=evidence_path,
    )
    assert first.current_state == RunPhase.NEEDS_HUMAN

    replay = state_store.transition(
        ceiling_manifest.slice_id,
        manifest=ceiling_manifest,
        expected=RunPhase.REMEDIATING,
        target=RunPhase.VERIFYING,
        reason="pass 3 complete",
        now=ceiling_now,
        event_id=ceiling_event_id,
        claude_pass_increment=1,
        evidence_path=evidence_path,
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


def test_quota_pause_stores_resume_state_and_retry_at(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    retry_at = utc_now + timedelta(minutes=30)
    record = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now + timedelta(seconds=1),
        event_id=uuid4(),
    )
    quota_event_id = uuid4()
    usage = _usage(utc_now)
    record = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.IMPLEMENTING,
        target=RunPhase.WAITING_FOR_QUOTA,
        reason="provider quota exhausted",
        now=utc_now + timedelta(seconds=2),
        event_id=quota_event_id,
        retry_at=retry_at,
        usage=usage,
    )
    assert record.current_state == RunPhase.WAITING_FOR_QUOTA
    assert record.resume_state == RunPhase.IMPLEMENTING
    assert record.next_attempt_at == retry_at
    replay = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.IMPLEMENTING,
        target=RunPhase.WAITING_FOR_QUOTA,
        reason="provider quota exhausted",
        now=utc_now + timedelta(seconds=2),
        event_id=quota_event_id,
        retry_at=retry_at,
        usage=usage,
    )
    assert replay == record
    assert replay.usage_records == (usage,)


def test_quota_pause_without_retry_at_rejected(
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
            expected=RunPhase.IMPLEMENTING,
            target=RunPhase.WAITING_FOR_QUOTA,
            reason="provider quota exhausted",
            now=utc_now + timedelta(seconds=2),
            event_id=uuid4(),
        )


@pytest.mark.parametrize(
    "retry_at",
    [
        datetime(2026, 7, 26, 12),
        datetime(2026, 7, 26, 12, tzinfo=UTC),
    ],
)
def test_quota_pause_rejects_non_utc_or_non_future_retry(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
    retry_at: datetime,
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
            expected=RunPhase.IMPLEMENTING,
            target=RunPhase.WAITING_FOR_QUOTA,
            reason="invalid retry timestamp",
            now=utc_now + timedelta(seconds=2),
            event_id=uuid4(),
            retry_at=retry_at,
        )


def test_quota_resume_before_retry_time_is_rejected(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    retry_at = utc_now + timedelta(minutes=30)
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now + timedelta(seconds=1),
        event_id=uuid4(),
    )
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.IMPLEMENTING,
        target=RunPhase.WAITING_FOR_QUOTA,
        reason="provider quota exhausted",
        now=utc_now + timedelta(seconds=2),
        event_id=uuid4(),
        retry_at=retry_at,
    )
    with pytest.raises(InvalidRunTransitionError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.WAITING_FOR_QUOTA,
            target=RunPhase.IMPLEMENTING,
            reason="premature resume",
            now=utc_now + timedelta(seconds=3),
            event_id=uuid4(),
        )


def test_quota_resume_clears_resume_state_and_requires_matching_target(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    retry_at = utc_now + timedelta(minutes=30)
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now + timedelta(seconds=1),
        event_id=uuid4(),
    )
    state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.IMPLEMENTING,
        target=RunPhase.WAITING_FOR_QUOTA,
        reason="provider quota exhausted",
        now=utc_now + timedelta(seconds=2),
        event_id=uuid4(),
        retry_at=retry_at,
    )
    with pytest.raises(InvalidRunTransitionError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.WAITING_FOR_QUOTA,
            target=RunPhase.REVIEWING,
            reason="resume attempt targets wrong state",
            now=utc_now + timedelta(seconds=3),
            event_id=uuid4(),
        )
    record = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.WAITING_FOR_QUOTA,
        target=RunPhase.IMPLEMENTING,
        reason="quota restored",
        now=retry_at + timedelta(seconds=1),
        event_id=uuid4(),
    )
    assert record.current_state == RunPhase.IMPLEMENTING
    assert record.resume_state is None
    assert record.next_attempt_at is None


def test_usage_record_replay_is_idempotent_and_drift_is_rejected(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    event_id = uuid4()
    transition_now = utc_now + timedelta(minutes=1)
    usage = _usage(utc_now)
    first = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="bounded planning complete",
        now=transition_now,
        event_id=event_id,
        usage=usage,
    )
    replay = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="bounded planning complete",
        now=transition_now,
        event_id=event_id,
        usage=usage,
    )
    assert replay == first
    assert replay.usage_records == (usage,)
    assert state_store.load(manifest.slice_id, manifest=manifest) == first

    with pytest.raises(DuplicateEventError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.PREFLIGHT,
            target=RunPhase.IMPLEMENTING,
            reason="bounded planning complete",
            now=transition_now,
            event_id=event_id,
            usage=_usage(utc_now, turns=3),
        )
    assert state_store.load(manifest.slice_id, manifest=manifest) == first


def test_needs_human_requires_evidence_path(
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
            target=RunPhase.NEEDS_HUMAN,
            reason="ambiguous requirement",
            now=utc_now + timedelta(seconds=1),
            event_id=uuid4(),
        )


def test_needs_human_rejects_missing_or_noncanonical_artifact(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    for evidence_path in (
        f".agent-loop/{manifest.slice_id}/missing.json",
        "../human-request.json",
    ):
        with pytest.raises(InvalidRunTransitionError):
            state_store.transition(
                manifest.slice_id,
                manifest=manifest,
                expected=RunPhase.PREFLIGHT,
                target=RunPhase.NEEDS_HUMAN,
                reason="invalid human artifact",
                now=utc_now + timedelta(seconds=1),
                event_id=uuid4(),
                evidence_path=evidence_path,
            )


def test_needs_human_rejects_malformed_canonical_artifact(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    artifact = state_store._run_dir(manifest.slice_id) / "human-request.json"
    artifact.write_text('{"blocker":"incomplete"}', encoding="utf-8")
    with pytest.raises(InvalidRunTransitionError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.PREFLIGHT,
            target=RunPhase.NEEDS_HUMAN,
            reason="malformed human artifact",
            now=utc_now + timedelta(seconds=1),
            event_id=uuid4(),
            evidence_path=f".agent-loop/{manifest.slice_id}/human-request.json",
        )


def test_needs_human_with_evidence_path_succeeds(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now,
) -> None:
    state_store.initialize(manifest, now=utc_now, run_id=RUN_ID)
    evidence_path = _write_human_request(state_store, manifest)
    record = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.NEEDS_HUMAN,
        reason="ambiguous requirement",
        now=utc_now + timedelta(seconds=1),
        event_id=uuid4(),
        evidence_path=evidence_path,
    )
    assert record.current_state == RunPhase.NEEDS_HUMAN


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
