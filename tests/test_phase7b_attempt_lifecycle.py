"""Tests for tradebot.execution.admission.phase7b_attempt_store: Slice 2's
persistence layer and T0-T3 risk-evaluation-attempt lifecycle, built over
Slice 1's production schema (phase7b_schema.py).

Exercises the real, approved risk_evaluation_attempts/risk_evaluation_evidence
triggers through the new runtime repository/unit-of-work code (never
mocked) — a production behavioral regression for those triggers, not just
the standalone preflight manifest.
"""

from __future__ import annotations

import sqlite3
import subprocess
import sys
import textwrap
from datetime import UTC, datetime

import pytest

from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission import phase7b_schema as p
from tradebot.execution.admission.phase7b_attempt_store import Phase7BAttemptStore
from tradebot.execution.admission.phase7b_models import (
    AcquisitionEvidenceInput,
    AcquisitionResult,
    AttemptBlockedByHoldError,
    AttemptNotFoundError,
    AttemptOutcome,
    AttemptOwnershipMismatchError,
    AttemptState,
    EvidenceConflictError,
    FinalizationConflictError,
    InvalidAttemptTransitionError,
)
from tradebot.execution.admission.schema import init_schema

now_epoch_us = p.now_epoch_us
new_id = p.new_id
iso_now = p.iso_now

DEFAULT_LEASE_DURATION_US = 5 * 60 * 1_000_000


@pytest.fixture
def conn(tmp_path) -> sqlite3.Connection:
    c = open_connection(tmp_path / "phase7b_attempts.sqlite3")
    init_schema(c)
    result = p.migrate_phase7b_schema(c)
    assert result == "APPLIED"
    yield c
    c.close()


@pytest.fixture
def store(conn) -> Phase7BAttemptStore:
    return Phase7BAttemptStore(conn)


def seed_trigger(conn, trigger_key: str, trigger_type: str = "strategy_signal") -> None:
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, ?, ?)",
        (new_id("trg-id"), trigger_key, trigger_type, iso_now()),
    )
    # Phase7BUnitOfWork.transaction() (L2) refuses to run on a connection
    # already mid-transaction. Python's sqlite3 module implicitly opens one
    # on the first DML statement and never auto-commits it (legacy
    # transaction control, the default) — every seed helper below must
    # leave the connection clean, exactly as real production callers must.
    conn.commit()


def seed_policy_snapshot(conn, policy_hash: str = "policy-hash-1") -> str:
    conn.execute(
        "INSERT INTO risk_policy_snapshots "
        "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
        "first_recorded_at) VALUES (?, 1, '{}', 1, ?)",
        (policy_hash, iso_now()),
    )
    conn.commit()
    return policy_hash


def seed_active_hold(conn, trigger_key: str) -> None:
    # MIGRATION_ANOMALY (rather than PROVENANCE_CONFLICT) deliberately: it
    # requires observing_attempt_id/observed_terminal_evaluation_id to be
    # NULL (per the table's own CHECK), so it needs no pre-existing
    # risk_evaluation_attempts/risk_decision_evaluation_log rows to satisfy
    # their FOREIGN KEYs. trg_attempt_insert_blocked_by_hold blocks on any
    # ACTIVE hold for the trigger_key regardless of hold_type.
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, trigger_key, reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', ?, 'trigger_relationship_unresolvable', '{}', ?, "
        "'ACTIVE')",
        (new_id("hold"), trigger_key, now_epoch_us()),
    )
    conn.commit()


def make_evidence_input(policy_hash: str, **overrides) -> AcquisitionEvidenceInput:
    started = now_epoch_us()
    fields = dict(
        acquisition_result=AcquisitionResult.SUCCESS,
        retrieval_started_at=started,
        retrieval_completed_at=started + 1,
        external_evidence_hash="hash-1",
        policy_hash=policy_hash,
    )
    fields.update(overrides)
    return AcquisitionEvidenceInput(**fields)


# ---------------------------------------------------------------------------
# T0: claim_attempt
# ---------------------------------------------------------------------------


def test_claim_attempt_creates_claimed_row(conn, store):
    seed_trigger(conn, "trg-1")

    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )

    assert attempt.state == AttemptState.CLAIMED
    assert attempt.trigger_key == "trg-1"
    assert attempt.attempt_number == 1
    assert attempt.ownership_token == "owner-a"
    assert attempt.acquisition_result is None
    assert attempt.finalized_at is None


def test_claim_attempt_replay_by_same_owner_is_idempotent(conn, store):
    seed_trigger(conn, "trg-1")
    first = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )

    second = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )

    assert second == first
    rows = conn.execute(
        "SELECT COUNT(*) AS n FROM risk_evaluation_attempts WHERE trigger_key = 'trg-1'"
    ).fetchone()
    assert rows["n"] == 1


def test_claim_attempt_by_different_owner_while_active_raises_ownership_mismatch(conn, store):
    seed_trigger(conn, "trg-1")
    store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )

    with pytest.raises(AttemptOwnershipMismatchError):
        store.claim_attempt(
            trigger_key="trg-1",
            ownership_token="owner-b",
            lease_duration_us=DEFAULT_LEASE_DURATION_US,
        )


def test_claim_attempt_blocked_by_active_integrity_hold(conn, store):
    seed_trigger(conn, "trg-1")
    seed_active_hold(conn, "trg-1")

    with pytest.raises(AttemptBlockedByHoldError):
        store.claim_attempt(
            trigger_key="trg-1",
            ownership_token="owner-a",
            lease_duration_us=DEFAULT_LEASE_DURATION_US,
        )

    rows = conn.execute(
        "SELECT COUNT(*) AS n FROM risk_evaluation_attempts WHERE trigger_key = 'trg-1'"
    ).fetchone()
    assert rows["n"] == 0


def test_claim_attempt_increments_attempt_number_after_prior_attempt_terminal(conn, store):
    seed_trigger(conn, "trg-1")
    first = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )
    store.abandon_attempt(attempt_id=first.attempt_id)

    second = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-b", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )

    assert second.attempt_number == 2
    assert second.attempt_id != first.attempt_id


def _datetime_to_epoch_us(value: datetime) -> int:
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    delta = value - epoch
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def test_claim_attempt_stamps_claimed_at_from_an_injected_evaluated_at(conn, store):
    """Task 5D Critical 1 remediation: T0's `claimed_at`/`lease_expires_at`
    must agree with an explicit caller-supplied historical `evaluated_at`
    (RiskContextService's own trusted event time) rather than the real
    wall clock the claim genuinely ran at. Omitting `evaluated_at`
    preserves the exact pre-existing real-wall-clock behavior (see the
    companion default-preserved test below)."""
    seed_trigger(conn, "trg-1")
    injected = datetime(2021, 3, 4, 5, 6, 7, tzinfo=UTC)

    attempt = store.claim_attempt(
        trigger_key="trg-1",
        ownership_token="owner-a",
        lease_duration_us=DEFAULT_LEASE_DURATION_US,
        evaluated_at=injected,
    )

    assert attempt.claimed_at == _datetime_to_epoch_us(injected)
    assert attempt.lease_expires_at == _datetime_to_epoch_us(injected) + DEFAULT_LEASE_DURATION_US


def test_claim_attempt_defaults_to_the_real_wall_clock_when_evaluated_at_is_omitted(conn, store):
    seed_trigger(conn, "trg-1")
    before = now_epoch_us()

    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )
    after = now_epoch_us()

    assert before <= attempt.claimed_at <= after


# ---------------------------------------------------------------------------
# T1: record_acquisition_evidence
# ---------------------------------------------------------------------------


def test_record_acquisition_evidence_transitions_to_external_evidence_complete(conn, store):
    seed_trigger(conn, "trg-1")
    policy_hash = seed_policy_snapshot(conn)
    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )

    updated = store.record_acquisition_evidence(
        attempt_id=attempt.attempt_id, evidence=make_evidence_input(policy_hash)
    )

    assert updated.state == AttemptState.EXTERNAL_EVIDENCE_COMPLETE
    assert updated.acquisition_result == AcquisitionResult.SUCCESS
    assert updated.counts_toward_evidence_limit == 1
    evidence = store.get_evidence(attempt.attempt_id)
    assert evidence is not None
    assert evidence.acquisition_result == AcquisitionResult.SUCCESS


def test_record_acquisition_evidence_replay_with_identical_evidence_is_idempotent(conn, store):
    seed_trigger(conn, "trg-1")
    policy_hash = seed_policy_snapshot(conn)
    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )
    evidence_input = make_evidence_input(policy_hash)
    store.record_acquisition_evidence(attempt_id=attempt.attempt_id, evidence=evidence_input)

    replayed = store.record_acquisition_evidence(
        attempt_id=attempt.attempt_id, evidence=evidence_input
    )

    assert replayed.state == AttemptState.EXTERNAL_EVIDENCE_COMPLETE
    rows = conn.execute(
        "SELECT COUNT(*) AS n FROM risk_evaluation_evidence WHERE attempt_id = ?",
        (attempt.attempt_id,),
    ).fetchone()
    assert rows["n"] == 1


def test_record_acquisition_evidence_conflicting_replay_raises(conn, store):
    seed_trigger(conn, "trg-1")
    policy_hash = seed_policy_snapshot(conn)
    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )
    store.record_acquisition_evidence(
        attempt_id=attempt.attempt_id,
        evidence=make_evidence_input(policy_hash, external_evidence_hash="hash-1"),
    )

    with pytest.raises(EvidenceConflictError):
        store.record_acquisition_evidence(
            attempt_id=attempt.attempt_id,
            evidence=make_evidence_input(policy_hash, external_evidence_hash="hash-DIFFERENT"),
        )


def test_record_acquisition_evidence_unknown_attempt_raises_not_found(conn, store):
    policy_hash = seed_policy_snapshot(conn)

    with pytest.raises(AttemptNotFoundError):
        store.record_acquisition_evidence(
            attempt_id="att-does-not-exist", evidence=make_evidence_input(policy_hash)
        )


def test_record_acquisition_evidence_on_non_claimed_attempt_raises_invalid_transition(conn, store):
    seed_trigger(conn, "trg-1")
    policy_hash = seed_policy_snapshot(conn)
    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )
    store.abandon_attempt(attempt_id=attempt.attempt_id)

    with pytest.raises(InvalidAttemptTransitionError):
        store.record_acquisition_evidence(
            attempt_id=attempt.attempt_id, evidence=make_evidence_input(policy_hash)
        )


def test_record_acquisition_evidence_stamps_evidence_completed_at_from_an_injected_evaluated_at(
    conn, store
):
    """Task 5D Critical 1 remediation: T1's `evidence_completed_at` must
    agree with an explicit caller-supplied historical `evaluated_at`
    rather than the real wall clock evidence recording genuinely ran at."""
    seed_trigger(conn, "trg-1")
    policy_hash = seed_policy_snapshot(conn)
    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )
    injected = datetime(2021, 3, 4, 5, 6, 7, tzinfo=UTC)
    injected_us = _datetime_to_epoch_us(injected)

    store.record_acquisition_evidence(
        attempt_id=attempt.attempt_id,
        evidence=make_evidence_input(
            policy_hash, retrieval_started_at=injected_us, retrieval_completed_at=injected_us
        ),
        evaluated_at=injected,
    )

    evidence = store.get_evidence(attempt.attempt_id)
    assert evidence.evidence_completed_at == _datetime_to_epoch_us(injected)


def test_evidence_insert_and_state_transition_are_atomic_on_failure(conn, store):
    """If the state-transition write fails after the evidence row has
    already been inserted in the same transaction, both must roll back —
    never a durable evidence row for an attempt stuck at CLAIMED."""
    from tradebot.execution.admission.phase7b_attempt_store import EvidenceRepository
    from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork

    seed_trigger(conn, "trg-1")
    policy_hash = seed_policy_snapshot(conn)
    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )
    evidence_input = make_evidence_input(policy_hash)

    uow = Phase7BUnitOfWork(conn)
    with pytest.raises(sqlite3.IntegrityError):
        with uow.transaction() as c:
            EvidenceRepository().insert(c, attempt.attempt_id, evidence_input)
            # Simulates a failure occurring after evidence is durably
            # written but before the attempt's state transition commits —
            # violates risk_evaluation_attempts' own state CHECK.
            c.execute(
                "UPDATE risk_evaluation_attempts SET state = 'NOT_A_REAL_STATE' "
                "WHERE attempt_id = ?",
                (attempt.attempt_id,),
            )

    assert store.get_evidence(attempt.attempt_id) is None
    reloaded = store.get_attempt(attempt.attempt_id)
    assert reloaded.state == AttemptState.CLAIMED


# ---------------------------------------------------------------------------
# Finalization: commit / fail / abandon
# ---------------------------------------------------------------------------


def _claim_and_complete_evidence(
    conn, store, trigger_key="trg-1", owner="owner-a", **evidence_overrides
):
    seed_trigger(conn, trigger_key)
    policy_hash = seed_policy_snapshot(conn)
    attempt = store.claim_attempt(
        trigger_key=trigger_key, ownership_token=owner, lease_duration_us=DEFAULT_LEASE_DURATION_US
    )
    return store.record_acquisition_evidence(
        attempt_id=attempt.attempt_id,
        evidence=make_evidence_input(policy_hash, **evidence_overrides),
    )


def test_commit_attempt_happy_path(conn, store):
    attempt = _claim_and_complete_evidence(conn, store)

    committed = store.commit_attempt(attempt_id=attempt.attempt_id, outcome=AttemptOutcome.ADMITTED)

    assert committed.state == AttemptState.COMMITTED
    assert committed.outcome == AttemptOutcome.ADMITTED
    assert committed.finalized_at is not None


def test_commit_attempt_stamps_finalized_at_from_an_injected_evaluated_at(conn, store):
    """Task 5D Critical 1 remediation: T3's `finalized_at` must agree with
    an explicit caller-supplied historical `evaluated_at` rather than the
    real wall clock finalization genuinely ran at."""
    attempt = _claim_and_complete_evidence(conn, store)
    injected = datetime(2021, 3, 4, 5, 6, 7, tzinfo=UTC)

    committed = store.commit_attempt(
        attempt_id=attempt.attempt_id, outcome=AttemptOutcome.ADMITTED, evaluated_at=injected
    )

    assert committed.finalized_at == _datetime_to_epoch_us(injected)


def test_commit_attempt_from_claimed_raises_invalid_transition(conn, store):
    seed_trigger(conn, "trg-1")
    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )

    with pytest.raises(InvalidAttemptTransitionError):
        store.commit_attempt(attempt_id=attempt.attempt_id, outcome=AttemptOutcome.ADMITTED)


def test_commit_attempt_with_non_success_acquisition_result_raises_invalid_transition(conn, store):
    attempt = _claim_and_complete_evidence(
        conn, store, acquisition_result=AcquisitionResult.BROKER_TIMEOUT
    )

    with pytest.raises(InvalidAttemptTransitionError):
        store.commit_attempt(attempt_id=attempt.attempt_id, outcome=AttemptOutcome.ADMITTED)


def test_commit_attempt_replay_with_identical_outcome_is_idempotent(conn, store):
    attempt = _claim_and_complete_evidence(conn, store)
    first = store.commit_attempt(attempt_id=attempt.attempt_id, outcome=AttemptOutcome.ADMITTED)

    second = store.commit_attempt(attempt_id=attempt.attempt_id, outcome=AttemptOutcome.ADMITTED)

    assert second == first


def test_commit_attempt_conflicting_replay_raises(conn, store):
    attempt = _claim_and_complete_evidence(conn, store)
    store.commit_attempt(attempt_id=attempt.attempt_id, outcome=AttemptOutcome.ADMITTED)

    with pytest.raises(FinalizationConflictError):
        store.commit_attempt(attempt_id=attempt.attempt_id, outcome=AttemptOutcome.FINAL_IGNORED)


def test_fail_attempt_happy_path(conn, store):
    attempt = _claim_and_complete_evidence(
        conn, store, acquisition_result=AcquisitionResult.BROKER_TIMEOUT
    )

    failed = store.fail_attempt(attempt_id=attempt.attempt_id, failure_reason="broker timed out")

    assert failed.state == AttemptState.FAILED
    assert failed.failure_reason == "broker timed out"
    assert failed.finalized_at is not None


def test_fail_attempt_from_claimed_raises_invalid_transition(conn, store):
    seed_trigger(conn, "trg-1")
    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )

    with pytest.raises(InvalidAttemptTransitionError):
        store.fail_attempt(attempt_id=attempt.attempt_id, failure_reason="too soon")


def test_abandon_attempt_happy_path(conn, store):
    seed_trigger(conn, "trg-1")
    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )

    abandoned = store.abandon_attempt(attempt_id=attempt.attempt_id, failure_reason="superseded")

    assert abandoned.state == AttemptState.ABANDONED
    assert abandoned.acquisition_result is None
    assert abandoned.counts_toward_evidence_limit == 0
    assert abandoned.finalized_at is not None


def test_abandon_attempt_from_external_evidence_complete_raises_invalid_transition(conn, store):
    """The flagged schema inconsistency: documented and trigger-permitted,
    but schema-unreachable (risk_evaluation_attempts' ABANDONED shape CHECK
    requires acquisition_result IS NULL; trg_acquisition_result_immutable
    forbids ever clearing it once set). Must fail explicitly, not with a
    raw sqlite3.IntegrityError, and without ever writing a change to the
    row."""
    attempt = _claim_and_complete_evidence(conn, store)

    with pytest.raises(InvalidAttemptTransitionError, match="schema-unreachable"):
        store.abandon_attempt(attempt_id=attempt.attempt_id)

    reloaded = store.get_attempt(attempt.attempt_id)
    assert reloaded.state == AttemptState.EXTERNAL_EVIDENCE_COMPLETE
    assert reloaded.acquisition_result == AcquisitionResult.SUCCESS


def test_finalizing_into_a_different_terminal_state_raises_invalid_transition(conn, store):
    attempt = _claim_and_complete_evidence(conn, store)
    store.commit_attempt(attempt_id=attempt.attempt_id, outcome=AttemptOutcome.ADMITTED)

    with pytest.raises(InvalidAttemptTransitionError):
        store.fail_attempt(attempt_id=attempt.attempt_id, failure_reason="too late")


def test_terminal_row_immutable_trigger_holds_as_defense_in_depth(conn, store):
    """Phase7BAttemptStore's own Python-side check always intercepts a
    finalize call on an already-terminal attempt before any SQL is issued
    (see test_finalizing_into_a_different_terminal_state_raises_invalid_transition)
    — so trg_attempt_terminal_row_immutable is never actually exercised
    through that path. This proves the trigger itself still enforces
    immutability in the production schema when reached directly, i.e. it
    has not been weakened or bypassed by Slice 2's runtime code."""
    attempt = _claim_and_complete_evidence(conn, store)
    store.commit_attempt(attempt_id=attempt.attempt_id, outcome=AttemptOutcome.ADMITTED)

    with pytest.raises(sqlite3.IntegrityError, match="terminal evaluation attempt row"):
        conn.execute(
            "UPDATE risk_evaluation_attempts SET failure_reason = 'tampered' "
            "WHERE attempt_id = ?",
            (attempt.attempt_id,),
        )
    conn.rollback()


# ---------------------------------------------------------------------------
# Restart / reconstruction
# ---------------------------------------------------------------------------


def test_attempt_state_survives_connection_restart(tmp_path):
    db_path = tmp_path / "restart.sqlite3"
    conn1 = open_connection(db_path)
    init_schema(conn1)
    assert p.migrate_phase7b_schema(conn1) == "APPLIED"
    seed_trigger(conn1, "trg-1")
    policy_hash = seed_policy_snapshot(conn1)
    store1 = Phase7BAttemptStore(conn1)
    attempt = store1.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )
    store1.record_acquisition_evidence(
        attempt_id=attempt.attempt_id, evidence=make_evidence_input(policy_hash)
    )
    conn1.close()

    conn2 = open_connection(db_path)
    store2 = Phase7BAttemptStore(conn2)
    reloaded = store2.get_attempt(attempt.attempt_id)
    active = store2.get_active_attempt("trg-1")
    evidence = store2.get_evidence(attempt.attempt_id)
    conn2.close()

    assert reloaded is not None
    assert reloaded.state == AttemptState.EXTERNAL_EVIDENCE_COMPLETE
    assert active is not None and active.attempt_id == attempt.attempt_id
    assert evidence is not None and evidence.acquisition_result == AcquisitionResult.SUCCESS


def test_timestamps_are_microsecond_epoch_within_schema_bounds(conn, store):
    """Guards against a unit-scale mistake (e.g. seconds/milliseconds
    where the schema's CHECK expects microseconds) — the closest Slice 2
    analog to a scaled-quantity mismatch, since risk_evaluation_attempts/
    risk_evaluation_evidence carry no scaled quantity/price/money columns."""
    seed_trigger(conn, "trg-1")
    policy_hash = seed_policy_snapshot(conn)
    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=DEFAULT_LEASE_DURATION_US
    )

    assert p.EPOCH_MIN_US <= attempt.claimed_at <= p.EPOCH_MAX_US
    assert p.EPOCH_MIN_US <= attempt.lease_expires_at <= p.EPOCH_MAX_US
    assert attempt.claimed_at < attempt.lease_expires_at

    updated = store.record_acquisition_evidence(
        attempt_id=attempt.attempt_id, evidence=make_evidence_input(policy_hash)
    )
    committed = store.commit_attempt(attempt_id=updated.attempt_id, outcome=AttemptOutcome.ADMITTED)
    assert p.EPOCH_MIN_US <= committed.finalized_at <= p.EPOCH_MAX_US
    evidence = store.get_evidence(attempt.attempt_id)
    assert p.EPOCH_MIN_US <= evidence.evidence_completed_at <= p.EPOCH_MAX_US


# ---------------------------------------------------------------------------
# Optimized (python -O) mode regression
# ---------------------------------------------------------------------------

_OPTIMIZED_SUBPROCESS_SCRIPT = textwrap.dedent("""
    import sys
    import tempfile
    from pathlib import Path

    if __debug__:
        print("FAIL: __debug__ is True; -O was not honored", file=sys.stderr)
        sys.exit(1)

    from tradebot.core.sqlite_util import open_connection
    from tradebot.execution.admission import phase7b_schema as p
    from tradebot.execution.admission.phase7b_attempt_store import Phase7BAttemptStore
    from tradebot.execution.admission.phase7b_models import (
        AttemptOwnershipMismatchError,
        InvalidAttemptTransitionError,
    )
    from tradebot.execution.admission.schema import init_schema

    db_dir = Path(tempfile.mkdtemp())
    conn = open_connection(db_dir / "optimized.sqlite3")
    init_schema(conn)
    if p.migrate_phase7b_schema(conn) != "APPLIED":
        print("FAIL: unexpected migration result", file=sys.stderr)
        sys.exit(2)

    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES ('trg-id-1', 'trg-1', 'strategy_signal', '2026-01-01T00:00:00+00:00')"
    )
    conn.execute(
        "INSERT INTO risk_policy_snapshots "
        "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
        "first_recorded_at) VALUES ('ph-1', 1, '{}', 1, '2026-01-01T00:00:00+00:00')"
    )
    conn.commit()

    store = Phase7BAttemptStore(conn)
    attempt = store.claim_attempt(
        trigger_key="trg-1", ownership_token="owner-a", lease_duration_us=300_000_000
    )

    try:
        store.claim_attempt(
            trigger_key="trg-1", ownership_token="owner-b", lease_duration_us=300_000_000
        )
    except AttemptOwnershipMismatchError:
        pass
    else:
        print("FAIL: ownership mismatch was not raised under -O", file=sys.stderr)
        sys.exit(3)

    from tradebot.execution.admission.phase7b_models import (
        AcquisitionEvidenceInput,
        AcquisitionResult,
    )

    started = p.now_epoch_us()
    store.record_acquisition_evidence(
        attempt_id=attempt.attempt_id,
        evidence=AcquisitionEvidenceInput(
            acquisition_result=AcquisitionResult.SUCCESS,
            retrieval_started_at=started,
            retrieval_completed_at=started + 1,
            external_evidence_hash="hash-1",
            policy_hash="ph-1",
        ),
    )

    try:
        store.abandon_attempt(attempt_id=attempt.attempt_id)
    except InvalidAttemptTransitionError:
        pass
    else:
        print("FAIL: schema-unreachable abandon was not rejected under -O", file=sys.stderr)
        sys.exit(4)

    conn.close()
    print("OK")
""")


def test_domain_exceptions_survive_python_dash_o(tmp_path):
    """Regression: Slice 2's safety checks must not rely on `assert`, which
    `python -O` compiles out (__debug__ is False). Runs the production
    module in a real -O subprocess rather than copying its logic here."""
    script_path = tmp_path / "phase7b_attempt_optimized_regression.py"
    script_path.write_text(_OPTIMIZED_SUBPROCESS_SCRIPT, encoding="utf-8")

    result = subprocess.run(
        [sys.executable, "-O", str(script_path)],
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0, (
        "optimized (-O) subprocess regression failed "
        f"(exit code {result.returncode}):\n"
        f"--- stdout ---\n{result.stdout}\n"
        f"--- stderr ---\n{result.stderr}"
    )
    assert "OK" in result.stdout
