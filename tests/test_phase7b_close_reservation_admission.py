"""Phase 7C — Close-Reservation and Protective-Stop Lifecycle.

Tests for `phase7b_close_reservation_store.Phase7BCloseReservationStore`, the
production close-reservation creator/admitter/releaser for both the ordinary
strategy_exit path and the safety-authorized protective_stop path (PROJECT.md
§16, Phase 7C).

No production writer of `position_episodes`, `trigger_integrity_holds`,
`hold_safety_authorizations`, or `safety_consumption_evidence` exists yet
anywhere in this repository (position-episode opening is deferred, per Slice
3's own precedent; hold/authorization/evidence creation is future
risk-evaluation-attempt-lifecycle work, per this module's own docstring) — so
all four are seeded directly, exactly mirroring the schema shapes the
Phase 7B preflight suite (`tests/preflight/phase7b/test_phase7b_v528_full_
integration.py`) already proves are real and reachable. `triggers` and
`trigger_signal_envelopes` are also seeded directly (mirroring Slice 3's own
`_seed_envelope`), isolating close-reservation-lifecycle behavior from Slice
4's signal-intake canonicalization, which has its own dedicated suite.
"""

from __future__ import annotations

import hashlib
import subprocess
import sys
import textwrap
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tradebot.core.models import OrderSide, OrderType, SignalAction
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.phase7b_close_reservation_models import (
    AmbiguousEmergencyExitKindError,
    CloseReservationBasisMismatchError,
    CloseReservationBlockedByHoldError,
    CloseReservationKindMismatchError,
    CloseReservationNotFoundError,
    CloseReservationSignalActionMismatchError,
    ConsumptionEvidenceNotEligibleError,
    ConsumptionEvidenceNotFoundError,
    EnvelopeMismatchError,
    EnvelopeNotFoundError,
    InvalidCloseReservationStateError,
    OrderSpecificationMismatchError,
    OrderSpecificationRequiredError,
    PositionEpisodeMismatchError,
    PositionEpisodeNotFoundError,
    PositionEpisodeNotOpenError,
    ReleaseReasonNotPermittedError,
    SafetyAuthorizationNotEligibleError,
    SafetyAuthorizationNotFoundError,
)
from tradebot.execution.admission.phase7b_close_reservation_store import (
    Phase7BCloseReservationStore,
)
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema, new_id, now_epoch_us
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.idempotency import generate_client_order_id

STRATEGY_ID = "spy_mean_reversion"
SYMBOL = "SPY"
DECISION_TIME = datetime(2026, 7, 20, 14, 30, 0, tzinfo=UTC)
EXPIRES_AT = datetime(2026, 7, 21, 14, 30, 0, tzinfo=UTC)


def _migrated_db(tmp_path: Path, name: str = "journal.sqlite3") -> Path:
    db_path = tmp_path / name
    conn = open_connection(db_path)
    try:
        init_schema(conn)
        migrate_phase7b_schema(conn)
    finally:
        conn.close()
    return db_path


def _seed_envelope(
    db_path: Path,
    *,
    trigger_key: str,
    strategy_id: str = STRATEGY_ID,
    symbol: str = SYMBOL,
    decision_time_text: str | None = None,
    action: str = SignalAction.EXIT_LONG.value,
) -> None:
    if decision_time_text is None:
        decision_time_text = DECISION_TIME.isoformat()
    conn = open_connection(db_path)
    try:
        now = datetime.now(UTC).isoformat()
        conn.execute(
            "INSERT OR IGNORE INTO triggers "
            "(trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES (?, ?, 'strategy_signal', ?)",
            (f"trg-id-{trigger_key}", trigger_key, now),
        )
        policy_hash = new_id("pol")
        conn.execute(
            "INSERT INTO risk_policy_snapshots "
            "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
            "first_recorded_at) VALUES (?, 1, '{}', 1, ?)",
            (policy_hash, now),
        )
        conn.execute(
            "INSERT INTO trigger_signal_envelopes "
            "(trigger_key, schema_version, strategy_id, symbol, action, decision_time, "
            "timeframe, source_bar_identity, payload_json, payload_hash, policy_hash, "
            "economic_expiry_at, recorded_at) "
            "VALUES (?, 1, ?, ?, ?, ?, '15Min', 'bar-1', '{}', 'hash', ?, ?, ?) "
            "ON CONFLICT(trigger_key) DO UPDATE SET "
            "strategy_id = excluded.strategy_id, symbol = excluded.symbol, "
            "action = excluded.action, decision_time = excluded.decision_time, "
            "policy_hash = excluded.policy_hash, recorded_at = excluded.recorded_at",
            (
                trigger_key,
                strategy_id,
                symbol,
                action,
                decision_time_text,
                policy_hash,
                (datetime.now(UTC) + timedelta(days=1)).isoformat(),
                now,
            ),
        )
        conn.commit()
    finally:
        conn.close()


def _create_position_episode(
    db_path: Path,
    *,
    position_episode_id: str,
    strategy_id: str = STRATEGY_ID,
    symbol: str = SYMBOL,
    state: str = "OPEN",
    opened_at: datetime = datetime(2026, 7, 1, tzinfo=UTC),
) -> None:
    conn = open_connection(db_path)
    conn.execute(
        "INSERT INTO position_episodes "
        "(position_episode_id, symbol, strategy_id, opened_at, state, quantity_scale) "
        "VALUES (?, ?, ?, ?, ?, 6)",
        (position_episode_id, symbol, strategy_id, opened_at.isoformat(), state),
    )
    conn.commit()
    conn.close()


def _seed_hold_and_authorization(
    db_path: Path,
    *,
    trigger_key: str,
    position_episode_id: str,
    strategy_id: str = STRATEGY_ID,
    symbol: str = SYMBOL,
    purpose: str = "protective_stop_restoration",
    quantity_scale: int = 6,
    quantity_increment_scaled: int = 1_000_000,
    max_authorized_quantity: int = 100_000_000,
    hold_state: str = "ACTIVE",
    auth_state: str = "AUTHORIZED",
) -> dict:
    conn = open_connection(db_path)
    now_us = now_epoch_us()
    conn.execute(
        "INSERT OR IGNORE INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'protective_stop_breach', ?)",
        (f"trg-id-{trigger_key}", trigger_key, datetime.now(UTC).isoformat()),
    )
    hold_id = new_id("hold")
    # trg_safety_authorization_creation_relationships requires the parent
    # hold to be ACTIVE at hsa-insertion time regardless of the caller's
    # requested final hold_state — so this always inserts ACTIVE first, and
    # (for hold_state == "RESOLVED") resolves it via a real UPDATE *after*
    # the hsa row exists, exactly like a real parent-hold resolution would,
    # letting trg_hold_resolution_expires_orphaned_safety_authorizations
    # fire for real rather than hand-constructing an unreachable shape.
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, trigger_key, observing_attempt_id, "
        "observed_terminal_evaluation_id, reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', ?, NULL, NULL, "
        "'trigger_relationship_unresolvable', '{}', ?, 'ACTIVE')",
        (hold_id, trigger_key, now_us),
    )
    auth_id = new_id("hsa")
    expected_client_order_id = f"tbsafe-{hashlib.sha256(auth_id.encode()).hexdigest()[:32]}"
    conn.execute(
        "INSERT INTO hold_safety_authorizations "
        "(safety_authorization_id, hold_id, trigger_key, position_episode_id, strategy_id, "
        "symbol, side, order_type, purpose, quantity_scale, quantity_increment_scaled, "
        "instrument_policy_hash, initial_unprotected_quantity, max_authorized_quantity, "
        "creation_evidence_json, creation_evidence_hash, expected_client_order_id, "
        "client_order_id_scheme, client_order_id_scheme_version, authorized_at, state) "
        "VALUES (?, ?, ?, ?, ?, ?, 'sell', 'stop', ?, ?, ?, 'instr-hash-1', ?, ?, '{}', "
        "'ev-hash', ?, 'safety_authorization_v1', 1, ?, 'AUTHORIZED')",
        (
            auth_id,
            hold_id,
            trigger_key,
            position_episode_id,
            strategy_id,
            symbol,
            purpose,
            quantity_scale,
            quantity_increment_scaled,
            max_authorized_quantity,
            max_authorized_quantity,
            expected_client_order_id,
            now_us,
        ),
    )
    if auth_state != "AUTHORIZED":
        # trg_safety_authorization_insert_shape requires every fresh row to
        # be inserted AUTHORIZED — a non-AUTHORIZED test fixture state is
        # reached via the same real UPDATE transition production code would
        # use, never a direct insert bypass.
        conn.execute(
            "UPDATE hold_safety_authorizations SET state = ?, expired_at = ?, "
            "expiration_reason = 'test-fixture-expired' WHERE safety_authorization_id = ?",
            (auth_state, now_us, auth_id),
        )
    conn.commit()
    conn.close()
    if hold_state != "ACTIVE":
        conn = open_connection(db_path)
        conn.execute(
            "UPDATE trigger_integrity_holds SET state = ?, resolved_at = ?, "
            "resolved_by = 'test-fixture', resolution_detail_json = '{}' WHERE hold_id = ?",
            (hold_state, now_us, hold_id),
        )
        conn.commit()
        conn.close()
    return {
        "hold_id": hold_id,
        "safety_authorization_id": auth_id,
        "expected_client_order_id": expected_client_order_id,
        "quantity_scale": quantity_scale,
        "quantity_increment_scaled": quantity_increment_scaled,
        "max_authorized_quantity": max_authorized_quantity,
    }


def _seed_consumption_evidence(
    db_path: Path,
    *,
    safety_authorization_id: str,
    close_reservation_id: str,
    quantity: int,
    quantity_scale: int,
    quantity_increment_scaled: int,
    verifier_status: str = "VERIFIED",
    valid_seconds: int = 300,
) -> str:
    conn = open_connection(db_path)
    ev_id = new_id("sce")
    now_us = now_epoch_us()
    final_quantized_quantity = quantity if verifier_status == "VERIFIED" else None
    conn.execute(
        "INSERT INTO safety_consumption_evidence "
        "(consumption_evidence_id, safety_authorization_id, linked_close_reservation_id, "
        "attempt_number, account_snapshot_identity, exposure_ledger_snapshot_identity, "
        "current_open_long_quantity, competing_obligations_json, protective_coverage_json, "
        "cancellation_ambiguity_json, instrument_policy_hash, authorization_maximum, "
        "computed_safely_closable_quantity, final_quantized_quantity, quantity_scale, "
        "quantity_increment_scaled, computed_at, valid_until_at, canonical_evidence_json, "
        "canonical_evidence_hash, verifier_version, verifier_status) "
        "VALUES (?, ?, ?, 1, 'acct-1', 'ledger-1', ?, '[]', '[]', '[]', 'instr-hash-1', ?, ?, ?, "
        "?, ?, ?, ?, '{}', 'ev-hash', 'v1', ?)",
        (
            ev_id,
            safety_authorization_id,
            close_reservation_id,
            quantity,
            quantity,
            quantity,
            final_quantized_quantity,
            quantity_scale,
            quantity_increment_scaled,
            now_us - 1_000_000,
            now_us + valid_seconds * 1_000_000,
            verifier_status,
        ),
    )
    conn.commit()
    conn.close()
    return ev_id


def _exit_client_order_id(strategy_id: str = STRATEGY_ID, symbol: str = SYMBOL) -> str:
    return generate_client_order_id(strategy_id, symbol, OrderSide.SELL, DECISION_TIME)


# --------------------------------------------------------------------------
# Ordinary (strategy_exit) creation
# --------------------------------------------------------------------------


def test_create_strategy_exit_reservation_success(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-exit-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    record = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    assert record.state == "RESERVED"
    assert record.reservation_kind == "strategy_exit"
    assert record.remaining_quantity == 100_000_000
    conn.close()


def test_create_strategy_exit_reservation_is_idempotent(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-exit-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    first = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    second = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    assert first.close_reservation_id == second.close_reservation_id
    conn.close()


def test_create_strategy_exit_reservation_basis_mismatch_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-exit-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    with pytest.raises(CloseReservationBasisMismatchError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_strategy_exit_missing_episode_raises_not_found(tmp_path):
    db_path = _migrated_db(tmp_path)
    trigger_key = "trg-exit-noep"
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(PositionEpisodeNotFoundError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id="does-not-exist",
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_strategy_exit_closed_episode_raises_not_open(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-closed"
    trigger_key = "trg-exit-closed"
    _create_position_episode(db_path, position_episode_id=episode_id, state="CLOSED")
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(PositionEpisodeNotOpenError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_strategy_exit_episode_mismatch_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-other"
    trigger_key = "trg-exit-mismatch"
    _create_position_episode(
        db_path, position_episode_id=episode_id, strategy_id="other_strategy", symbol="QQQ"
    )
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(PositionEpisodeMismatchError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_strategy_exit_missing_envelope_raises_not_found(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-no-envelope"
    _create_position_episode(db_path, position_episode_id=episode_id)

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(EnvelopeNotFoundError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_strategy_exit_envelope_mismatch_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-env-mismatch"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key, strategy_id="qqq_mean_reversion")

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(EnvelopeMismatchError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


@pytest.mark.parametrize(
    "action",
    [
        SignalAction.ENTER_LONG.value,
        SignalAction.ENTER_SHORT.value,
        SignalAction.EXIT_SHORT.value,
        "corrupt_action",
    ],
)
def test_create_strategy_exit_rejects_non_exit_long_envelope(tmp_path, action):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-action"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key, action=action)

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(CloseReservationSignalActionMismatchError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


# --------------------------------------------------------------------------
# Ordinary (strategy_exit) admission
# --------------------------------------------------------------------------


@pytest.fixture
def reserved_exit(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-exit-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    record = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    conn.close()
    return {
        "db_path": db_path,
        "close_reservation_id": record.close_reservation_id,
        "trigger_key": trigger_key,
        "episode_id": episode_id,
    }


def test_admit_ordinary_close_reservation_success(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = Phase7BCloseReservationStore(conn)
    record = store.admit_ordinary_close_reservation(reserved_exit["close_reservation_id"])

    expected_client_order_id = _exit_client_order_id()
    assert record.state == "CLAIMED"
    assert record.claimed_client_order_id == expected_client_order_id
    assert record.client_order_id_scheme == "strategy_signal_v1"
    assert record.identity_source_type == "trigger_signal_envelope"
    assert record.identity_source_id == reserved_exit["trigger_key"]

    order_row = conn.execute(
        "SELECT * FROM orders WHERE client_order_id = ?", (expected_client_order_id,)
    ).fetchone()
    assert order_row is not None
    assert order_row["side"] == "sell"
    assert order_row["order_type"] == "market"
    assert order_row["time_in_force"] == "day"
    assert order_row["quantity"] == float(from_scaled_int(100_000_000, 6))
    assert order_row["limit_price"] is None
    assert order_row["stop_price"] is None
    conn.close()


def test_admit_ordinary_close_reservation_replay_is_idempotent(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = Phase7BCloseReservationStore(conn)
    first = store.admit_ordinary_close_reservation(reserved_exit["close_reservation_id"])
    revision_before = conn.execute(
        "SELECT validation_revision FROM close_reservations WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()["validation_revision"]

    second = store.admit_ordinary_close_reservation(reserved_exit["close_reservation_id"])
    revision_after = conn.execute(
        "SELECT validation_revision FROM close_reservations WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()["validation_revision"]

    assert first.claimed_client_order_id == second.claimed_client_order_id
    assert revision_before == revision_after
    conn.close()


def test_admit_unknown_close_reservation_raises_not_found(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    with pytest.raises(CloseReservationNotFoundError):
        Phase7BCloseReservationStore(conn).admit_ordinary_close_reservation("does-not-exist")
    conn.close()


def test_admit_ordinary_on_safety_authorized_reservation_raises_kind_mismatch(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe"
    trigger_key = "trg-safe"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    with pytest.raises(CloseReservationKindMismatchError):
        store.admit_ordinary_close_reservation(record.close_reservation_id)
    conn.close()


def test_active_hold_blocks_ordinary_claim_and_rolls_back(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    hold_id = new_id("hold")
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, trigger_key, observing_attempt_id, observed_terminal_evaluation_id, "
        "reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', ?, NULL, NULL, 'trigger_relationship_unresolvable', "
        "'{}', ?, 'ACTIVE')",
        (hold_id, reserved_exit["trigger_key"], now_epoch_us()),
    )
    conn.commit()

    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(CloseReservationBlockedByHoldError):
        store.admit_ordinary_close_reservation(reserved_exit["close_reservation_id"])

    row = conn.execute(
        "SELECT state, expected_client_order_id FROM close_reservations "
        "WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()
    assert row["state"] == "RESERVED"
    assert row["expected_client_order_id"] is None
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


# --------------------------------------------------------------------------
# Release
# --------------------------------------------------------------------------


def test_release_close_reservation_success(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = Phase7BCloseReservationStore(conn)
    record = store.release_close_reservation(reserved_exit["close_reservation_id"])
    assert record.state == "RELEASED"
    assert record.release_reason == "operator_abandonment"
    assert record.released_at is not None
    conn.close()


def test_release_with_disallowed_reason_raises(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(ReleaseReasonNotPermittedError):
        store.release_close_reservation(
            reserved_exit["close_reservation_id"], release_reason="migration_anomaly_quarantined"
        )
    row = conn.execute(
        "SELECT state FROM close_reservations WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()
    assert row["state"] == "RESERVED"
    conn.close()


def test_release_already_claimed_reservation_raises_invalid_state(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = Phase7BCloseReservationStore(conn)
    store.admit_ordinary_close_reservation(reserved_exit["close_reservation_id"])
    with pytest.raises(InvalidCloseReservationStateError):
        store.release_close_reservation(reserved_exit["close_reservation_id"])
    conn.close()


def test_release_unknown_reservation_raises_not_found(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    with pytest.raises(CloseReservationNotFoundError):
        Phase7BCloseReservationStore(conn).release_close_reservation("does-not-exist")
    conn.close()


# --------------------------------------------------------------------------
# Safety-authorized (protective_stop) creation
# --------------------------------------------------------------------------


def test_create_safety_authorized_close_reservation_success(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-1"
    trigger_key = "trg-safe-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    assert record.state == "RESERVED"
    assert record.reservation_kind == "protective_stop"
    assert record.safety_authorization_id == seed["safety_authorization_id"]

    hsa_row = conn.execute(
        "SELECT linked_close_reservation_id FROM hold_safety_authorizations "
        "WHERE safety_authorization_id = ?",
        (seed["safety_authorization_id"],),
    ).fetchone()
    assert hsa_row["linked_close_reservation_id"] == record.close_reservation_id
    conn.close()


def test_create_safety_authorized_close_reservation_idempotent_when_linked(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-2"
    trigger_key = "trg-safe-2"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    first = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    second = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    assert first.close_reservation_id == second.close_reservation_id
    conn.close()


def test_create_safety_authorized_ambiguous_emergency_exit_kind_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-3"
    trigger_key = "trg-safe-3"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path,
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        purpose="emergency_exit",
    )

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(AmbiguousEmergencyExitKindError):
        store.create_safety_authorized_close_reservation(
            safety_authorization_id=seed["safety_authorization_id"],
            reservation_kind="protective_stop",
            granted_quantity=100_000_000,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_safety_authorized_emergency_exit_kind_accepted(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-4"
    trigger_key = "trg-safe-4"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path,
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        purpose="emergency_exit",
    )

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="daily_loss_liquidation",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    assert record.reservation_kind == "daily_loss_liquidation"
    conn.close()


def test_create_safety_authorized_not_found_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(SafetyAuthorizationNotFoundError):
        store.create_safety_authorized_close_reservation(
            safety_authorization_id="does-not-exist",
            reservation_kind="protective_stop",
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_safety_authorized_not_authorized_state_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-5"
    trigger_key = "trg-safe-5"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id, auth_state="EXPIRED"
    )

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(SafetyAuthorizationNotEligibleError):
        store.create_safety_authorized_close_reservation(
            safety_authorization_id=seed["safety_authorization_id"],
            reservation_kind="protective_stop",
            granted_quantity=100_000_000,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_safety_authorized_inactive_hold_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-6"
    trigger_key = "trg-safe-6"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id, hold_state="RESOLVED"
    )
    # A resolved hold expires the orphaned AUTHORIZED authorization by
    # trg_hold_resolution_expires_orphaned_safety_authorizations, so this
    # reaches the not-AUTHORIZED branch in practice; assert the resulting
    # typed rejection either way.
    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(SafetyAuthorizationNotEligibleError):
        store.create_safety_authorized_close_reservation(
            safety_authorization_id=seed["safety_authorization_id"],
            reservation_kind="protective_stop",
            granted_quantity=100_000_000,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_safety_authorized_quantity_not_increment_multiple_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-7"
    trigger_key = "trg-safe-7"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(SafetyAuthorizationNotEligibleError):
        store.create_safety_authorized_close_reservation(
            safety_authorization_id=seed["safety_authorization_id"],
            reservation_kind="protective_stop",
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


# --------------------------------------------------------------------------
# Safety-authorized (protective_stop) admission
# --------------------------------------------------------------------------


@pytest.fixture
def reserved_protective_stop(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-admit"
    trigger_key = "trg-safe-admit"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    conn.close()
    return {
        "db_path": db_path,
        "close_reservation_id": record.close_reservation_id,
        **seed,
    }


def test_admit_safety_authorized_without_evidence_raises_not_found(reserved_protective_stop):
    conn = open_connection(reserved_protective_stop["db_path"])
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(ConsumptionEvidenceNotFoundError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.STOP,
            stop_price=440.0,
        )
    conn.close()


def test_admit_safety_authorized_success(reserved_protective_stop):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
    )

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    record = store.admit_safety_authorized_close_reservation(
        reserved_protective_stop["close_reservation_id"],
        order_type=OrderType.STOP,
        stop_price=440.0,
    )
    assert record.state == "CLAIMED"
    assert record.claimed_client_order_id == reserved_protective_stop["expected_client_order_id"]
    assert record.client_order_id_scheme == "safety_authorization_v1"
    assert record.identity_source_type == "safety_authorization"
    assert record.identity_source_id == reserved_protective_stop["safety_authorization_id"]
    assert record.consumption_evidence_id is not None

    order_row = conn.execute(
        "SELECT * FROM orders WHERE client_order_id = ?",
        (reserved_protective_stop["expected_client_order_id"],),
    ).fetchone()
    assert order_row["side"] == "sell"
    assert order_row["order_type"] == "stop"
    assert order_row["stop_price"] == 440.0
    assert order_row["limit_price"] is None

    hsa_row = conn.execute(
        "SELECT state, consumed_close_reservation_id FROM hold_safety_authorizations "
        "WHERE safety_authorization_id = ?",
        (reserved_protective_stop["safety_authorization_id"],),
    ).fetchone()
    assert hsa_row["state"] == "CONSUMED"
    assert (
        hsa_row["consumed_close_reservation_id"] == reserved_protective_stop["close_reservation_id"]
    )

    evidence_row = conn.execute(
        "SELECT consumed_by_close_reservation_id FROM safety_consumption_evidence "
        "WHERE consumption_evidence_id = ?",
        (record.consumption_evidence_id,),
    ).fetchone()
    assert (
        evidence_row["consumed_by_close_reservation_id"]
        == reserved_protective_stop["close_reservation_id"]
    )
    conn.close()


def test_admit_safety_authorized_replay_is_idempotent(reserved_protective_stop):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
    )

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    first = store.admit_safety_authorized_close_reservation(
        reserved_protective_stop["close_reservation_id"],
        order_type=OrderType.STOP,
        stop_price=440.0,
    )
    second = store.admit_safety_authorized_close_reservation(
        reserved_protective_stop["close_reservation_id"],
        order_type=OrderType.STOP,
        stop_price=440.0,
    )
    assert first.claimed_client_order_id == second.claimed_client_order_id
    conn.close()


def test_admit_safety_authorized_evidence_not_verified_raises(reserved_protective_stop):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
        verifier_status="STALE",
    )

    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(ConsumptionEvidenceNotEligibleError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.STOP,
            stop_price=440.0,
        )
    conn.close()


def test_admit_safety_authorized_requires_stop_price(reserved_protective_stop):
    conn = open_connection(reserved_protective_stop["db_path"])
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(OrderSpecificationRequiredError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"], order_type=OrderType.STOP
        )
    conn.close()


def test_admit_safety_authorized_order_type_mismatch_raises(reserved_protective_stop):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
    )
    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(OrderSpecificationMismatchError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.STOP_LIMIT,
            stop_price=440.0,
            limit_price=439.0,
        )
    conn.close()


def test_admit_safety_authorized_market_order_type_rejected(reserved_protective_stop):
    conn = open_connection(reserved_protective_stop["db_path"])
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(OrderSpecificationRequiredError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.MARKET,
        )
    conn.close()


def test_admit_safety_authorized_on_strategy_exit_reservation_raises_kind_mismatch(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = Phase7BCloseReservationStore(conn)
    with pytest.raises(CloseReservationKindMismatchError):
        store.admit_safety_authorized_close_reservation(
            reserved_exit["close_reservation_id"], order_type=OrderType.STOP, stop_price=1.0
        )
    conn.close()


# --------------------------------------------------------------------------
# python -O
# --------------------------------------------------------------------------


def test_domain_exceptions_survive_python_dash_o(tmp_path):
    script = textwrap.dedent("""
        import sys
        sys.path.insert(0, {src!r})
        from tradebot.execution.admission.phase7b_close_reservation_models import (
            CloseReservationNotFoundError,
            Phase7CCloseReservationError,
        )
        assert issubclass(CloseReservationNotFoundError, Phase7CCloseReservationError)

        from tradebot.core.sqlite_util import open_connection
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.schema import init_schema
        from tradebot.execution.admission.phase7b_close_reservation_store import (
            Phase7BCloseReservationStore,
        )

        from pathlib import Path
        db_path = Path({db_path!r})
        conn = open_connection(db_path)
        init_schema(conn)
        migrate_phase7b_schema(conn)
        try:
            Phase7BCloseReservationStore(conn).admit_ordinary_close_reservation("does-not-exist")
        except CloseReservationNotFoundError:
            pass
        else:
            raise SystemExit("expected CloseReservationNotFoundError")
        conn.close()
        print("OK")
        """).format(
        src=str(Path(__file__).resolve().parents[1] / "src"),
        db_path=str(tmp_path / "opt_journal.sqlite3"),
    )
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout
