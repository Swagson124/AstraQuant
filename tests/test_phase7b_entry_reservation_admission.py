"""Phase 7B Slice 3 — Entry Reservation Admission Reconciliation.

Tests for `phase7b_entry_reservation_store.Phase7BEntryReservationStore.
admit_entry_reservation()`, the one public operation that reconciles Phase 7A's
`AdmissionStore.t2a_presubmit_admission` atomic pattern (order-journal + claim)
with the Phase 7B identity model, for entry reservations only (PROJECT.md §16).

All runtime-owned prerequisite rows are built through real production functions —
`AdmissionStore.t1_decision_and_initial_reservation` (trigger/reservation/
contingent-authorization creation, including a caller-supplied
`position_episode_id` where a test needs one — T1's real INSERT passes it
straight through unconstrained; see `_create_reserved`), `phase7b_schema.
migrate_phase7b_schema` (schema migration), and `execution.journal.
OrderJournal.record_order` (the legacy and colliding-order fixtures) — never hand-built
rows imitating their output. The narrow fixture helper `_seed_envelope`
creates trigger/policy/envelope evidence before T1 because these Slice 3
tests isolate entry-reservation reconciliation rather than retesting Slice
4 canonicalization; the real Slice 4 writer is covered by its own integration
suite. `position_episodes` are also seeded directly because episode opening
remains deferred, so any test needing a pre-existing episode creates one via
`_create_position_episode`.
"""

from __future__ import annotations

import subprocess
import sys
import textwrap
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tradebot.core.config import DEFAULT_CONFIG_DIR, load_settings
from tradebot.core.models import (
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    SignalAction,
    TimeInForce,
)
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.phase7b_entry_reservation_models import (
    ContingentAuthorizationConflictError,
    ContingentAuthorizationNotFoundError,
    EntryReservationBlockedByHoldError,
    EntryReservationNotFoundError,
    EntryReservationSignalActionMismatchError,
    EnvelopeEvidenceInvalidError,
    EnvelopeMismatchError,
    EnvelopeNotFoundError,
    IdentityConflictError,
    InvalidReservationStateError,
    OrderJournalConflictError,
    PreexistingOrderBypassedAdmissionError,
    PreexistingOrderConflictError,
    ReservationPersistenceInvariantError,
    UnsupportedMarketTypeForAdmissionError,
)
from tradebot.execution.admission.phase7b_entry_reservation_store import (
    Phase7BEntryReservationStore,
)
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema, new_id
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.execution.journal import OrderJournal

STRATEGY_ID = "spy_mean_reversion"
SYMBOL = "SPY"
DECISION_TIME = datetime(2026, 7, 20, 14, 30, 0, tzinfo=UTC)

CRYPTO_STRATEGY_ID = "btc_momentum_breakout"
CRYPTO_SYMBOL = "BTC/USD"

UNKNOWN_STRATEGY_ID = "unknown_market_type_breakout"
UNKNOWN_SYMBOL = "ETH/USD"


def _real_market_type(symbol: str) -> str | None:
    """Resolves market_type from the actual committed config/settings.yaml —
    never hardcoded — so this test file's crypto/equity premises stay tied
    to the authoritative config rather than an assumption about it."""
    settings = load_settings(DEFAULT_CONFIG_DIR)
    for entry in settings.symbols:
        if entry.symbol == symbol:
            return entry.market_type
    return None


def _migrated_db(tmp_path: Path) -> Path:
    """A fresh Phase 7A schema, migrated to Phase 7B — no legacy rows."""
    db_path = tmp_path / "journal.sqlite3"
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
    action: str = SignalAction.ENTER_LONG.value,
) -> None:
    """Seed or deliberately replace Slice 3's isolated signal evidence.

    Ordinary setup invokes this before T1. A later identical call is a
    no-op; tests that intentionally exercise mismatched/malformed evidence
    may replace the envelope after T1 without pretending that mutation is a
    production writer.
    """
    if decision_time_text is None:
        decision_time_text = DECISION_TIME.isoformat()
    conn = open_connection(db_path)
    try:
        existing = conn.execute(
            "SELECT strategy_id, symbol, action, decision_time FROM "
            "trigger_signal_envelopes WHERE trigger_key = ?",
            (trigger_key,),
        ).fetchone()
        expected = (strategy_id, symbol, action, decision_time_text)
        if existing is not None and tuple(existing) == expected:
            return
        policy_hash = new_id("pol")
        now = datetime.now(UTC).isoformat()
        conn.execute(
            "INSERT OR IGNORE INTO triggers "
            "(trigger_id, trigger_key, trigger_type, created_at) VALUES (?, ?, ?, ?)",
            (f"trg-id-{trigger_key}", trigger_key, "strategy_signal", now),
        )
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


def _create_reserved(
    db_path: Path,
    *,
    entry_reservation_id: str,
    trigger_key: str,
    strategy_id: str = STRATEGY_ID,
    symbol: str = SYMBOL,
    quantity_scale: int = 0,
    price_scale: int = 2,
    money_scale: int = 2,
    original_quantity: int = 10,
    max_limit_price: int = 45000,
    original_notional: int = 450000,
    original_risk_amount: int = 4500,
    position_episode_id: str | None = None,
    envelope_strategy_id: str | None = None,
    envelope_symbol: str | None = None,
    envelope_decision_time_text: str | None = None,
    envelope_action: str = SignalAction.ENTER_LONG.value,
) -> str:
    """Real production creation via T1, against the already-migrated schema
    at db_path. Returns the contingent_authorization_id T1 created.

    `position_episode_id`, when supplied, must already exist as a real
    `position_episodes` row (FK-enforced) — T1's own INSERT passes it
    straight through to both the entry_reservations row and its linked
    contingent_protective_authorizations row (store.py: both read from the
    same `entry_reservation.get("position_episode_id")`), unconstrained by
    `trg_entry_reservation_insert_shape`, which does not reference this
    column at all. Confirmed by direct inspection of both, not assumed."""
    conn = open_connection(db_path)
    try:
        phase7b_migrated = (
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' "
                "AND name = 'trigger_signal_envelopes'"
            ).fetchone()
            is not None
        )
    finally:
        conn.close()
    if phase7b_migrated:
        _seed_envelope(
            db_path,
            trigger_key=trigger_key,
            strategy_id=envelope_strategy_id or strategy_id,
            symbol=envelope_symbol or symbol,
            decision_time_text=envelope_decision_time_text,
            action=envelope_action,
        )

    store = AdmissionStore(db_path=db_path)
    contingent_authorization_id = f"cpa-{entry_reservation_id}"
    store.t1_decision_and_initial_reservation(
        trigger_key=trigger_key,
        trigger_type=("strategy_signal" if phase7b_migrated else "startup_protection_sweep"),
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": entry_reservation_id,
            "position_episode_id": position_episode_id,
            "strategy_id": strategy_id,
            "symbol": symbol,
            "quantity_scale": quantity_scale,
            "price_scale": price_scale,
            "money_scale": money_scale,
            "original_quantity": original_quantity,
            "max_limit_price": max_limit_price,
            "original_notional": original_notional,
            "original_risk_amount": original_risk_amount,
            "expires_at": (datetime.now(UTC) + timedelta(days=1)).isoformat(),
        },
    )
    return contingent_authorization_id


def _canonical_id(strategy_id: str, symbol: str, decision_time: datetime) -> str:
    return generate_client_order_id(strategy_id, symbol, OrderSide.BUY, decision_time)


def _datetime_to_epoch_us(value: datetime) -> int:
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    delta = value - epoch
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


@pytest.fixture
def admitted(tmp_path):
    """A fully admitted entry reservation: T1-created, migrated schema,
    envelope seeded, admit_entry_reservation() already run once."""
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-1"
    trigger_key = "trg-1"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = Phase7BEntryReservationStore(conn)
    record = store.admit_entry_reservation(entry_reservation_id)
    conn.close()
    return {
        "db_path": db_path,
        "entry_reservation_id": entry_reservation_id,
        "trigger_key": trigger_key,
        "record": record,
        "client_order_id": _canonical_id(STRATEGY_ID, SYMBOL, DECISION_TIME),
    }


# --------------------------------------------------------------------------
# Success path
# --------------------------------------------------------------------------


def test_admit_entry_reservation_success(tmp_path):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-1"
    trigger_key = "trg-1"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = Phase7BEntryReservationStore(conn)
    record = store.admit_entry_reservation(entry_reservation_id)

    expected_client_order_id = _canonical_id(STRATEGY_ID, SYMBOL, DECISION_TIME)
    assert record.state == "CLAIMED"
    assert record.claimed_client_order_id == expected_client_order_id
    assert record.expected_client_order_id == expected_client_order_id
    assert record.client_order_id_scheme == "strategy_signal_v1"
    assert record.client_order_id_scheme_version == 1
    assert record.identity_source_type == "trigger_signal_envelope"
    assert record.identity_source_id == trigger_key

    order_row = conn.execute(
        "SELECT * FROM orders WHERE client_order_id = ?", (expected_client_order_id,)
    ).fetchone()
    assert order_row is not None
    assert order_row["status"] == "pending_submit"
    assert order_row["quantity"] == float(from_scaled_int(10, 0))
    assert order_row["limit_price"] == float(from_scaled_int(45000, 2))
    assert order_row["stop_price"] is None
    assert order_row["side"] == "buy"

    auth_row = conn.execute(
        "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    assert auth_row["state"] == "CLAIMED"
    assert auth_row["parent_client_order_id"] == expected_client_order_id

    revision = conn.execute(
        "SELECT validation_revision FROM entry_reservations WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()["validation_revision"]
    assert revision == 2
    conn.close()


def test_admit_entry_reservation_stamps_order_and_claim_from_an_injected_evaluated_at(tmp_path):
    """Task 5D Critical 1 remediation: the freshly-journaled `orders.
    updated_at`/`created_at`, `entry_reservations.claimed_at`, and
    `contingent_protective_authorizations.updated_at` must all agree with
    an explicit caller-supplied historical `evaluated_at` (RiskContext-
    Service's own trusted event time) rather than the real wall clock the
    claim genuinely ran at (`orders.submitted_at` is left NULL here
    regardless of clock injection -- this legacy claim INSERT never
    populates it; T2a/T2b's own real broker-submission step does, already
    covered by AdmissionStore's own clock-injection tests). Omitting
    `evaluated_at` preserves the exact pre-existing real-wall-clock
    behavior (see the companion default-preserved test below)."""
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-clock"
    trigger_key = "trg-clock"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)
    injected = datetime(2021, 3, 4, 5, 6, 7, tzinfo=UTC)
    injected_us = _datetime_to_epoch_us(injected)

    conn = open_connection(db_path)
    store = Phase7BEntryReservationStore(conn)
    record = store.admit_entry_reservation(entry_reservation_id, evaluated_at=injected)

    order_row = conn.execute(
        "SELECT updated_at, created_at FROM orders WHERE client_order_id = ?",
        (record.claimed_client_order_id,),
    ).fetchone()
    assert order_row["updated_at"] == injected.isoformat()
    assert order_row["created_at"] == injected.isoformat()

    reservation_row = conn.execute(
        "SELECT claimed_at FROM entry_reservations WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    assert reservation_row["claimed_at"] == injected_us

    auth_row = conn.execute(
        "SELECT updated_at FROM contingent_protective_authorizations "
        "WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    assert auth_row["updated_at"] == injected.isoformat()
    conn.close()


def test_admit_entry_reservation_defaults_to_the_real_wall_clock_when_evaluated_at_is_omitted(
    tmp_path,
):
    """No `evaluated_at` argument at all must reproduce the exact
    pre-existing real-wall-clock behavior -- never silently default to
    some fixed epoch/placeholder value."""
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-default-clock"
    trigger_key = "trg-default-clock"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)
    before = datetime.now(UTC)

    conn = open_connection(db_path)
    store = Phase7BEntryReservationStore(conn)
    record = store.admit_entry_reservation(entry_reservation_id)
    after = datetime.now(UTC)

    order_row = conn.execute(
        "SELECT created_at FROM orders WHERE client_order_id = ?",
        (record.claimed_client_order_id,),
    ).fetchone()
    stamped = datetime.fromisoformat(order_row["created_at"])
    assert before <= stamped <= after
    conn.close()


def test_admit_entry_reservation_nontrivial_scaled_values(tmp_path):
    """Correction 2: a nontrivial scale/value pair exposes an omitted
    float(from_scaled_int(...)) conversion or a wrong scale."""
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-scaled"
    trigger_key = "trg-scaled"
    _create_reserved(
        db_path,
        entry_reservation_id=entry_reservation_id,
        trigger_key=trigger_key,
        quantity_scale=6,
        price_scale=4,
        original_quantity=123456789,
        max_limit_price=1234567,
    )

    conn = open_connection(db_path)
    store = Phase7BEntryReservationStore(conn)
    store.admit_entry_reservation(entry_reservation_id)

    expected_client_order_id = _canonical_id(STRATEGY_ID, SYMBOL, DECISION_TIME)
    order_row = conn.execute(
        "SELECT quantity, limit_price FROM orders WHERE client_order_id = ?",
        (expected_client_order_id,),
    ).fetchone()
    assert order_row["quantity"] == float(from_scaled_int(123456789, 6))
    assert order_row["quantity"] == pytest.approx(123.456789)
    assert order_row["limit_price"] == float(from_scaled_int(1234567, 4))
    assert order_row["limit_price"] == pytest.approx(123.4567)
    conn.close()


def test_legacy_migration_fixture_produces_valid_admittable_row(tmp_path):
    """Auxiliary, clearly-separate migration-behavior test (per the approved
    plan's Correction 1 note): proves T1-before-migration + migrate is a
    legitimate alternative ordering for a never-claimed (RESERVED) row —
    which passes through migration untouched but for NULL identity columns
    (phase7b_schema._migrate_entry_row) — and that admit_entry_reservation
    succeeds on it normally. This is NOT the primary success-path fixture
    (that always migrates first, per Correction 1's required ordering), and
    it is deliberately NOT exercised against an already-CLAIMED legacy row:
    a legacy-migrated CLAIMED row is schema-legitimately identified as
    legacy_migration_v1 / legacy_migration, which admit_entry_reservation
    correctly treats as an identity conflict rather than a valid replay —
    see test_replay_detects_corrupted_scheme_via_legacy_migration_path."""
    db_path = tmp_path / "journal.sqlite3"
    conn = open_connection(db_path)
    try:
        init_schema(conn)
    finally:
        conn.close()

    entry_reservation_id = "er-legacy-reserved"
    trigger_key = "trg-legacy-reserved"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    conn = open_connection(db_path)
    try:
        migrate_phase7b_schema(conn)
    finally:
        conn.close()

    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    record = Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    assert record.state == "CLAIMED"
    assert record.client_order_id_scheme == "strategy_signal_v1"
    conn.close()


# --------------------------------------------------------------------------
# Exact replay
# --------------------------------------------------------------------------


def test_replay_is_idempotent_no_writes(admitted):
    conn = open_connection(admitted["db_path"])
    revision_before = conn.execute(
        "SELECT validation_revision FROM entry_reservations WHERE entry_reservation_id = ?",
        (admitted["entry_reservation_id"],),
    ).fetchone()["validation_revision"]

    store = Phase7BEntryReservationStore(conn)
    record = store.admit_entry_reservation(admitted["entry_reservation_id"])

    revision_after = conn.execute(
        "SELECT validation_revision FROM entry_reservations WHERE entry_reservation_id = ?",
        (admitted["entry_reservation_id"],),
    ).fetchone()["validation_revision"]

    assert record.claimed_client_order_id == admitted["client_order_id"]
    assert revision_after == revision_before
    conn.close()


def test_replay_detects_corrupted_scheme_via_legacy_migration_path(tmp_path):
    """Correction 4, per the binding fixture clarification: exercised through
    the real, schema-legal legacy-migration path — never by mutating an
    immutable identity column directly. The migrated row's identity VALUE
    matches the independently recomputed canonical ID, but its scheme/source
    metadata is legacy_migration_v1 / legacy_migration / <own PK>, not
    strategy_signal_v1 / trigger_signal_envelope / <trigger_key>."""
    db_path = tmp_path / "journal.sqlite3"
    conn = open_connection(db_path)
    try:
        init_schema(conn)
    finally:
        conn.close()

    entry_reservation_id = "er-legacy-conflict"
    trigger_key = "trg-legacy-conflict"
    contingent_authorization_id = _create_reserved(
        db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key
    )
    claimed_id = _canonical_id(STRATEGY_ID, SYMBOL, DECISION_TIME)
    OrderJournal(db_path=db_path).record_order(
        Order(
            client_order_id=claimed_id,
            symbol=SYMBOL,
            side=OrderSide.BUY,
            quantity=10.0,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.DAY,
            limit_price=450.0,
            status=OrderStatus.PENDING_SUBMIT,
        ),
        build_canonical_identity(STRATEGY_ID, SYMBOL, OrderSide.BUY, DECISION_TIME),
        STRATEGY_ID,
    )
    conn = open_connection(db_path)
    try:
        # Exact pre-Phase7B legacy claim shape: the old schema had no
        # immutable identity metadata or claimed_at columns.  Migration,
        # not a modern v6-gated T2a call, owns classifying this evidence.
        conn.execute(
            "UPDATE entry_reservations SET state='CLAIMED', claimed_client_order_id=? "
            "WHERE entry_reservation_id=?",
            (claimed_id, entry_reservation_id),
        )
        conn.execute(
            "UPDATE contingent_protective_authorizations "
            "SET state='CLAIMED', parent_client_order_id=?, updated_at=? "
            "WHERE contingent_authorization_id=?",
            (claimed_id, DECISION_TIME.isoformat(), contingent_authorization_id),
        )
        conn.commit()
    finally:
        conn.close()

    conn = open_connection(db_path)
    try:
        migrate_phase7b_schema(conn)
        migrated = conn.execute(
            "SELECT client_order_id_scheme, identity_source_type, identity_source_id, "
            "expected_client_order_id, claimed_client_order_id FROM entry_reservations "
            "WHERE entry_reservation_id = ?",
            (entry_reservation_id,),
        ).fetchone()
    finally:
        conn.close()

    # Confirm the legacy classification actually happened before asserting on it.
    assert migrated["client_order_id_scheme"] == "legacy_migration_v1"
    assert migrated["identity_source_type"] == "legacy_migration"
    assert migrated["identity_source_id"] == entry_reservation_id
    assert migrated["expected_client_order_id"] == claimed_id
    assert migrated["claimed_client_order_id"] == claimed_id

    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    with pytest.raises(IdentityConflictError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()


def test_replay_conflict_when_recomputed_id_disagrees(admitted):
    """trigger_signal_envelopes carries no immutability trigger (unlike the
    reservation's own identity columns), so mutating its decision_time after
    a successful admission is the schema-legal way to make the replay path's
    independently recomputed client_order_id disagree with what is already
    durably persisted — a genuine ID-value conflict, distinct from the
    scheme-metadata conflict covered by the legacy-migration test."""
    conn = open_connection(admitted["db_path"])
    conn.execute(
        "UPDATE trigger_signal_envelopes SET decision_time = ? WHERE trigger_key = ?",
        ((DECISION_TIME + timedelta(hours=1)).isoformat(), admitted["trigger_key"]),
    )
    conn.commit()
    conn.close()

    conn = open_connection(admitted["db_path"])
    with pytest.raises(IdentityConflictError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(admitted["entry_reservation_id"])
    conn.close()


def test_replay_conflict_when_order_row_fields_mismatch(admitted):
    """After a real admission, a differing immutable order field must be
    detected on replay rather than silently accepted."""
    conn = open_connection(admitted["db_path"])
    conn.execute(
        "UPDATE orders SET quantity = quantity + 1 WHERE client_order_id = ?",
        (admitted["client_order_id"],),
    )
    conn.commit()
    conn.close()

    conn = open_connection(admitted["db_path"])
    with pytest.raises(OrderJournalConflictError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(admitted["entry_reservation_id"])
    conn.close()


def test_replay_conflict_when_authorization_identity_mismatch(admitted):
    # parent_client_order_id carries a real FK to orders(client_order_id), so
    # the mismatch value must itself be a real, distinct, existing order.
    other_client_order_id = "tb-" + "0" * 32
    journal = OrderJournal(db_path=admitted["db_path"])
    journal.record_order(
        Order(
            client_order_id=other_client_order_id,
            symbol=SYMBOL,
            side=OrderSide.BUY,
            quantity=1.0,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.DAY,
            limit_price=1.0,
            status=OrderStatus.PENDING_SUBMIT,
        ),
        "unrelated-order-for-fk-satisfaction",
        STRATEGY_ID,
    )

    conn = open_connection(admitted["db_path"])
    conn.execute(
        "UPDATE contingent_protective_authorizations SET parent_client_order_id = ? "
        "WHERE entry_reservation_id = ?",
        (other_client_order_id, admitted["entry_reservation_id"]),
    )
    conn.commit()
    conn.close()

    conn = open_connection(admitted["db_path"])
    with pytest.raises(ContingentAuthorizationConflictError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(admitted["entry_reservation_id"])
    conn.close()


# --------------------------------------------------------------------------
# Reservation-state / not-found
# --------------------------------------------------------------------------


def test_unknown_entry_reservation_id_raises_not_found(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    with pytest.raises(EntryReservationNotFoundError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation("does-not-exist")
    conn.close()


def test_quarantined_reservation_raises_invalid_state(tmp_path):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-quarantined"
    trigger_key = "trg-quarantined"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    conn = open_connection(db_path)
    conn.execute(
        "UPDATE entry_reservations SET permanently_quarantined_at = ? "
        "WHERE entry_reservation_id = ?",
        (1700000000000000, entry_reservation_id),
    )
    conn.commit()
    conn.close()

    conn = open_connection(db_path)
    with pytest.raises(InvalidReservationStateError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()


def test_reserved_with_identity_already_assigned_raises_persistence_invariant(tmp_path):
    """Schema-unreachable through admit_entry_reservation's own atomic
    design — a crash between identity assignment and claim rolls both back
    together, within the same transaction, so a RESERVED row can never be
    left with an already-assigned identity by this operation itself.
    Constructed via a direct fixture UPDATE that satisfies
    trg_entry_reservation_expected_client_order_id_assignment's real shape
    requirement exactly (all five identity columns set together, matching a
    real envelope, state left at RESERVED) — going through the trigger with
    valid data, never bypassing or disabling it."""
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-preassigned"
    trigger_key = "trg-preassigned"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    conn = open_connection(db_path)
    conn.execute(
        "UPDATE entry_reservations SET expected_client_order_id = ?, "
        "client_order_id_scheme = 'strategy_signal_v1', client_order_id_scheme_version = 1, "
        "identity_source_type = 'trigger_signal_envelope', identity_source_id = ? "
        "WHERE entry_reservation_id = ?",
        (_canonical_id(STRATEGY_ID, SYMBOL, DECISION_TIME), trigger_key, entry_reservation_id),
    )
    conn.commit()
    conn.close()

    conn = open_connection(db_path)
    with pytest.raises(ReservationPersistenceInvariantError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()


# --------------------------------------------------------------------------
# Market-type boundary — equity only, resolved from config/settings.yaml
# --------------------------------------------------------------------------


def test_unknown_symbol_reservation_fails_closed_with_no_mutation(tmp_path):
    """The market boundary is resolved and enforced before branching between
    first admission and CLAIMED replay, and before any mutation — a
    reservation for a symbol entirely absent from config/settings.yaml (so
    resolve_entry_execution_terms cannot resolve any market_type for it, let
    alone an unsupported one) is rejected outright, never partially admitted.
    Grounded in the real, committed config — not merely assumed — via
    _real_market_type, which reads config/settings.yaml through the existing
    typed loader. BTC/USD is deliberately not used here: once
    _resolve_execution_terms is a genuine pass-through to
    store.resolve_entry_execution_terms (Step 2.2), crypto is a supported
    market_type and BTC/USD reservations admit successfully — see
    test_admit_reserved_accepts_btc_usd_limit_gtc_entry below."""
    assert _real_market_type(SYMBOL) == "equity"
    assert _real_market_type(UNKNOWN_SYMBOL) is None

    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-unknown"
    trigger_key = "trg-unknown"
    _create_reserved(
        db_path,
        entry_reservation_id=entry_reservation_id,
        trigger_key=trigger_key,
        strategy_id=UNKNOWN_STRATEGY_ID,
        symbol=UNKNOWN_SYMBOL,
        quantity_scale=8,
    )

    conn = open_connection(db_path)
    with pytest.raises(UnsupportedMarketTypeForAdmissionError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()

    conn = open_connection(db_path)
    reservation_row = conn.execute(
        "SELECT state, expected_client_order_id FROM entry_reservations "
        "WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    assert reservation_row["state"] == "RESERVED"
    assert reservation_row["expected_client_order_id"] is None
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    auth_row = conn.execute(
        "SELECT state, parent_client_order_id FROM contingent_protective_authorizations "
        "WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    assert auth_row["state"] == "PENDING_ENTRY"
    assert auth_row["parent_client_order_id"] is None
    conn.close()


def test_admit_reserved_accepts_btc_usd_limit_gtc_entry(tmp_path):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-btc-limit-gtc"
    trigger_key = "trg-btc-limit-gtc"
    _create_reserved(
        db_path,
        entry_reservation_id=entry_reservation_id,
        trigger_key=trigger_key,
        strategy_id=CRYPTO_STRATEGY_ID,
        symbol=CRYPTO_SYMBOL,
        quantity_scale=8,
    )

    conn = open_connection(db_path)
    record = Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    order_row = conn.execute(
        "SELECT order_type, time_in_force FROM orders WHERE client_order_id = ?",
        (record.claimed_client_order_id,),
    ).fetchone()
    assert order_row["order_type"] == "limit"
    assert order_row["time_in_force"] == "gtc"
    conn.close()


def test_admit_reserved_resolves_execution_terms_from_non_default_config_dir(tmp_path):
    """The equity SPY reservation resolves to crypto limit-GTC terms once
    `config_dir` names a settings.yaml that reclassifies SPY as market_type
    crypto — proving `Phase7BEntryReservationStore.__init__`'s new
    `config_dir` keyword is actually threaded into `_resolve_execution_terms`,
    not read from `DEFAULT_CONFIG_DIR` regardless of the argument."""
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-non-default-config"
    trigger_key = "trg-non-default-config"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "settings.yaml").write_text(
        "environment: paper\ntimezone: UTC\n"
        f"symbols:\n  - symbol: {SYMBOL}\n    market_type: crypto\n"
        "data:\n  provider: alpaca\n  feed_tier: iex\n"
        "logging:\n  level: INFO\n  format: json\n  directory: logs\n  filename: tradebot.log\n"
        "execution:\n  crypto_protective_stop_limit_buffer_bps: 50\n"
    )

    conn = open_connection(db_path)
    record = Phase7BEntryReservationStore(conn, config_dir=config_dir).admit_entry_reservation(
        entry_reservation_id
    )
    order_row = conn.execute(
        "SELECT order_type, time_in_force FROM orders WHERE client_order_id = ?",
        (record.claimed_client_order_id,),
    ).fetchone()
    assert order_row["order_type"] == "limit"
    assert order_row["time_in_force"] == "gtc"  # the tmp_path config reclassifies SPY as crypto
    conn.close()


# --------------------------------------------------------------------------
# Contingent-authorization protective-basis reconciliation
# --------------------------------------------------------------------------

_CPA_BASIS_MISMATCH_CASES = [
    ("strategy_id", "qqq_mean_reversion"),
    ("symbol", "QQQ"),
    ("quantity_scale", 5),
    ("authorized_quantity", 999),
]


@pytest.mark.parametrize(("field", "bad_value"), _CPA_BASIS_MISMATCH_CASES)
def test_cpa_basis_mismatch_on_reserved_admission_conflicts_and_rolls_back(
    tmp_path, field, bad_value
):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-basis-reserved"
    trigger_key = "trg-basis-reserved"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    conn = open_connection(db_path)
    conn.execute(
        f"UPDATE contingent_protective_authorizations SET {field} = ? "
        "WHERE entry_reservation_id = ?",
        (bad_value, entry_reservation_id),
    )
    conn.commit()
    conn.close()

    conn = open_connection(db_path)
    with pytest.raises(ContingentAuthorizationConflictError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()

    conn = open_connection(db_path)
    reservation_row = conn.execute(
        "SELECT state, expected_client_order_id FROM entry_reservations "
        "WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    assert reservation_row["state"] == "RESERVED"
    assert reservation_row["expected_client_order_id"] is None
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


@pytest.mark.parametrize(("field", "bad_value"), _CPA_BASIS_MISMATCH_CASES)
def test_cpa_basis_mismatch_on_claimed_replay_conflicts(admitted, field, bad_value):
    conn = open_connection(admitted["db_path"])
    conn.execute(
        f"UPDATE contingent_protective_authorizations SET {field} = ? "
        "WHERE entry_reservation_id = ?",
        (bad_value, admitted["entry_reservation_id"]),
    )
    conn.commit()
    conn.close()

    conn = open_connection(admitted["db_path"])
    with pytest.raises(ContingentAuthorizationConflictError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(admitted["entry_reservation_id"])
    conn.close()


def _create_position_episode(
    db_path: Path, *, position_episode_id: str, opened_at: datetime
) -> None:
    """Directly seeded: no production code anywhere creates position_episodes
    rows (position-episode opening is explicitly deferred beyond Slice 3,
    PROJECT.md §16) — this is the one narrowly-scoped fixture exception for
    this table, distinct from entry_reservations/contingent_protective_
    authorizations, both of which are created through real T1 in every test
    in this file."""
    conn = open_connection(db_path)
    conn.execute(
        "INSERT INTO position_episodes "
        "(position_episode_id, symbol, strategy_id, opened_at, state, quantity_scale) "
        "VALUES (?, ?, ?, ?, 'OPEN', 0)",
        (position_episode_id, SYMBOL, STRATEGY_ID, opened_at.isoformat()),
    )
    conn.commit()
    conn.close()


def test_cpa_position_episode_id_mismatch_on_reserved_admission_conflicts_and_rolls_back(
    tmp_path,
):
    """Genuine two-sided mismatch — not schema-unreachable. Verified
    directly: trg_entry_reservation_insert_shape does not constrain
    position_episode_id at all, and AdmissionStore.t1_decision_and_initial_
    reservation's real INSERT passes a caller-supplied position_episode_id
    straight through to both entry_reservations and its linked
    contingent_protective_authorizations row, atomically. The reservation
    and its authorization are created together, correctly linked to episode
    A through real T1; only the authorization is then moved to episode B,
    producing a genuine basis conflict admit_entry_reservation must catch."""
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-basis-episode-reserved"
    trigger_key = "trg-basis-episode-reserved"
    _create_position_episode(
        db_path, position_episode_id="pe-a-reserved", opened_at=datetime(2026, 7, 1, tzinfo=UTC)
    )
    _create_position_episode(
        db_path, position_episode_id="pe-b-reserved", opened_at=datetime(2026, 7, 2, tzinfo=UTC)
    )
    _create_reserved(
        db_path,
        entry_reservation_id=entry_reservation_id,
        trigger_key=trigger_key,
        position_episode_id="pe-a-reserved",
    )

    conn = open_connection(db_path)
    conn.execute(
        "UPDATE contingent_protective_authorizations SET position_episode_id = 'pe-b-reserved' "
        "WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    )
    conn.commit()
    conn.close()

    conn = open_connection(db_path)
    with pytest.raises(ContingentAuthorizationConflictError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()

    conn = open_connection(db_path)
    reservation_row = conn.execute(
        "SELECT state, expected_client_order_id FROM entry_reservations "
        "WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    assert reservation_row["state"] == "RESERVED"
    assert reservation_row["expected_client_order_id"] is None
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


def test_cpa_position_episode_id_mismatch_on_claimed_replay_conflicts(tmp_path):
    """Same genuine mismatch, on the CLAIMED replay path: both rows start
    correctly linked to episode A (a real, successful admission proves
    this), then only the authorization is moved to episode B, and a replay
    must detect the resulting conflict."""
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-basis-episode-replay"
    trigger_key = "trg-basis-episode-replay"
    _create_position_episode(
        db_path, position_episode_id="pe-a-replay", opened_at=datetime(2026, 7, 1, tzinfo=UTC)
    )
    _create_position_episode(
        db_path, position_episode_id="pe-b-replay", opened_at=datetime(2026, 7, 2, tzinfo=UTC)
    )
    _create_reserved(
        db_path,
        entry_reservation_id=entry_reservation_id,
        trigger_key=trigger_key,
        position_episode_id="pe-a-replay",
    )

    conn = open_connection(db_path)
    record = Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    assert record.state == "CLAIMED"
    conn.close()

    conn = open_connection(db_path)
    conn.execute(
        "UPDATE contingent_protective_authorizations SET position_episode_id = 'pe-b-replay' "
        "WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    )
    conn.commit()
    conn.close()

    conn = open_connection(db_path)
    with pytest.raises(ContingentAuthorizationConflictError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()


# --------------------------------------------------------------------------
# Envelope: absent / mismatched / evidence-invalid
# --------------------------------------------------------------------------


def test_missing_envelope_raises_not_found(tmp_path):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-no-envelope"
    trigger_key = "trg-no-envelope"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)
    conn = open_connection(db_path)
    conn.execute("DELETE FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,))
    conn.commit()
    conn.close()

    conn = open_connection(db_path)
    with pytest.raises(EnvelopeNotFoundError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()


def test_mismatched_envelope_strategy_raises_mismatch(tmp_path):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-mismatch"
    trigger_key = "trg-mismatch"
    _create_reserved(
        db_path,
        entry_reservation_id=entry_reservation_id,
        trigger_key=trigger_key,
        envelope_strategy_id="qqq_mean_reversion",
    )

    conn = open_connection(db_path)
    with pytest.raises(EnvelopeMismatchError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()


@pytest.mark.parametrize(
    "decision_time_text",
    [
        "not-a-timestamp",
        "2026-07-20T14:30:00",  # naive, no tzinfo
        "2026-07-20T14:30:00-05:00",  # non-UTC offset
    ],
)
def test_unparseable_decision_time_raises_evidence_invalid(tmp_path, decision_time_text):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-bad-time"
    trigger_key = "trg-bad-time"
    _create_reserved(
        db_path,
        entry_reservation_id=entry_reservation_id,
        trigger_key=trigger_key,
        envelope_decision_time_text=decision_time_text,
    )

    conn = open_connection(db_path)
    with pytest.raises(EnvelopeEvidenceInvalidError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()


def test_unparseable_decision_time_on_claimed_replay_raises_evidence_invalid(admitted):
    """Correction 2 (of the envelope round): the malformed-decision_time
    failure mode must be covered on the CLAIMED replay path too, not only
    on first-time admission."""
    conn = open_connection(admitted["db_path"])
    conn.execute(
        "UPDATE trigger_signal_envelopes SET decision_time = 'garbage' WHERE trigger_key = ?",
        (admitted["trigger_key"],),
    )
    conn.commit()
    conn.close()

    conn = open_connection(admitted["db_path"])
    with pytest.raises(EnvelopeEvidenceInvalidError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(admitted["entry_reservation_id"])
    conn.close()


def _entry_admission_snapshot(conn, entry_reservation_id: str) -> tuple:
    reservation = conn.execute(
        "SELECT state, expected_client_order_id, claimed_client_order_id, "
        "client_order_id_scheme, client_order_id_scheme_version, identity_source_type, "
        "identity_source_id, validation_revision FROM entry_reservations "
        "WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    authorization = conn.execute(
        "SELECT state, parent_client_order_id FROM contingent_protective_authorizations "
        "WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    orders = conn.execute(
        "SELECT client_order_id, status FROM orders ORDER BY client_order_id"
    ).fetchall()
    return tuple(reservation), tuple(authorization), tuple(tuple(row) for row in orders)


@pytest.mark.parametrize(
    "action",
    [
        SignalAction.EXIT_LONG.value,
        SignalAction.ENTER_SHORT.value,
        SignalAction.EXIT_SHORT.value,
        "corrupt_action",
    ],
)
def test_reserved_entry_rejects_non_enter_long_envelope_before_mutation(tmp_path, action):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-action"
    trigger_key = "trg-action"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    conn = open_connection(db_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET action = ? WHERE trigger_key = ?",
        (action, trigger_key),
    )
    conn.commit()
    before = _entry_admission_snapshot(conn, entry_reservation_id)
    statements: list[str] = []
    conn.set_trace_callback(statements.append)

    with pytest.raises(EntryReservationSignalActionMismatchError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)

    assert _entry_admission_snapshot(conn, entry_reservation_id) == before
    dml_prefixes = ("INSERT ", "UPDATE ", "DELETE ", "REPLACE ")
    assert [
        statement for statement in statements if statement.lstrip().upper().startswith(dml_prefixes)
    ] == []
    conn.close()


@pytest.mark.parametrize(
    "action",
    [
        SignalAction.EXIT_LONG.value,
        SignalAction.ENTER_SHORT.value,
        SignalAction.EXIT_SHORT.value,
        "corrupt_action",
    ],
)
def test_claimed_replay_rejects_non_enter_long_envelope_before_replay(tmp_path, action):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-action-replay"
    trigger_key = "trg-action-replay"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    conn = open_connection(db_path)
    first = Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    assert first.state == "CLAIMED"
    conn.execute(
        "UPDATE trigger_signal_envelopes SET action = ?, decision_time = 'garbage' "
        "WHERE trigger_key = ?",
        (action, trigger_key),
    )
    conn.commit()
    before = _entry_admission_snapshot(conn, entry_reservation_id)
    statements: list[str] = []
    conn.set_trace_callback(statements.append)

    with pytest.raises(EntryReservationSignalActionMismatchError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)

    assert _entry_admission_snapshot(conn, entry_reservation_id) == before
    dml_prefixes = ("INSERT ", "UPDATE ", "DELETE ", "REPLACE ")
    assert [
        statement for statement in statements if statement.lstrip().upper().startswith(dml_prefixes)
    ] == []
    conn.close()


# --------------------------------------------------------------------------
# Pre-existing orders (real OrderJournal, no broker)
# --------------------------------------------------------------------------


def test_preexisting_pending_submit_order_on_reserved_reservation_conflicts(tmp_path):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-preexisting"
    trigger_key = "trg-preexisting"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    client_order_id = _canonical_id(STRATEGY_ID, SYMBOL, DECISION_TIME)
    journal = OrderJournal(db_path=db_path)
    journal.record_order(
        Order(
            client_order_id=client_order_id,
            symbol=SYMBOL,
            side=OrderSide.BUY,
            quantity=10.0,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.DAY,
            limit_price=450.0,
            status=OrderStatus.PENDING_SUBMIT,
        ),
        build_canonical_identity(STRATEGY_ID, SYMBOL, OrderSide.BUY, DECISION_TIME),
        STRATEGY_ID,
    )

    conn = open_connection(db_path)
    with pytest.raises(PreexistingOrderConflictError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()

    # nothing durable was written by the failed admission attempt
    conn = open_connection(db_path)
    row = conn.execute(
        "SELECT state, expected_client_order_id FROM entry_reservations "
        "WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    assert row["state"] == "RESERVED"
    assert row["expected_client_order_id"] is None
    conn.close()


def test_preexisting_order_progressed_past_pending_submit_raises_bypass_error(tmp_path):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-bypass"
    trigger_key = "trg-bypass"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    client_order_id = _canonical_id(STRATEGY_ID, SYMBOL, DECISION_TIME)
    journal = OrderJournal(db_path=db_path)
    canonical_identity = build_canonical_identity(STRATEGY_ID, SYMBOL, OrderSide.BUY, DECISION_TIME)
    base = Order(
        client_order_id=client_order_id,
        symbol=SYMBOL,
        side=OrderSide.BUY,
        quantity=10.0,
        order_type=OrderType.LIMIT,
        time_in_force=TimeInForce.DAY,
        limit_price=450.0,
        status=OrderStatus.PENDING_SUBMIT,
    )
    journal.record_order(base, canonical_identity, STRATEGY_ID)
    # Advance the journaled status — real local upsert, no broker involved.
    journal.record_order(
        base.model_copy(update={"status": OrderStatus.SUBMITTED, "broker_order_id": "bkr-1"}),
        canonical_identity,
        STRATEGY_ID,
    )

    conn = open_connection(db_path)
    with pytest.raises(PreexistingOrderBypassedAdmissionError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()


# --------------------------------------------------------------------------
# Contingent-authorization states (Correction 3)
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_state",
    ["CLAIMED", "PARTIALLY_ACTIVE", "FULLY_ACTIVE", "CONVERTED", "RELEASED", "TERMINAL"],
)
def test_invalid_authorization_state_conflicts_and_rolls_back(tmp_path, bad_state):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-auth-state"
    trigger_key = "trg-auth-state"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    conn = open_connection(db_path)
    conn.execute(
        "UPDATE contingent_protective_authorizations SET state = ?, updated_at = ? "
        "WHERE entry_reservation_id = ?",
        (bad_state, datetime.now(UTC).isoformat(), entry_reservation_id),
    )
    conn.commit()
    conn.close()

    conn = open_connection(db_path)
    with pytest.raises(ContingentAuthorizationConflictError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()

    # full rollback: identity assignment, order insert, and claim from this
    # same failed call must not persist.
    conn = open_connection(db_path)
    row = conn.execute(
        "SELECT state, expected_client_order_id, claimed_client_order_id "
        "FROM entry_reservations WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    assert row["state"] == "RESERVED"
    assert row["expected_client_order_id"] is None
    assert row["claimed_client_order_id"] is None
    expected_client_order_id = _canonical_id(STRATEGY_ID, SYMBOL, DECISION_TIME)
    order_row = conn.execute(
        "SELECT 1 FROM orders WHERE client_order_id = ?", (expected_client_order_id,)
    ).fetchone()
    assert order_row is None
    conn.close()


def test_pending_entry_authorization_with_parent_id_already_set_conflicts(tmp_path):
    """Defensive-only: no committed production code can produce this shape
    (T1 always leaves parent_client_order_id NULL; every code path that sets
    it also moves state off PENDING_ENTRY in the same operation). Constructed
    via a direct, minimal fixture mutation to prove the guard itself."""
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-auth-inconsistent"
    trigger_key = "trg-auth-inconsistent"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    stale_client_order_id = "tb-" + "1" * 32
    journal = OrderJournal(db_path=db_path)
    journal.record_order(
        Order(
            client_order_id=stale_client_order_id,
            symbol=SYMBOL,
            side=OrderSide.BUY,
            quantity=1.0,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.DAY,
            limit_price=1.0,
            status=OrderStatus.PENDING_SUBMIT,
        ),
        "unrelated-order-for-fk-satisfaction",
        STRATEGY_ID,
    )

    conn = open_connection(db_path)
    conn.execute(
        "UPDATE contingent_protective_authorizations SET parent_client_order_id = ? "
        "WHERE entry_reservation_id = ?",
        (stale_client_order_id, entry_reservation_id),
    )
    conn.commit()
    conn.close()

    conn = open_connection(db_path)
    with pytest.raises(ContingentAuthorizationConflictError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()


def test_missing_authorization_raises_not_found(tmp_path):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-no-auth"
    trigger_key = "trg-no-auth"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    conn = open_connection(db_path)
    conn.execute(
        "DELETE FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    )
    conn.commit()
    conn.close()

    conn = open_connection(db_path)
    with pytest.raises(ContingentAuthorizationNotFoundError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()


# --------------------------------------------------------------------------
# Active-hold enforcement — database-authoritative, no precheck
# --------------------------------------------------------------------------


def test_active_hold_blocks_claim_and_rolls_back(tmp_path):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-held"
    trigger_key = "trg-held"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    conn = open_connection(db_path)
    hold_id = new_id("hold")
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, trigger_key, observing_attempt_id, observed_terminal_evaluation_id, "
        "reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', ?, NULL, NULL, "
        "'trigger_relationship_unresolvable', '{}', ?, 'ACTIVE')",
        (hold_id, trigger_key, 1700000000000000),
    )
    conn.commit()
    conn.close()

    conn = open_connection(db_path)
    with pytest.raises(EntryReservationBlockedByHoldError):
        Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    conn.close()

    conn = open_connection(db_path)
    row = conn.execute(
        "SELECT state, expected_client_order_id FROM entry_reservations "
        "WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    assert row["state"] == "RESERVED"
    assert row["expected_client_order_id"] is None
    expected_client_order_id = _canonical_id(STRATEGY_ID, SYMBOL, DECISION_TIME)
    order_row = conn.execute(
        "SELECT 1 FROM orders WHERE client_order_id = ?", (expected_client_order_id,)
    ).fetchone()
    assert order_row is None
    conn.close()


# --------------------------------------------------------------------------
# Restart / reconstruction
# --------------------------------------------------------------------------


def test_state_survives_connection_restart(admitted):
    conn = open_connection(admitted["db_path"])
    record = Phase7BEntryReservationStore(conn).get_entry_reservation(
        admitted["entry_reservation_id"]
    )
    assert record is not None
    assert record.state == "CLAIMED"
    assert record.claimed_client_order_id == admitted["client_order_id"]
    conn.close()


# --------------------------------------------------------------------------
# python -O
# --------------------------------------------------------------------------


def test_domain_exceptions_survive_python_dash_o(tmp_path):
    script = textwrap.dedent("""
        import sys
        from pathlib import Path
        sys.path.insert(0, {src!r})
        from tradebot.execution.admission.phase7b_entry_reservation_models import (
            EntryReservationNotFoundError,
            Phase7BReservationError,
        )
        assert issubclass(EntryReservationNotFoundError, Phase7BReservationError)

        from tradebot.core.sqlite_util import open_connection
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.schema import init_schema
        from tradebot.execution.admission.phase7b_entry_reservation_store import (
            Phase7BEntryReservationStore,
        )

        db_path = Path({db_path!r})
        conn = open_connection(db_path)
        init_schema(conn)
        migrate_phase7b_schema(conn)
        try:
            Phase7BEntryReservationStore(conn).admit_entry_reservation("does-not-exist")
        except EntryReservationNotFoundError:
            pass
        else:
            raise SystemExit("expected EntryReservationNotFoundError")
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
