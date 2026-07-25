"""Tests for tradebot.execution.admission.store.AdmissionStore: T1/T2a/T2b/
T5/T7 transaction primitives, contingent-authorization state transitions,
and unit-of-work rollback (Phase 7A, architecture review items 2-4, 6-9)."""

import pytest

from tradebot.core.identity import build_expected_child_spec_id
from tradebot.core.models import OrderStatus
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.models import (
    ExpectedChildSpec,
    ResolvedChildEvidence,
    T2bIngestionOutcome,
)
from tradebot.execution.admission.store import (
    CONTINGENT_AUTHORIZATION_TRANSITIONS,
    AdmissionRowMissingError,
    AdmissionStore,
    InvalidStateTransitionError,
    ReservationConflictError,
)
from tradebot.execution.journal import OrderJournal

EXPECTED_CHILD = ExpectedChildSpec(
    parent_client_order_id="tb-parent-1",
    symbol="SPY",
    max_quantity=100,
    quantity_scale=6,
    stop_price=48500,
    price_scale=2,
    order_type="stop",
    time_in_force="day",
)


def _store(tmp_path) -> AdmissionStore:
    return AdmissionStore(db_path=tmp_path / "journal.sqlite3")


def _admit_decision_with_entry_reservation(store: AdmissionStore, trigger_key="trg-1") -> str:
    store.t1_decision_and_initial_reservation(
        trigger_key=trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": f"er-{trigger_key}",
            "strategy_id": "spy_mean_reversion",
            "symbol": "SPY",
            "quantity_scale": 6,
            "price_scale": 2,
            "money_scale": 4,
            "original_quantity": 100_000_000,  # 100 shares @ scale 6
            "max_limit_price": 25000,  # $250.00 @ scale 2
            "original_notional": 250_000_0000,  # @ scale 4
            "original_risk_amount": 20_000_0000,
            "expires_at": "2026-07-20T20:00:00+00:00",
        },
    )
    return f"er-{trigger_key}"


# --- T1 ---


def test_t1_records_decision_and_reservation_atomically(tmp_path):
    store = _store(tmp_path)
    _admit_decision_with_entry_reservation(store)

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        decision = conn.execute(
            "SELECT state, reservation_id FROM risk_decisions WHERE trigger_key = 'trg-1'"
        ).fetchone()
        assert decision["state"] == "ADMITTED"
        assert decision["reservation_id"] == "er-trg-1"

        reservation = conn.execute(
            "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert reservation["state"] == "RESERVED"

        contingent = conn.execute(
            "SELECT state, authorized_quantity FROM contingent_protective_authorizations "
            "WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert contingent["state"] == "PENDING_ENTRY"
        assert contingent["authorized_quantity"] == 100_000_000
    finally:
        conn.close()


def test_t1_is_idempotent_on_trigger_key(tmp_path):
    store = _store(tmp_path)
    _admit_decision_with_entry_reservation(store)
    # A second call with the same trigger_key must not create a second
    # reservation or a second risk_decisions row.
    result = store.t1_decision_and_initial_reservation(
        trigger_key="trg-1",
        trigger_type="strategy_signal",
        decision_state="FINAL_POLICY_REJECTED",  # deliberately different — must be ignored
        entry_reservation=None,
    )
    assert result == "ADMITTED"  # the ORIGINAL decision, not the new call's state

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        count = conn.execute(
            "SELECT COUNT(*) AS c FROM entry_reservations WHERE trigger_key = 'trg-1'"
        ).fetchone()["c"]
        assert count == 1
    finally:
        conn.close()


# --- T2a / T2b happy path ---


def test_t2a_then_t2b_full_resolution(tmp_path):
    store = _store(tmp_path)
    _admit_decision_with_entry_reservation(store)

    expected_id = store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id="tb-parent-1",
        canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=EXPECTED_CHILD,
    )
    assert expected_id == build_expected_child_spec_id("tb-parent-1", "stop_child")

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        parent = conn.execute(
            "SELECT status FROM orders WHERE client_order_id = 'tb-parent-1'"
        ).fetchone()
        assert parent["status"] == "pending_submit"
        reservation = conn.execute(
            "SELECT state, claimed_client_order_id FROM entry_reservations "
            "WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert reservation["state"] == "CLAIMED"
        assert reservation["claimed_client_order_id"] == "tb-parent-1"
        contingent = conn.execute(
            "SELECT state FROM contingent_protective_authorizations "
            "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
        ).fetchone()
        assert contingent["state"] == "CLAIMED"
    finally:
        conn.close()

    result = store.t2b_response_ingestion(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[
            ResolvedChildEvidence(
                child_client_order_id="alpaca-child-xyz",
                broker_child_order_id="alpaca-child-broker-id",
                symbol="SPY",
                side="sell",
                quantity=100,
                quantity_scale=6,
                stop_price=48500,
                price_scale=2,
                order_type="stop",
                time_in_force="day",
                status="held",
                evidence="submit_order() synchronous response, legs[0]",
            )
        ],
    )
    assert result.outcome == T2bIngestionOutcome.RESOLVED

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        child_order = conn.execute(
            "SELECT status, broker_order_id FROM orders WHERE client_order_id = 'alpaca-child-xyz'"
        ).fetchone()
        assert child_order["status"] == "held"
        assert child_order["broker_order_id"] == "alpaca-child-broker-id"

        oto_child = conn.execute(
            "SELECT child_client_order_id FROM oto_children WHERE expected_child_spec_id = ?",
            (expected_id,),
        ).fetchone()
        assert oto_child["child_client_order_id"] == "alpaca-child-xyz"

        reservation = conn.execute(
            "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert reservation["state"] == "SUBMITTED"
    finally:
        conn.close()


# --- T2a idempotency and conflict ---


def test_t2a_retry_with_same_parent_id_is_idempotent(tmp_path):
    store = _store(tmp_path)
    _admit_decision_with_entry_reservation(store)
    first = store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id="tb-parent-1",
        canonical_identity="x",
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=EXPECTED_CHILD,
    )
    second = store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id="tb-parent-1",
        canonical_identity="x",
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=EXPECTED_CHILD,
    )
    assert first == second

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        count = conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"]
        assert count == 1  # not double-journaled
    finally:
        conn.close()


def test_t2a_rejects_claiming_an_already_claimed_reservation_with_a_different_parent(tmp_path):
    store = _store(tmp_path)
    _admit_decision_with_entry_reservation(store)
    store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id="tb-parent-1",
        canonical_identity="x",
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=EXPECTED_CHILD,
    )
    with pytest.raises(ReservationConflictError):
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-DIFFERENT",
            canonical_identity="x",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=EXPECTED_CHILD.model_copy(
                update={"parent_client_order_id": "tb-parent-DIFFERENT"}
            ),
        )


# --- T2b idempotency and conflict (item 3's adversarial requirement) ---


def _resolved_child(**overrides) -> ResolvedChildEvidence:
    defaults = dict(
        child_client_order_id="alpaca-child-xyz",
        broker_child_order_id="alpaca-child-broker-id",
        symbol="SPY",
        side="sell",
        quantity=100,
        quantity_scale=6,
        stop_price=48500,
        price_scale=2,
        order_type="stop",
        time_in_force="day",
        status="held",
        evidence="test evidence",
    )
    defaults.update(overrides)
    return ResolvedChildEvidence(**defaults)


def _admitted_and_t2a(store: AdmissionStore) -> None:
    _admit_decision_with_entry_reservation(store)
    store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id="tb-parent-1",
        canonical_identity="x",
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=EXPECTED_CHILD,
    )


def test_t2b_duplicate_ingestion_with_identical_evidence_is_a_noop(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    kwargs = dict(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child()],
    )
    first = store.t2b_response_ingestion(**kwargs)
    second = store.t2b_response_ingestion(**kwargs)
    assert first.outcome == T2bIngestionOutcome.RESOLVED
    assert second.outcome == T2bIngestionOutcome.ALREADY_RESOLVED_MATCHING

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        count = conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"]
        assert count == 1  # never double-inserted
    finally:
        conn.close()


def test_t2b_conflicting_replay_is_never_silently_overwritten(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    store.t2b_response_ingestion(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(child_client_order_id="alpaca-child-FIRST")],
    )
    result = store.t2b_response_ingestion(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(child_client_order_id="alpaca-child-SECOND-CONFLICTING")],
    )
    assert result.outcome == T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_REPLAY

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        recorded = conn.execute("SELECT child_client_order_id FROM oto_children").fetchone()
        assert recorded["child_client_order_id"] == "alpaca-child-FIRST"  # unchanged
        decision = conn.execute(
            "SELECT state FROM risk_decisions WHERE trigger_key = 'trg-1'"
        ).fetchone()
        assert decision["state"] == "MANUAL_RESOLUTION_REQUIRED"
    finally:
        conn.close()


def test_t2b_zero_children_blocks_the_trigger(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    result = store.t2b_response_ingestion(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[],
    )
    assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_ZERO_CHILDREN
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        decision = conn.execute(
            "SELECT state FROM risk_decisions WHERE trigger_key = 'trg-1'"
        ).fetchone()
        assert decision["state"] == "INTEGRITY_BLOCKED"
    finally:
        conn.close()


def test_t2b_multiple_children_blocks_the_trigger(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    result = store.t2b_response_ingestion(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[
            _resolved_child(child_client_order_id="c1"),
            _resolved_child(child_client_order_id="c2"),
        ],
    )
    assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MULTIPLE_CHILDREN


@pytest.mark.parametrize(
    "override",
    [
        {"symbol": "QQQ"},
        {"side": "buy"},
        {"quantity": 50},
        {"stop_price": 1},
        {"order_type": "stop_limit"},
        {"time_in_force": "gtc"},
    ],
)
def test_t2b_spec_mismatch_blocks_the_trigger(tmp_path, override):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    result = store.t2b_response_ingestion(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(**override)],
    )
    assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH


# --- contingent_protective_authorizations transitions (item 4) ---


def test_contingent_authorization_transitions_table_is_publicly_importable():
    """Phase 7B Slice 3 imports this exact table by reference (PROJECT.md
    §16) rather than duplicating its values — a rename-only exposure, no
    behavior change. This regression proves the public name carries the
    same, unmodified transition rules."""
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["PENDING_ENTRY"] == frozenset({"CLAIMED"})
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["CLAIMED"] == frozenset(
        {"PARTIALLY_ACTIVE", "FULLY_ACTIVE", "RELEASED"}
    )
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["PARTIALLY_ACTIVE"] == frozenset(
        {"FULLY_ACTIVE", "CONVERTED", "RELEASED", "TERMINAL"}
    )
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["FULLY_ACTIVE"] == frozenset(
        {"CONVERTED", "TERMINAL"}
    )
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["CONVERTED"] == frozenset()
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["RELEASED"] == frozenset()
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["TERMINAL"] == frozenset()


def test_valid_contingent_authorization_transitions(tmp_path):
    store = _store(tmp_path)
    _admit_decision_with_entry_reservation(store)
    store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
    store.transition_contingent_authorization("cpa-er-trg-1", "PARTIALLY_ACTIVE")
    store.transition_contingent_authorization("cpa-er-trg-1", "FULLY_ACTIVE")
    store.transition_contingent_authorization("cpa-er-trg-1", "CONVERTED")


@pytest.mark.parametrize(
    ("from_state", "to_state"),
    [
        ("PENDING_ENTRY", "FULLY_ACTIVE"),  # must go through CLAIMED first
        ("PENDING_ENTRY", "CONVERTED"),
        ("CLAIMED", "CONVERTED"),  # must pass through PARTIALLY_ACTIVE or FULLY_ACTIVE
        ("CONVERTED", "CLAIMED"),  # terminal-ish, no transitions out
        ("RELEASED", "CLAIMED"),
        ("TERMINAL", "FULLY_ACTIVE"),
    ],
)
def test_invalid_contingent_authorization_transitions_are_rejected(tmp_path, from_state, to_state):
    store = _store(tmp_path)
    _admit_decision_with_entry_reservation(store)
    # Drive to from_state via only valid intermediate transitions where needed.
    path = {
        "PENDING_ENTRY": [],
        "CLAIMED": ["CLAIMED"],
        "PARTIALLY_ACTIVE": ["CLAIMED", "PARTIALLY_ACTIVE"],
        "FULLY_ACTIVE": ["CLAIMED", "FULLY_ACTIVE"],
        "CONVERTED": ["CLAIMED", "FULLY_ACTIVE", "CONVERTED"],
        "RELEASED": ["CLAIMED", "RELEASED"],
        "TERMINAL": ["CLAIMED", "FULLY_ACTIVE", "TERMINAL"],
    }[from_state]
    for step in path:
        store.transition_contingent_authorization("cpa-er-trg-1", step)

    with pytest.raises(InvalidStateTransitionError):
        store.transition_contingent_authorization("cpa-er-trg-1", to_state)


# --- T5 / T7 ---


def test_t5_records_cancellation_intent_as_requested(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id="tb-parent-1"
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        row = conn.execute(
            "SELECT state FROM cancellation_intents WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()
        assert row["state"] == "REQUESTED"
    finally:
        conn.close()


def test_t5_is_idempotent(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id="tb-parent-1"
    )
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id="tb-parent-1"
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        count = conn.execute(
            "SELECT COUNT(*) AS c FROM cancellation_intents WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()["c"]
        assert count == 1
    finally:
        conn.close()


def test_t7_resolves_cancellation_outcome(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id="tb-parent-1"
    )
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1",
        resolved_state="CONFIRMED_CANCELED",
        evidence="nested read confirmed both parent and child canceled",
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        row = conn.execute(
            "SELECT state, resolved_at FROM cancellation_intents "
            "WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()
        assert row["state"] == "CONFIRMED_CANCELED"
        assert row["resolved_at"] is not None
    finally:
        conn.close()


def test_t7_can_durably_record_still_ambiguous(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id="tb-parent-1"
    )
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1",
        resolved_state="AMBIGUOUS",
        evidence="repeated nested reads still disagree",
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        row = conn.execute(
            "SELECT state FROM cancellation_intents WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()
        assert row["state"] == "AMBIGUOUS"
    finally:
        conn.close()


# --- unit-of-work rollback ---


def test_unit_of_work_rolls_back_entirely_on_failure(tmp_path, monkeypatch):
    store = _store(tmp_path)
    _admit_decision_with_entry_reservation(store)

    # sqlite3.Connection is a C-extension type — its methods cannot be
    # monkeypatched directly. Patch a plain Python method on AdmissionStore
    # instead: _transition_contingent_authorization runs AFTER the order
    # insert and the entry_reservations claim within T2a's single
    # transaction, so making it raise proves those earlier writes are
    # rolled back too, not just the failing statement itself.
    def _boom(self, conn, contingent_authorization_id, new_state):
        raise RuntimeError("simulated crash mid-transaction")

    monkeypatch.setattr(
        "tradebot.execution.admission.store.AdmissionStore._transition_contingent_authorization",
        _boom,
    )
    with pytest.raises(RuntimeError, match="simulated crash"):
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="x",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=EXPECTED_CHILD,
        )
    monkeypatch.undo()

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        # Neither the order row nor the reservation claim nor the contingent
        # authorization transition survived — all-or-nothing.
        order_count = conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"]
        assert order_count == 0
        reservation = conn.execute(
            "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert reservation["state"] == "RESERVED"  # NOT CLAIMED — rolled back
        contingent = conn.execute(
            "SELECT state FROM contingent_protective_authorizations "
            "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
        ).fetchone()
        assert contingent["state"] == "PENDING_ENTRY"  # NOT CLAIMED — rolled back
    finally:
        conn.close()


# --- Phase 7A audit amendment (Cowork, 2026-07-19) regression tests ---

# --- item 1: scaled OTO child values must reach the journal converted ---


def test_t2b_journals_resolved_child_quantity_and_stop_price_in_real_units(tmp_path):
    """Reproduces the exact audit-probe example: a child meant to be 5.0
    shares with an $182.00 stop must be journaled as 5.0 / 182.0, never as
    the raw scaled integers 5,000,000 / 18,200."""
    store = _store(tmp_path)
    _admit_decision_with_entry_reservation(store)
    store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id="tb-parent-1",
        canonical_identity="x",
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=EXPECTED_CHILD.model_copy(
            update={"max_quantity": 5_000_000, "stop_price": 18200}
        ),
    )
    result = store.t2b_response_ingestion(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="submitted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(quantity=5_000_000, stop_price=18200)],
    )
    assert result.outcome == T2bIngestionOutcome.RESOLVED

    journal = OrderJournal(db_path=tmp_path / "journal.sqlite3")
    child_order = journal.get_order("alpaca-child-xyz")
    assert child_order is not None
    assert child_order.quantity == 5.0
    assert child_order.stop_price == 182.0
    assert child_order.status == OrderStatus.HELD

    parent_order = journal.get_order("tb-parent-1")
    assert parent_order is not None
    assert parent_order.quantity == 100.0
    assert parent_order.limit_price == 10.00


# --- item 2: _block_trigger must never silently no-op ---


def test_block_trigger_raises_when_risk_decision_row_is_missing(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        conn.execute("DELETE FROM risk_decisions WHERE trigger_key = 'trg-1'")
        conn.commit()
    finally:
        conn.close()

    with pytest.raises(AdmissionRowMissingError):
        store.t2b_response_ingestion(
            parent_client_order_id="tb-parent-1",
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[],
        )

    # The whole T2b transaction rolled back — the parent order row is
    # exactly as T2a left it, no partial evidence leaked through.
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        parent = conn.execute(
            "SELECT status, broker_order_id FROM orders WHERE client_order_id = 'tb-parent-1'"
        ).fetchone()
        assert parent["status"] == "pending_submit"
        assert parent["broker_order_id"] is None
    finally:
        conn.close()


# --- item 5: _spec_mismatch must compare quantity_scale and price_scale ---


@pytest.mark.parametrize("override", [{"quantity_scale": 8}, {"price_scale": 4}])
def test_t2b_scale_mismatch_blocks_the_trigger(tmp_path, override):
    """Identical scaled-integer values at different scales represent
    different real quantities/prices and must be treated as conflicting
    evidence, not accepted as matching."""
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    result = store.t2b_response_ingestion(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(**override)],
    )
    assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH


# --- item 6: valid parent broker evidence must survive every blocked path ---


def test_valid_parent_evidence_preserved_when_t2b_blocks_on_zero_children(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    result = store.t2b_response_ingestion(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[],
    )
    assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_ZERO_CHILDREN

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        parent = conn.execute(
            "SELECT status, broker_order_id, filled_quantity FROM orders "
            "WHERE client_order_id = 'tb-parent-1'"
        ).fetchone()
        assert parent["status"] == "accepted"
        assert parent["broker_order_id"] == "alpaca-parent-abc"
        assert parent["filled_quantity"] == 0.0

        child_count = conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"]
        assert child_count == 0

        decision = conn.execute(
            "SELECT state FROM risk_decisions WHERE trigger_key = 'trg-1'"
        ).fetchone()
        assert decision["state"] == "INTEGRITY_BLOCKED"
    finally:
        conn.close()


def test_valid_parent_evidence_preserved_when_t2b_blocks_on_spec_mismatch(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    result = store.t2b_response_ingestion(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-broker-mismatch",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(symbol="QQQ")],
    )
    assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        parent = conn.execute(
            "SELECT broker_order_id FROM orders WHERE client_order_id = 'tb-parent-1'"
        ).fetchone()
        assert parent["broker_order_id"] == "alpaca-parent-broker-mismatch"
        # The mismatched (invalid) child evidence must never be journaled
        # or linked, even though the parent's own evidence was retained.
        rejected = conn.execute("SELECT COUNT(*) AS c FROM orders WHERE symbol = 'QQQ'").fetchone()
        assert rejected["c"] == 0
    finally:
        conn.close()


def test_valid_parent_evidence_preserved_when_t2b_blocks_on_conflicting_replay(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    store.t2b_response_ingestion(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(child_client_order_id="alpaca-child-FIRST")],
    )
    result = store.t2b_response_ingestion(
        parent_client_order_id="tb-parent-1",
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="filled",
        parent_filled_quantity=100.0,
        children=[_resolved_child(child_client_order_id="alpaca-child-SECOND-CONFLICTING")],
    )
    assert result.outcome == T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_REPLAY

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        parent = conn.execute(
            "SELECT status, filled_quantity FROM orders WHERE client_order_id = 'tb-parent-1'"
        ).fetchone()
        assert parent["status"] == "filled"
        assert parent["filled_quantity"] == 100.0

        second_child = conn.execute(
            "SELECT COUNT(*) AS c FROM orders WHERE client_order_id = "
            "'alpaca-child-SECOND-CONFLICTING'"
        ).fetchone()
        assert second_child["c"] == 0  # never journaled or linked

        decision = conn.execute(
            "SELECT state FROM risk_decisions WHERE trigger_key = 'trg-1'"
        ).fetchone()
        assert decision["state"] == "MANUAL_RESOLUTION_REQUIRED"
    finally:
        conn.close()


# --- item 4: T7 cancellation transitions must be existence-guarded and
# regression-safe ---


def test_t7_raises_when_cancellation_intent_is_missing(tmp_path):
    store = _store(tmp_path)
    with pytest.raises(AdmissionRowMissingError):
        store.t7_cancellation_outcome_resolution(
            cancellation_intent_id="ci-does-not-exist",
            resolved_state="CONFIRMED_CANCELED",
            evidence="no such intent",
        )


def test_t7_valid_forward_transition_through_submitted_to_broker(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id="tb-parent-1"
    )
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1",
        resolved_state="SUBMITTED_TO_BROKER",
        evidence="broker acked the cancel request",
    )
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1",
        resolved_state="CONFIRMED_CANCELED",
        evidence="nested read confirmed both parent and child canceled",
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        row = conn.execute(
            "SELECT state FROM cancellation_intents WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()
        assert row["state"] == "CONFIRMED_CANCELED"
    finally:
        conn.close()


def test_t7_same_state_replay_is_idempotent_noop(tmp_path):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id="tb-parent-1"
    )
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1",
        resolved_state="CONFIRMED_CANCELED",
        evidence="first observation",
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        first = conn.execute(
            "SELECT resolved_at, resolution_evidence_json FROM cancellation_intents "
            "WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()
    finally:
        conn.close()

    # A replay of the row's current state must not raise and must not be
    # treated as a transition — the original evidence is left untouched.
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1",
        resolved_state="CONFIRMED_CANCELED",
        evidence="replayed observation, must be ignored",
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        second = conn.execute(
            "SELECT state, resolved_at, resolution_evidence_json FROM cancellation_intents "
            "WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()
        assert second["state"] == "CONFIRMED_CANCELED"
        assert second["resolved_at"] == first["resolved_at"]
        assert second["resolution_evidence_json"] == first["resolution_evidence_json"]
    finally:
        conn.close()


@pytest.mark.parametrize(
    "terminal_state",
    [
        "CONFIRMED_CANCELED",
        "CONFIRMED_FILLED_INSTEAD",
        "CONFIRMED_PARTIAL_THEN_CANCELED",
        "RESOLVED_MANUALLY",
    ],
)
@pytest.mark.parametrize("regression_target", ["REQUESTED", "SUBMITTED_TO_BROKER", "AMBIGUOUS"])
def test_t7_rejects_regression_from_every_terminal_state(
    tmp_path, terminal_state, regression_target
):
    store = _store(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id="tb-parent-1"
    )
    # RESOLVED_MANUALLY is only reachable via AMBIGUOUS; every other
    # terminal state is reachable directly from REQUESTED.
    if terminal_state == "RESOLVED_MANUALLY":
        store.t7_cancellation_outcome_resolution(
            cancellation_intent_id="ci-1", resolved_state="AMBIGUOUS", evidence="ambiguous first"
        )
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1", resolved_state=terminal_state, evidence="reached terminal"
    )

    with pytest.raises(InvalidStateTransitionError):
        store.t7_cancellation_outcome_resolution(
            cancellation_intent_id="ci-1",
            resolved_state=regression_target,
            evidence="attempted regression",
        )
