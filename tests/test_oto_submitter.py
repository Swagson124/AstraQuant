"""Tests for tradebot.execution.oto_submitter.OtoSubmitter: the T2a ->
broker RPC -> T2b orchestration (Phase 7A, architecture review item 1).

Uses a fake OtoOrderPort — never brokers/alpaca — so these tests also
prove the orchestration stays broker-agnostic by construction, matching
this project's existing convention for OrderManager/Reconciler tests.
"""

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tradebot.core.models import OrderSide, SignalAction
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.models import (
    ExpectedChildSpec,
    ResolvedChildEvidence,
    T2bIngestionOutcome,
)
from tradebot.execution.admission.phase7b_entry_reservation_store import (
    Phase7BEntryReservationStore,
)
from tradebot.execution.admission.phase7b_schema import (
    MIGRATION_CHECKSUM_V5,
    migrate_phase7b_schema,
)
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import AdmissionStore, T2aBindingViolationError
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.execution.oto_submitter import OtoParentSubmissionResult, OtoSubmitter


class _FakeOtoPort:
    def __init__(self):
        self.submit_calls: list[dict] = []
        self.raise_on_submit: Exception | None = None
        self._broker_state: dict[str, OtoParentSubmissionResult] = {}

    def submit_oto(self, **kwargs) -> OtoParentSubmissionResult:
        self.submit_calls.append(kwargs)
        # The port receives real (unscaled) values, as a real broker
        # adapter would — scale back to match what T2a recorded in
        # oto_expected_children (quantity_scale=6, price_scale=2 in these
        # tests) for the expected/actual spec comparison to line up.
        result = OtoParentSubmissionResult(
            broker_order_id=f"broker-{kwargs['client_order_id']}",
            status="accepted",
            filled_quantity=0.0,
            child=ResolvedChildEvidence(
                child_client_order_id=f"alpaca-child-{kwargs['client_order_id']}",
                broker_child_order_id=f"broker-child-{kwargs['client_order_id']}",
                symbol=kwargs["symbol"],
                side="sell",
                quantity=round(kwargs["quantity"] * 1_000_000),
                quantity_scale=6,
                stop_price=round(kwargs["stop_price"] * 100),
                price_scale=2,
                order_type="stop",
                time_in_force=kwargs["time_in_force"],
                status="held",
                evidence="fake port submit_oto response",
            ),
        )
        # The broker accepts the order regardless of whether our own call
        # then successfully returns — store the broker-side state first so
        # a simulated "we lost the response" failure below still leaves
        # something for recover_oto() to find, exactly like a real network
        # timeout after the broker has already processed the request.
        self._broker_state[kwargs["client_order_id"]] = result
        if self.raise_on_submit is not None:
            raise self.raise_on_submit
        return result

    def recover_oto(self, *, client_order_id: str) -> OtoParentSubmissionResult | None:
        return self._broker_state.get(client_order_id)


def legacy_pre_phase7b_store(tmp_path) -> AdmissionStore:
    """Builds the pre-v5 compatibility store for legacy submitter-path tests only."""
    return AdmissionStore(db_path=tmp_path / "journal.sqlite3")


def _admit(store: AdmissionStore, trigger_key="trg-1") -> None:
    store.t1_decision_and_initial_reservation(
        trigger_key=trigger_key,
        trigger_type="startup_protection_sweep",
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": f"er-{trigger_key}",
            "strategy_id": "spy_mean_reversion",
            "symbol": "SPY",
            "quantity_scale": 6,
            "price_scale": 2,
            "money_scale": 4,
            "original_quantity": 100_000_000,
            "max_limit_price": 25000,
            "original_notional": 250_000_0000,
            "original_risk_amount": 20_000_0000,
            "expires_at": "2026-07-20T20:00:00+00:00",
        },
    )


# --- Migrated-schema T2a adoption mismatch/broker-port barrier coverage
# (Phase 7 audit remediation, Task 1) ---

_MIGRATED_STRATEGY_ID = "spy_migrated_oto"
_MIGRATED_SYMBOL = "SPY"
_MIGRATED_DECISION_TIME = datetime(2026, 8, 4, 14, 30, 0, tzinfo=UTC)


def _seed_migrated_envelope(
    db_path: Path,
    *,
    trigger_key: str,
    strategy_id: str = _MIGRATED_STRATEGY_ID,
    symbol: str = _MIGRATED_SYMBOL,
    decision_time: datetime = _MIGRATED_DECISION_TIME,
    action: str = SignalAction.ENTER_LONG.value,
) -> None:
    """Seeds the trigger/policy/envelope evidence
    `Phase7BEntryReservationStore.admit_entry_reservation` requires,
    directly — mirroring `tests/test_admission_store.py`'s own
    `_seed_migrated_envelope`, since Slice 4's real signal-intake writer is
    covered by its own integration suite, not retested here."""
    conn = open_connection(db_path)
    try:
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
            (f"pol-{trigger_key}", now),
        )
        conn.execute(
            "INSERT INTO trigger_signal_envelopes "
            "(trigger_key, schema_version, strategy_id, symbol, action, decision_time, "
            "timeframe, source_bar_identity, payload_json, payload_hash, policy_hash, "
            "economic_expiry_at, recorded_at) "
            "VALUES (?, 1, ?, ?, ?, ?, '15Min', 'bar-1', '{}', 'hash', ?, ?, ?)",
            (
                trigger_key,
                strategy_id,
                symbol,
                action,
                decision_time.isoformat(),
                f"pol-{trigger_key}",
                (datetime.now(UTC) + timedelta(days=1)).isoformat(),
                now,
            ),
        )
        conn.commit()
    finally:
        conn.close()


@dataclass
class MigratedSubmitterCase:
    """A fully migrated, T1-admitted, `admit_entry_reservation`-claimed
    entry reservation wired into a real `OtoSubmitter` against a fake
    port — plus a `mutate()` helper that corrupts exactly one persisted
    row or caller-asserted argument at a time, for the parameterized
    mismatch matrix below."""

    db_path: Path
    entry_reservation_id: str
    contingent_authorization_id: str
    parent_client_order_id: str
    submitter: OtoSubmitter
    port: "_FakeOtoPort"
    submit_kwargs: dict = field(default_factory=dict)

    def _execute(
        self,
        sql: str,
        *params,
        drop_triggers: tuple[str, ...] = (),
        ignore_check_constraints: bool = False,
    ) -> None:
        conn = open_connection(self.db_path)
        try:
            if ignore_check_constraints:
                conn.execute("PRAGMA ignore_check_constraints = ON")
            for trigger_name in drop_triggers:
                conn.execute(f"DROP TRIGGER {trigger_name}")
            conn.execute(sql, params)
            conn.commit()
        finally:
            conn.close()

    def mutate(self, mutation: str) -> None:
        if mutation == "reservation_expected_id":
            self._execute(
                "UPDATE entry_reservations SET expected_client_order_id = ? "
                "WHERE entry_reservation_id = ?",
                "tb-wrong-parent-id",
                self.entry_reservation_id,
                drop_triggers=("trg_entry_reservation_expected_client_order_id_assignment",),
                ignore_check_constraints=True,
            )
        elif mutation == "reservation_scheme":
            self._execute(
                "UPDATE entry_reservations SET client_order_id_scheme = 'legacy_migration_v1' "
                "WHERE entry_reservation_id = ?",
                self.entry_reservation_id,
                drop_triggers=("trg_entry_reservation_expected_client_order_id_assignment",),
                ignore_check_constraints=True,
            )
        elif mutation == "reservation_source":
            self._execute(
                "UPDATE entry_reservations SET identity_source_type = "
                "'startup_protection_sweep' WHERE entry_reservation_id = ?",
                self.entry_reservation_id,
                drop_triggers=("trg_entry_reservation_expected_client_order_id_assignment",),
                ignore_check_constraints=True,
            )
        elif mutation == "parent_canonical_identity":
            self._execute(
                "UPDATE orders SET canonical_identity = ? WHERE client_order_id = ?",
                "wrong_strategy|WRONG|buy|2020-01-01T00:00:00+00:00",
                self.parent_client_order_id,
            )
        elif mutation == "parent_strategy":
            self._execute(
                "UPDATE orders SET strategy_id = 'wrong_strategy' WHERE client_order_id = ?",
                self.parent_client_order_id,
                drop_triggers=("trg_order_identity_fields_immutable",),
            )
        elif mutation == "parent_symbol":
            self._execute(
                "UPDATE orders SET symbol = 'QQQ' WHERE client_order_id = ?",
                self.parent_client_order_id,
                drop_triggers=("trg_order_identity_fields_immutable",),
            )
        elif mutation == "parent_quantity":
            self._execute(
                "UPDATE orders SET quantity = 999.0 WHERE client_order_id = ?",
                self.parent_client_order_id,
            )
        elif mutation == "parent_limit":
            self._execute(
                "UPDATE orders SET limit_price = 999.0 WHERE client_order_id = ?",
                self.parent_client_order_id,
            )
        elif mutation == "parent_tif":
            self._execute(
                "UPDATE orders SET time_in_force = 'gtc' WHERE client_order_id = ?",
                self.parent_client_order_id,
            )
        elif mutation == "cpa_parent":
            self._execute(
                "UPDATE contingent_protective_authorizations SET parent_client_order_id = NULL "
                "WHERE contingent_authorization_id = ?",
                self.contingent_authorization_id,
            )
        elif mutation == "expected_child_quantity":
            self.submit_kwargs["quantity"] = 999
        elif mutation == "expected_child_stop":
            self.submit_kwargs["stop_price"] = 46000
        else:
            raise ValueError(f"unknown mutation {mutation!r}")


@pytest.fixture
def migrated_submitter_case(tmp_path) -> MigratedSubmitterCase:
    db_path = tmp_path / "journal.sqlite3"
    conn = open_connection(db_path)
    try:
        init_schema(conn)
        migrate_phase7b_schema(conn)
        migration = conn.execute(
            "SELECT migration_checksum FROM schema_migrations "
            "WHERE migration_version = 'phase_7b_v5'"
        ).fetchone()
        assert migration is not None
        assert migration["migration_checksum"] == MIGRATION_CHECKSUM_V5
    finally:
        conn.close()

    entry_reservation_id = "er-migrated-submitter-1"
    trigger_key = "trg-migrated-submitter-1"
    contingent_authorization_id = f"cpa-{entry_reservation_id}"
    _seed_migrated_envelope(db_path, trigger_key=trigger_key)

    admission_store = AdmissionStore(db_path=db_path)
    admission_store.t1_decision_and_initial_reservation(
        trigger_key=trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": entry_reservation_id,
            "position_episode_id": None,
            "strategy_id": _MIGRATED_STRATEGY_ID,
            "symbol": _MIGRATED_SYMBOL,
            "quantity_scale": 0,
            "price_scale": 2,
            "money_scale": 2,
            "original_quantity": 10,
            "max_limit_price": 45000,
            "original_notional": 450000,
            "original_risk_amount": 4500,
            "expires_at": (datetime.now(UTC) + timedelta(days=1)).isoformat(),
        },
    )

    parent_client_order_id = generate_client_order_id(
        _MIGRATED_STRATEGY_ID, _MIGRATED_SYMBOL, OrderSide.BUY, _MIGRATED_DECISION_TIME
    )
    canonical_identity = build_canonical_identity(
        _MIGRATED_STRATEGY_ID, _MIGRATED_SYMBOL, OrderSide.BUY, _MIGRATED_DECISION_TIME
    )

    entry_conn = open_connection(db_path)
    Phase7BEntryReservationStore(entry_conn).admit_entry_reservation(entry_reservation_id)
    entry_conn.close()

    port = _FakeOtoPort()
    submitter = OtoSubmitter(port=port, store=admission_store)
    submit_kwargs = dict(
        entry_reservation_id=entry_reservation_id,
        contingent_authorization_id=contingent_authorization_id,
        parent_client_order_id=parent_client_order_id,
        canonical_identity=canonical_identity,
        strategy_id=_MIGRATED_STRATEGY_ID,
        symbol=_MIGRATED_SYMBOL,
        quantity=10,
        limit_price=45000,
        stop_price=40000,
        time_in_force="day",
        quantity_scale=0,
        price_scale=2,
    )

    return MigratedSubmitterCase(
        db_path=db_path,
        entry_reservation_id=entry_reservation_id,
        contingent_authorization_id=contingent_authorization_id,
        parent_client_order_id=parent_client_order_id,
        submitter=submitter,
        port=port,
        submit_kwargs=submit_kwargs,
    )


@pytest.mark.parametrize(
    "mutation",
    [
        "reservation_expected_id",
        "reservation_scheme",
        "reservation_source",
        "parent_canonical_identity",
        "parent_strategy",
        "parent_symbol",
        "parent_quantity",
        "parent_limit",
        "parent_tif",
        "cpa_parent",
        "expected_child_quantity",
        "expected_child_stop",
    ],
)
def test_migrated_t2a_adoption_rejects_mismatch_before_port(migrated_submitter_case, mutation):
    migrated_submitter_case.mutate(mutation)
    with pytest.raises(T2aBindingViolationError):
        migrated_submitter_case.submitter.submit(**migrated_submitter_case.submit_kwargs)
    assert migrated_submitter_case.port.submit_calls == []


def test_submit_happy_path_completes_t2a_and_t2b(tmp_path):
    store = legacy_pre_phase7b_store(tmp_path)
    _admit(store)
    port = _FakeOtoPort()
    submitter = OtoSubmitter(port=port, store=store)

    result = submitter.submit(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id="tb-parent-1",
        canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100_000_000,
        limit_price=1000,
        stop_price=500,
        time_in_force="day",
        quantity_scale=6,
        price_scale=2,
    )
    assert result.outcome == T2bIngestionOutcome.RESOLVED
    assert len(port.submit_calls) == 1

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        reservation = conn.execute(
            "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert reservation["state"] == "SUBMITTED"
    finally:
        conn.close()


def test_submit_holds_no_state_beyond_t2a_when_rpc_raises(tmp_path):
    """If the broker RPC itself raises, T2a's commit already happened
    (durable), but T2b never runs — the reservation stays CLAIMED, not
    SUBMITTED, and no oto_children row is written."""
    store = legacy_pre_phase7b_store(tmp_path)
    _admit(store)
    port = _FakeOtoPort()
    port.raise_on_submit = ConnectionError("simulated network failure")
    submitter = OtoSubmitter(port=port, store=store)

    with pytest.raises(ConnectionError):
        submitter.submit(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100_000_000,
            limit_price=1000,
            stop_price=500,
            time_in_force="day",
            quantity_scale=6,
            price_scale=2,
        )

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        reservation = conn.execute(
            "SELECT state, claimed_client_order_id FROM entry_reservations "
            "WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert reservation["state"] == "CLAIMED"  # T2a's durable anchor survives
        assert reservation["claimed_client_order_id"] == "tb-parent-1"
        oto_child_count = conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"]
        assert oto_child_count == 0  # T2b never ran
        expected_count = conn.execute("SELECT COUNT(*) AS c FROM oto_expected_children").fetchone()[
            "c"
        ]
        assert expected_count == 1  # T2a's own write did persist
    finally:
        conn.close()


def test_recover_completes_t2b_after_a_lost_response(tmp_path):
    """The broker actually accepted the OTO (raise_on_submit simulated a
    network failure on OUR side reading the response, not a broker
    rejection) — recover() finds it via the port's explicit-nested lookup
    and finishes T2b without a second submission."""
    store = legacy_pre_phase7b_store(tmp_path)
    _admit(store)
    port = _FakeOtoPort()
    port.raise_on_submit = ConnectionError("response lost after broker accepted it")
    submitter = OtoSubmitter(port=port, store=store)

    with pytest.raises(ConnectionError):
        submitter.submit(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100_000_000,
            limit_price=1000,
            stop_price=500,
            time_in_force="day",
            quantity_scale=6,
            price_scale=2,
        )

    result = submitter.recover(parent_client_order_id="tb-parent-1")
    assert result is not None
    assert result.outcome == T2bIngestionOutcome.RESOLVED
    assert len(port.submit_calls) == 1  # never resubmitted


def test_recover_returns_none_when_broker_has_no_record(tmp_path):
    store = legacy_pre_phase7b_store(tmp_path)
    _admit(store)
    port = _FakeOtoPort()  # never called submit_oto — nothing to recover
    submitter = OtoSubmitter(port=port, store=store)

    result = submitter.recover(parent_client_order_id="tb-parent-1")
    assert result is None


def test_submit_retry_after_full_success_fails_before_a_second_port_call(tmp_path):
    """A completed CPA is not a pre-submit authorization. A blind retry
    therefore fails closed in T2a instead of calling the broker port again."""
    store = legacy_pre_phase7b_store(tmp_path)
    _admit(store)
    port = _FakeOtoPort()
    submitter = OtoSubmitter(port=port, store=store)

    first = submitter.submit(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id="tb-parent-1",
        canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100_000_000,
        limit_price=1000,
        stop_price=500,
        time_in_force="day",
        quantity_scale=6,
        price_scale=2,
    )
    with pytest.raises(T2aBindingViolationError):
        submitter.submit(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100_000_000,
            limit_price=1000,
            stop_price=500,
            time_in_force="day",
            quantity_scale=6,
            price_scale=2,
        )
    assert first.outcome == T2bIngestionOutcome.RESOLVED
    assert len(port.submit_calls) == 1


class TestLostAfterT2aBeforeRpcReplayClosesFifteenthRoundFinding1:
    """15th-round independent-review remediation, Finding 1 (CRITICAL):
    the exact accepted repro. A durable T2a anchor exists (simulating a
    crash after T2a's own commit but before the broker RPC was ever
    made -- the real AdmissionStore.t2a_presubmit_admission call is used
    directly, exactly as OtoSubmitter.submit's own first step would have
    left it). An exact retry through the real OtoSubmitter.submit must
    complete normally, calling the port exactly once with the correct,
    original values -- the one intended port behavior. A conflicting
    retry (a different quantity for the same parent_client_order_id)
    must be rejected by T2a's own replay revalidation before
    OtoSubmitter.submit's one broker RPC is ever attempted -- zero port
    calls, no state mutation."""

    def _durable_t2a_anchor(self, store: AdmissionStore) -> None:
        _admit(store)
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=ExpectedChildSpec(
                parent_client_order_id="tb-parent-1",
                symbol="SPY",
                max_quantity=100_000_000,
                quantity_scale=6,
                stop_price=500,
                price_scale=2,
                order_type="stop",
                time_in_force="day",
            ),
        )

    def test_exact_retry_after_lost_response_completes_via_one_port_call(self, tmp_path):
        store = legacy_pre_phase7b_store(tmp_path)
        self._durable_t2a_anchor(store)
        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)

        result = submitter.submit(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100_000_000,
            limit_price=1000,
            stop_price=500,
            time_in_force="day",
            quantity_scale=6,
            price_scale=2,
        )
        assert result.outcome == T2bIngestionOutcome.RESOLVED
        assert len(port.submit_calls) == 1

    def test_conflicting_quantity_retry_blocks_before_any_port_call(self, tmp_path):
        store = legacy_pre_phase7b_store(tmp_path)
        self._durable_t2a_anchor(store)
        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)

        with pytest.raises(T2aBindingViolationError):
            submitter.submit(
                entry_reservation_id="er-trg-1",
                contingent_authorization_id="cpa-er-trg-1",
                parent_client_order_id="tb-parent-1",
                canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                # 1000 shares -- conflicts with the durable 100-share anchor.
                quantity=1_000_000_000,
                limit_price=1000,
                stop_price=500,
                time_in_force="day",
                quantity_scale=6,
                price_scale=2,
            )

        assert port.submit_calls == []  # the broker RPC was never attempted

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            order = conn.execute(
                "SELECT quantity FROM orders WHERE client_order_id = 'tb-parent-1'"
            ).fetchone()
            assert order["quantity"] == 100.0  # never overwritten by the conflicting retry
            reservation = conn.execute(
                "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
            ).fetchone()
            assert reservation["state"] == "CLAIMED"  # unchanged from the durable T2a anchor
        finally:
            conn.close()


class TestCpaParentBindingRevalidatedClosesSixteenthRoundFinding1:
    """16th-round independent-review remediation, Finding 1 (CRITICAL):
    the exact accepted repro. A durable T2a anchor exists (the real
    AdmissionStore.t2a_presubmit_admission call, exactly as
    OtoSubmitter.submit's own first step would have left it after a
    crash before the broker RPC). The persisted contingent_protective_
    authorizations row's own parent_client_order_id is then corrupted
    (to NULL, simulating storage corruption or a partial out-of-band
    write) and the exact original request is retried through the real
    OtoSubmitter.submit with a fake OtoOrderPort. T2a must catch this
    before the port is ever called: zero broker calls, no state
    mutation -- previously this succeeded with an
    integrity_blocked_spec_mismatch outcome only reached by T2b, after
    the fake port had already recorded one broker call."""

    def _durable_t2a_anchor(self, store: AdmissionStore) -> None:
        _admit(store)
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=ExpectedChildSpec(
                parent_client_order_id="tb-parent-1",
                symbol="SPY",
                max_quantity=100_000_000,
                quantity_scale=6,
                stop_price=500,
                price_scale=2,
                order_type="stop",
                time_in_force="day",
            ),
        )

    def test_retry_after_cpa_parent_binding_corrupted_to_null_blocks_before_any_port_call(
        self, tmp_path
    ):
        store = legacy_pre_phase7b_store(tmp_path)
        self._durable_t2a_anchor(store)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute(
                "UPDATE contingent_protective_authorizations SET parent_client_order_id = NULL "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            )
            conn.commit()
        finally:
            conn.close()

        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)

        with pytest.raises(T2aBindingViolationError):
            submitter.submit(
                entry_reservation_id="er-trg-1",
                contingent_authorization_id="cpa-er-trg-1",
                parent_client_order_id="tb-parent-1",
                canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                quantity=100_000_000,
                limit_price=1000,
                stop_price=500,
                time_in_force="day",
                quantity_scale=6,
                price_scale=2,
            )

        assert port.submit_calls == []  # zero broker RPCs

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            order = conn.execute(
                "SELECT quantity FROM orders WHERE client_order_id = 'tb-parent-1'"
            ).fetchone()
            assert order["quantity"] == 100.0  # never re-mutated by the blocked retry
            cpa = conn.execute(
                "SELECT parent_client_order_id FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert cpa["parent_client_order_id"] is None  # the corruption is never silently healed
        finally:
            conn.close()


class TestT2aCpaLifecycleRevalidatedClosesSeventeenthRoundFinding1:
    """17th-round independent-review remediation, Finding 1 (CRITICAL): the
    real OtoSubmitter/fake-port form of the exact accepted repro. A
    durable T2a anchor exists (the real AdmissionStore.
    t2a_presubmit_admission call). The persisted contingent_protective_
    authorizations row's own state is then corrupted directly (to
    TERMINAL — schema-valid, no other column touched) and the exact
    original request is retried through the real OtoSubmitter.submit.
    T2a must catch this before the port is ever called: zero broker
    calls, no state mutation — previously this succeeded, reached the
    port once, and only failed afterward inside T2b."""

    def _durable_t2a_anchor(self, store: AdmissionStore) -> None:
        _admit(store)
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=ExpectedChildSpec(
                parent_client_order_id="tb-parent-1",
                symbol="SPY",
                max_quantity=100_000_000,
                quantity_scale=6,
                stop_price=500,
                price_scale=2,
                order_type="stop",
                time_in_force="day",
            ),
        )

    def test_retry_after_cpa_state_corrupted_to_terminal_blocks_before_any_port_call(
        self, tmp_path
    ):
        store = legacy_pre_phase7b_store(tmp_path)
        self._durable_t2a_anchor(store)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute(
                "UPDATE contingent_protective_authorizations SET state = 'TERMINAL' "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            )
            conn.commit()
        finally:
            conn.close()

        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)
        with pytest.raises(T2aBindingViolationError):
            submitter.submit(
                entry_reservation_id="er-trg-1",
                contingent_authorization_id="cpa-er-trg-1",
                parent_client_order_id="tb-parent-1",
                canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                quantity=100_000_000,
                limit_price=1000,
                stop_price=500,
                time_in_force="day",
                quantity_scale=6,
                price_scale=2,
            )
        assert port.submit_calls == []
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            cpa = conn.execute(
                "SELECT state FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert cpa["state"] == "TERMINAL"
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "lifecycle",
        [
            {
                "state": "PARTIALLY_ACTIVE",
                "activated_quantity": 1,
                "released_quantity": 0,
                "converted_quantity": 1,
            },
            {
                "state": "PARTIALLY_ACTIVE",
                "activated_quantity": 80_000_000,
                "released_quantity": 10_000_000,
                "converted_quantity": 0,
            },
        ],
        ids=["converted-outside-converted-state", "stale-partial-release"],
    )
    def test_retry_after_any_post_claim_lifecycle_shape_blocks_before_port(
        self, tmp_path, lifecycle
    ):
        store = legacy_pre_phase7b_store(tmp_path)
        self._durable_t2a_anchor(store)
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute(
                "UPDATE contingent_protective_authorizations SET state = ?, "
                "activated_quantity = ?, released_quantity = ?, converted_quantity = ? "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'",
                (
                    lifecycle["state"],
                    lifecycle["activated_quantity"],
                    lifecycle["released_quantity"],
                    lifecycle["converted_quantity"],
                ),
            )
            conn.commit()
        finally:
            conn.close()

        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)
        with pytest.raises(T2aBindingViolationError):
            submitter.submit(
                entry_reservation_id="er-trg-1",
                contingent_authorization_id="cpa-er-trg-1",
                parent_client_order_id="tb-parent-1",
                canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                quantity=100_000_000,
                limit_price=1000,
                stop_price=500,
                time_in_force="day",
                quantity_scale=6,
                price_scale=2,
            )
        assert port.submit_calls == []
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            cpa = conn.execute(
                "SELECT state FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert cpa["state"] == lifecycle["state"]
        finally:
            conn.close()
