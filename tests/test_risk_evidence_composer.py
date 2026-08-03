"""Real-adapter, real-SQLite tests for RiskEvidenceComposer (Phase 7B
Slice 14, Task 5)."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config
from tradebot.core.exposure_ledger import (
    ExposureLedgerSnapshot,
    compute_exposure_ledger_snapshot_identity,
)
from tradebot.core.models import (
    AccountInfo,
    Bar,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    Signal,
    SignalAction,
    TimeInForce,
)
from tradebot.core.portfolio_snapshot import merge_broker_and_journal_evidence
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission.phase7b_entry_reservation_store import (
    Phase7BEntryReservationStore,
)
from tradebot.execution.admission.phase7b_schema import (
    V4_ENTRY_RESERVATION_RISK_AMOUNT_UPDATE_TRIGGER_NAME,
    migrate_phase7b_schema,
)
from tradebot.execution.admission.phase7b_signal_intake_models import RiskPolicySnapshotInput
from tradebot.execution.admission.phase7b_signal_intake_store import Phase7BSignalIntakeStore
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.broker_evidence_adapter import BrokerEvidenceAdapter
from tradebot.execution.coherent_risk_evidence_bundle import CoherentRiskEvidenceBundle
from tradebot.execution.exposure_ledger_adapter import (
    ExposureLedgerAdapter,
    ExposureLedgerAdapterIntegrityError,
)
from tradebot.execution.journal import OrderJournal, list_orders_using_connection
from tradebot.execution.risk_evidence_composer import (
    RiskEvidenceComposer,
    RiskEvidenceComposerConnectionClosedError,
    RiskEvidenceComposerError,
    RiskEvidenceComposerJournalReadError,
    RiskEvidenceComposerNotInTransactionError,
)
from tradebot.execution.risk_policy_adapter import (
    RiskPolicyAdapter,
    RiskPolicyAdapterIntegrityError,
)
from tradebot.execution.signal_envelope_adapter import (
    SignalEnvelopeAdapter,
    SignalEnvelopeAdapterIntegrityError,
)
from tradebot.execution.spy_qqq_open_risk_adapter import (
    SpyQqqOpenRiskAdapter,
    SpyQqqOpenRiskAdapterIntegrityError,
)
from tradebot.risk.risk_on_correlation_guard import (
    RiskOnCorrelationFindingKind,
    evaluate_risk_on_correlation,
)

TIMEFRAME = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN)
BAR_START = datetime(2026, 7, 20, 14, 15, tzinfo=UTC)
BAR_END = datetime(2026, 7, 20, 14, 30, tzinfo=UTC)


def _evaluated_at() -> datetime:
    """A fresh UTC instant close enough to a live BrokerOnlyEvidence's own
    real datetime.now(UTC) assembly timestamps to satisfy
    risk.broker_snapshot_authority's MAX_BROKER_SNAPSHOT_AGE freshness
    bound — unrelated to BAR_END, which only bounds the persisted
    signal-envelope's own decision_time/economic_expiry_at fields."""
    return datetime.now(UTC)


def _account(**overrides) -> AccountInfo:
    defaults = dict(
        account_id="acct-1",
        is_active=True,
        is_trading_blocked=False,
        currency="USD",
        cash=100_000.0,
        equity=100_000.0,
        buying_power=100_000.0,
    )
    defaults.update(overrides)
    return AccountInfo(**defaults)


def _nonterminal_buy(client_order_id: str, symbol: str = "SPY") -> Order:
    return Order(
        client_order_id=client_order_id,
        symbol=symbol,
        side=OrderSide.BUY,
        quantity=10.0,
        order_type=OrderType.LIMIT,
        time_in_force=TimeInForce.DAY,
        status=OrderStatus.PENDING_SUBMIT,
        limit_price=450.0,
    )


class _FakeBroker(BrokerInterface):
    """A single stable (account, positions, open_orders) reading — the
    claimed order in these tests is journal-only, never visible at the
    broker, mirroring the established journal-only-nonterminal-order
    convention in tests/test_portfolio_adapter.py."""

    def __init__(self) -> None:
        self._reading = (_account(), [], [])

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise NotImplementedError

    def get_account(self) -> AccountInfo:
        return self._reading[0]

    def get_positions(self) -> list[Position]:
        return list(self._reading[1])

    def submit_order(self, order: Order) -> Order:
        raise AssertionError("must never submit orders")

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError("must never cancel orders")

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def list_open_orders(self) -> list[Order]:
        return list(self._reading[2])

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError


def _broker_evidence():
    return BrokerEvidenceAdapter(_FakeBroker()).acquire()


def _record_signal(
    conn: sqlite3.Connection, *, strategy_id: str, symbol: str, decision_time: datetime
) -> str:
    signal = Signal(
        strategy_id=strategy_id,
        symbol=symbol,
        timeframe=TIMEFRAME,
        action=SignalAction.ENTER_LONG,
        decision_time=decision_time,
        reason="test",
    )
    bar = Bar(
        symbol=symbol,
        timeframe=TIMEFRAME,
        start=decision_time - timedelta(minutes=15),
        end=decision_time,
        open=450.0,
        high=451.0,
        low=449.0,
        close=450.5,
        volume=10_000.0,
        is_partial=False,
    )
    record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=signal,
        source_bar=bar,
        policy_snapshot=RiskPolicySnapshotInput(
            evaluator_version=1, policy=load_risk_config(DEFAULT_CONFIG_DIR)
        ),
        economic_expiry_at=decision_time + timedelta(hours=1),
    )
    return record.trigger_key


def _seeded_fixture(
    tmp_path: Path, *, with_claimed_order: bool = True, with_qqq_reservation: bool = False
) -> tuple[Path, str, str]:
    """Materializes one real SQLite file with orders/fills (OrderJournal)
    and the full admission schema, one real strategy-signal trigger with a
    claimed active reservation for SPY, and a second, independent
    strategy-signal trigger for QQQ with no reservation yet (used by the
    same-connection isolation test) -- unless ``with_qqq_reservation`` is
    True, in which case QQQ also gets a real, still-RESERVED (never
    claimed/filled) entry reservation, for the risk-on correlation
    production-boundary invocation-order test. Returns (db_path,
    spy_trigger_key, qqq_trigger_key)."""
    db_path = tmp_path / "journal.sqlite3"
    OrderJournal(db_path=db_path)

    conn = open_connection(db_path)
    try:
        init_schema(conn)
        migrate_phase7b_schema(conn)
        conn.commit()
    finally:
        conn.close()

    conn = open_connection(db_path)
    try:
        spy_trigger_key = _record_signal(
            conn, strategy_id="strategy-1", symbol="SPY", decision_time=BAR_END
        )
        qqq_trigger_key = _record_signal(
            conn, strategy_id="strategy-1", symbol="QQQ", decision_time=BAR_END
        )
    finally:
        conn.close()

    AdmissionStore(db_path=db_path).t1_decision_and_initial_reservation(
        trigger_key=spy_trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": "er-spy-1",
            "strategy_id": "strategy-1",
            "symbol": "SPY",
            "quantity_scale": 0,
            "price_scale": 2,
            "money_scale": 2,
            "original_quantity": 10,
            "max_limit_price": 45000,
            "original_notional": 450000,
            "original_risk_amount": 4500,
            "expires_at": (BAR_END + timedelta(days=1)).isoformat(),
        },
    )

    if with_claimed_order:
        conn = open_connection(db_path)
        try:
            claim = Phase7BEntryReservationStore(conn).admit_entry_reservation("er-spy-1")
        finally:
            conn.close()
        journal = OrderJournal(db_path=db_path)
        journal.record_order(
            _nonterminal_buy(claim.claimed_client_order_id),
            canonical_identity="claimed",
            strategy_id="strategy-1",
        )

    if with_qqq_reservation:
        AdmissionStore(db_path=db_path).t1_decision_and_initial_reservation(
            trigger_key=qqq_trigger_key,
            trigger_type="strategy_signal",
            decision_state="ADMITTED",
            entry_reservation={
                "entry_reservation_id": "er-qqq-1",
                "strategy_id": "strategy-1",
                "symbol": "QQQ",
                "quantity_scale": 0,
                "price_scale": 2,
                "money_scale": 2,
                "original_quantity": 5,
                "max_limit_price": 38000,
                "original_notional": 190000,
                "original_risk_amount": 1900,
                "expires_at": (BAR_END + timedelta(days=1)).isoformat(),
            },
        )

    return db_path, spy_trigger_key, qqq_trigger_key


# --- happy path: matches real, direct adapter calls exactly ---


def test_compose_for_trigger_matches_direct_real_adapter_calls(tmp_path):
    db_path, trigger_key, _ = _seeded_fixture(tmp_path)
    broker_evidence = _broker_evidence()
    evaluated_at = _evaluated_at()

    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        bundle = RiskEvidenceComposer(conn).compose_for_trigger(
            trigger_key, evaluated_at=evaluated_at, broker_evidence=broker_evidence
        )

        expected_policy_evidence = RiskPolicyAdapter(conn).get_for_trigger(trigger_key)
        expected_envelope_evidence = SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
        expected_journal_orders = list_orders_using_connection(conn)
        expected_portfolio_snapshot = merge_broker_and_journal_evidence(
            broker_evidence, expected_journal_orders
        )
        expected_exposure_ledger_snapshot = ExposureLedgerAdapter(conn).build_snapshot(
            expected_portfolio_snapshot, evaluated_at=evaluated_at
        )
        expected_spy_qqq_open_risk_snapshot = SpyQqqOpenRiskAdapter(conn).build_snapshot(
            expected_portfolio_snapshot, evaluated_at=evaluated_at
        )

        assert bundle.trigger_key == trigger_key
        assert bundle.evaluated_at == evaluated_at
        assert bundle.policy_evidence == expected_policy_evidence
        assert bundle.envelope_evidence == expected_envelope_evidence
        assert bundle.portfolio_snapshot == expected_portfolio_snapshot
        assert bundle.exposure_ledger_snapshot == expected_exposure_ledger_snapshot
        assert bundle.spy_qqq_open_risk_snapshot == expected_spy_qqq_open_risk_snapshot
    finally:
        conn.rollback()
        conn.close()


# --- shape validation before touching the connection ---


class _ForbiddenConnection:
    def execute(self, *args, **kwargs):
        raise AssertionError("RiskEvidenceComposer must not execute before shape validation")

    @property
    def in_transaction(self):
        raise AssertionError(
            "RiskEvidenceComposer must not read in_transaction before shape validation"
        )


def test_compose_for_trigger_validates_trigger_key_before_touching_connection():
    composer = RiskEvidenceComposer(_ForbiddenConnection())
    with pytest.raises(RiskEvidenceComposerError):
        composer.compose_for_trigger(
            "   ", broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
        )


def test_compose_for_trigger_validates_evaluated_at_before_touching_connection():
    composer = RiskEvidenceComposer(_ForbiddenConnection())
    with pytest.raises(RiskEvidenceComposerError):
        composer.compose_for_trigger(
            "trg-1",
            evaluated_at=datetime(2026, 1, 1),
            broker_evidence=_broker_evidence(),
        )


# --- caller-active-transaction guard ---


def test_compose_for_trigger_rejects_a_connection_without_an_active_transaction(tmp_path):
    db_path, trigger_key, _ = _seeded_fixture(tmp_path)
    conn = open_connection(db_path)

    class _SpyConnection:
        def __init__(self, real):
            self._real = real

        def execute(self, *args, **kwargs):
            raise AssertionError("must not execute before the transaction check")

        @property
        def in_transaction(self):
            return self._real.in_transaction

    try:
        with pytest.raises(RiskEvidenceComposerNotInTransactionError):
            RiskEvidenceComposer(_SpyConnection(conn)).compose_for_trigger(
                trigger_key, broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
            )
    finally:
        conn.close()


def test_compose_for_trigger_wraps_a_real_closed_connections_in_transaction_read(tmp_path):
    db_path, trigger_key, _ = _seeded_fixture(tmp_path)
    conn = open_connection(db_path)
    conn.close()

    with pytest.raises(RiskEvidenceComposerConnectionClosedError) as raised:
        RiskEvidenceComposer(conn).compose_for_trigger(
            trigger_key, broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
        )
    assert isinstance(raised.value.__cause__, sqlite3.ProgrammingError)


# --- journal-read error translation ---


class _FailingCursor:
    def __init__(self, *, fetch_error=None, close_error=None):
        self._fetch_error = fetch_error
        self._close_error = close_error
        self.close_calls = 0

    def fetchall(self):
        if self._fetch_error is not None:
            raise self._fetch_error
        return []

    def close(self):
        self.close_calls += 1
        if self._close_error is not None:
            raise self._close_error


class _JournalInterceptingConnection:
    """Delegates every real query except SELECT ... FROM orders, which is
    intercepted so the journal-read failure can be controlled precisely."""

    def __init__(self, real, *, execute_error=None, cursor: _FailingCursor | None = None):
        self._real = real
        self._execute_error = execute_error
        self._cursor = cursor

    @property
    def in_transaction(self):
        return self._real.in_transaction

    def execute(self, sql, *args, **kwargs):
        if "FROM orders" in sql:
            if self._execute_error is not None:
                raise self._execute_error
            return self._cursor
        return self._real.execute(sql, *args, **kwargs)


def test_compose_for_trigger_wraps_raw_journal_execute_error_with_no_cursor(tmp_path):
    db_path, trigger_key, _ = _seeded_fixture(tmp_path)
    conn = open_connection(db_path)
    conn.execute("BEGIN")
    wrapped = _JournalInterceptingConnection(
        conn, execute_error=sqlite3.OperationalError("simulated journal execute failure")
    )
    try:
        with pytest.raises(RiskEvidenceComposerJournalReadError) as raised:
            RiskEvidenceComposer(wrapped).compose_for_trigger(
                trigger_key, broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
            )
        assert isinstance(raised.value.__cause__, sqlite3.OperationalError)
        assert str(raised.value.__cause__) == "simulated journal execute failure"
    finally:
        conn.rollback()
        conn.close()


def test_compose_for_trigger_journal_body_error_wins_over_a_distinct_close_error(tmp_path):
    db_path, trigger_key, _ = _seeded_fixture(tmp_path)
    conn = open_connection(db_path)
    conn.execute("BEGIN")
    cursor = _FailingCursor(
        fetch_error=sqlite3.OperationalError("simulated body failure"),
        close_error=sqlite3.OperationalError("simulated close failure"),
    )
    wrapped = _JournalInterceptingConnection(conn, cursor=cursor)
    try:
        with pytest.raises(RiskEvidenceComposerJournalReadError) as raised:
            RiskEvidenceComposer(wrapped).compose_for_trigger(
                trigger_key, broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
            )
        assert isinstance(raised.value.__cause__, sqlite3.OperationalError)
        assert str(raised.value.__cause__) == "simulated body failure"
        assert cursor.close_calls == 1
    finally:
        conn.rollback()
        conn.close()


def test_compose_for_trigger_journal_close_only_failure_propagates(tmp_path):
    db_path, trigger_key, _ = _seeded_fixture(tmp_path)
    conn = open_connection(db_path)
    conn.execute("BEGIN")
    cursor = _FailingCursor(close_error=sqlite3.OperationalError("simulated close failure"))
    wrapped = _JournalInterceptingConnection(conn, cursor=cursor)
    try:
        with pytest.raises(RiskEvidenceComposerJournalReadError) as raised:
            RiskEvidenceComposer(wrapped).compose_for_trigger(
                trigger_key, broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
            )
        assert isinstance(raised.value.__cause__, sqlite3.OperationalError)
        assert str(raised.value.__cause__) == "simulated close failure"
        assert cursor.close_calls == 1
    finally:
        conn.rollback()
        conn.close()


# --- every other exception type propagates unmodified (no composer wrapping) ---


def test_compose_for_trigger_propagates_risk_policy_adapter_integrity_error_unmodified(tmp_path):
    db_path, _trigger_key, _ = _seeded_fixture(tmp_path)
    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        with pytest.raises(RiskPolicyAdapterIntegrityError):
            RiskEvidenceComposer(conn).compose_for_trigger(
                "trg-does-not-exist",
                broker_evidence=_broker_evidence(),
                evaluated_at=_evaluated_at(),
            )
    finally:
        conn.rollback()
        conn.close()


def test_compose_for_trigger_propagates_signal_envelope_adapter_integrity_error_unmodified(
    tmp_path,
):
    db_path, trigger_key, _ = _seeded_fixture(tmp_path)
    corrupt_conn = open_connection(db_path)
    try:
        corrupt_conn.execute(
            "UPDATE trigger_signal_envelopes SET payload_json = ? WHERE trigger_key = ?",
            ("{}", trigger_key),
        )
        corrupt_conn.commit()
    finally:
        corrupt_conn.close()

    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        with pytest.raises(SignalEnvelopeAdapterIntegrityError):
            RiskEvidenceComposer(conn).compose_for_trigger(
                trigger_key, broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
            )
    finally:
        conn.rollback()
        conn.close()


def test_compose_for_trigger_propagates_exposure_ledger_adapter_integrity_error_unmodified(
    tmp_path,
):
    # Claim the reservation through the real production flow (which
    # atomically journals its matching PENDING_SUBMIT order), then mark
    # that journaled order terminal directly — it no longer appears among
    # nonterminal_orders, so the claimed reservation is now unbacked and
    # ExposureLedgerAdapter's order-backing gate must fail.
    db_path, trigger_key, _ = _seeded_fixture(tmp_path, with_claimed_order=False)
    conn = open_connection(db_path)
    try:
        claim = Phase7BEntryReservationStore(conn).admit_entry_reservation("er-spy-1")
        conn.commit()
        conn.execute(
            "UPDATE orders SET status = 'filled', filled_quantity = quantity "
            "WHERE client_order_id = ?",
            (claim.claimed_client_order_id,),
        )
        conn.commit()
    finally:
        conn.close()

    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            RiskEvidenceComposer(conn).compose_for_trigger(
                trigger_key, broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
            )
    finally:
        conn.rollback()
        conn.close()


def test_compose_for_trigger_propagates_spy_qqq_open_risk_adapter_integrity_error_unmodified(
    tmp_path,
):
    db_path, trigger_key, _ = _seeded_fixture(tmp_path)
    corrupt_conn = open_connection(db_path)
    try:
        # phase_7b_v4's own typed/positive UPDATE guard trigger would
        # otherwise correctly reject this corruption at the SQL layer
        # (see tests/test_admission_phase7b_schema.py) -- dropped here,
        # on this disposable connection only, purely to simulate a
        # pre-v4/legacy-corrupted row reaching SpyQqqOpenRiskAdapter's own
        # independent storage-class defense, which this test exists to
        # exercise.
        corrupt_conn.execute(f"DROP TRIGGER {V4_ENTRY_RESERVATION_RISK_AMOUNT_UPDATE_TRIGGER_NAME}")
        corrupt_conn.execute(
            "UPDATE entry_reservations SET original_risk_amount = 450.5 "
            "WHERE entry_reservation_id = 'er-spy-1'"
        )
        corrupt_conn.commit()
    finally:
        corrupt_conn.close()

    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        with pytest.raises(SpyQqqOpenRiskAdapterIntegrityError):
            RiskEvidenceComposer(conn).compose_for_trigger(
                trigger_key, broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
            )
    finally:
        conn.rollback()
        conn.close()


def test_compose_for_trigger_propagates_pydantic_validation_error_from_bundle_unmodified(
    tmp_path, monkeypatch
):
    """Failure injection: force ExposureLedgerAdapter to return a
    structurally valid ExposureLedgerSnapshot whose account_snapshot_identity
    disagrees with the real portfolio snapshot's — CoherentRiskEvidenceBundle's
    own coherence check must then raise pydantic.ValidationError, and the
    composer must let it propagate unmodified."""
    import tradebot.execution.risk_evidence_composer as risk_evidence_composer_module

    db_path, trigger_key, _ = _seeded_fixture(tmp_path, with_claimed_order=False)
    conn = open_connection(db_path)
    conn.execute("BEGIN")

    real_adapter = ExposureLedgerAdapter(conn)

    class _MismatchedExposureLedgerAdapter:
        def __init__(self, wrapped_conn):
            self._real = real_adapter

        def build_snapshot(self, portfolio_snapshot, *, evaluated_at):
            honest = self._real.build_snapshot(portfolio_snapshot, evaluated_at=evaluated_at)
            from tradebot.core.exposure_ledger import (
                compute_exposure_ledger_snapshot_identity,
            )

            tampered_identity = "f" * 64
            new_identity = compute_exposure_ledger_snapshot_identity(
                schema_version=honest.schema_version,
                account_snapshot_identity=tampered_identity,
                account_currency=honest.account_currency,
                account_equity=honest.account_equity,
                positions=honest.positions,
                entry_obligations=honest.entry_obligations,
                gross_position_notional=honest.gross_position_notional,
                reserved_entry_notional=honest.reserved_entry_notional,
                gross_committed_notional=honest.gross_committed_notional,
                computed_at=honest.computed_at,
            )
            return honest.model_copy(
                update={
                    "account_snapshot_identity": tampered_identity,
                    "exposure_ledger_snapshot_identity": new_identity,
                }
            )

    monkeypatch.setattr(
        risk_evidence_composer_module, "ExposureLedgerAdapter", _MismatchedExposureLedgerAdapter
    )
    try:
        with pytest.raises(ValidationError):
            RiskEvidenceComposer(conn).compose_for_trigger(
                trigger_key, broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
            )
    finally:
        conn.rollback()
        conn.close()


def test_compose_for_trigger_propagates_spy_qqq_open_risk_identity_mismatch_unmodified(
    tmp_path, monkeypatch
):
    """Failure injection: force SpyQqqOpenRiskAdapter to return a
    structurally valid SpyQqqOpenRiskSnapshot whose account_snapshot_identity
    disagrees with the real portfolio snapshot's — CoherentRiskEvidenceBundle's
    own coherence check must then raise pydantic.ValidationError, and the
    composer must let it propagate unmodified. Phase 7 policy-fast
    remediation regression (Findings 1/2)."""
    import tradebot.execution.risk_evidence_composer as risk_evidence_composer_module

    db_path, trigger_key, _ = _seeded_fixture(tmp_path, with_claimed_order=False)
    conn = open_connection(db_path)
    conn.execute("BEGIN")

    real_adapter = SpyQqqOpenRiskAdapter(conn)

    class _MismatchedSpyQqqOpenRiskAdapter:
        def __init__(self, wrapped_conn):
            self._real = real_adapter

        def build_snapshot(self, portfolio_snapshot, *, evaluated_at):
            honest = self._real.build_snapshot(portfolio_snapshot, evaluated_at=evaluated_at)
            from tradebot.core.spy_qqq_open_risk_evidence import (
                compute_spy_qqq_open_risk_snapshot_identity,
            )

            tampered_identity = "f" * 64
            new_identity = compute_spy_qqq_open_risk_snapshot_identity(
                schema_version=honest.schema_version,
                account_snapshot_identity=tampered_identity,
                account_equity=honest.account_equity,
                active_entry_risk=honest.active_entry_risk,
                computed_at=honest.computed_at,
            )
            return honest.model_copy(
                update={
                    "account_snapshot_identity": tampered_identity,
                    "snapshot_identity": new_identity,
                }
            )

    monkeypatch.setattr(
        risk_evidence_composer_module, "SpyQqqOpenRiskAdapter", _MismatchedSpyQqqOpenRiskAdapter
    )
    try:
        with pytest.raises(ValidationError):
            RiskEvidenceComposer(conn).compose_for_trigger(
                trigger_key, broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
            )
    finally:
        conn.rollback()
        conn.close()


# --- connection lifecycle is never touched ---


class _LifecycleSpyConnection:
    def __init__(self, real):
        object.__setattr__(self, "_real", real)
        object.__setattr__(self, "commit_calls", 0)
        object.__setattr__(self, "rollback_calls", 0)
        object.__setattr__(self, "close_calls", 0)
        object.__setattr__(self, "begin_calls", 0)

    def execute(self, sql, *args, **kwargs):
        if sql.strip().upper().startswith("BEGIN"):
            object.__setattr__(self, "begin_calls", self.begin_calls + 1)
        return self._real.execute(sql, *args, **kwargs)

    def commit(self):
        object.__setattr__(self, "commit_calls", self.commit_calls + 1)
        return self._real.commit()

    def rollback(self):
        object.__setattr__(self, "rollback_calls", self.rollback_calls + 1)
        return self._real.rollback()

    def close(self):
        object.__setattr__(self, "close_calls", self.close_calls + 1)
        return self._real.close()

    def __getattr__(self, name):
        return getattr(self._real, name)


def test_compose_for_trigger_never_touches_connection_lifecycle_on_success(tmp_path):
    db_path, trigger_key, _ = _seeded_fixture(tmp_path)
    conn = open_connection(db_path)
    conn.execute("BEGIN")
    spy = _LifecycleSpyConnection(conn)
    try:
        RiskEvidenceComposer(spy).compose_for_trigger(
            trigger_key, broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
        )
    finally:
        conn.rollback()
        conn.close()
    assert (spy.commit_calls, spy.rollback_calls, spy.close_calls, spy.begin_calls) == (0, 0, 0, 0)


def test_compose_for_trigger_never_touches_connection_lifecycle_on_failure(tmp_path):
    db_path, _trigger_key, _ = _seeded_fixture(tmp_path)
    conn = open_connection(db_path)
    conn.execute("BEGIN")
    spy = _LifecycleSpyConnection(conn)
    try:
        with pytest.raises(RiskPolicyAdapterIntegrityError):
            RiskEvidenceComposer(spy).compose_for_trigger(
                "trg-does-not-exist",
                broker_evidence=_broker_evidence(),
                evaluated_at=_evaluated_at(),
            )
    finally:
        conn.rollback()
        conn.close()
    assert (spy.commit_calls, spy.rollback_calls, spy.close_calls, spy.begin_calls) == (0, 0, 0, 0)


# --- no write, no row mutation ---


def _row_counts(conn: sqlite3.Connection) -> dict[str, int]:
    return {
        table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        for table in (
            "orders",
            "fills",
            "triggers",
            "trigger_signal_envelopes",
            "entry_reservations",
        )
    }


def test_compose_for_trigger_commits_and_mutates_nothing(tmp_path):
    db_path, trigger_key, _ = _seeded_fixture(tmp_path)
    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        before = _row_counts(conn)
        RiskEvidenceComposer(conn).compose_for_trigger(
            trigger_key, broker_evidence=_broker_evidence(), evaluated_at=_evaluated_at()
        )
        after = _row_counts(conn)
        assert before == after
    finally:
        conn.rollback()
        conn.close()


# --- same-connection snapshot isolation ---


def test_same_connection_read_sequence_is_isolated_from_a_later_committed_write(tmp_path):
    db_path, trigger_key, qqq_trigger_key = _seeded_fixture(tmp_path)
    broker_evidence = _broker_evidence()

    conn_a = open_connection(db_path)
    conn_a.execute("BEGIN")
    try:
        journal_orders = list_orders_using_connection(conn_a)
        portfolio_snapshot = merge_broker_and_journal_evidence(broker_evidence, journal_orders)
        RiskPolicyAdapter(conn_a).get_for_trigger(trigger_key)
        SignalEnvelopeAdapter(conn_a).get_for_trigger(trigger_key)

        # A second, fully sequential connection commits a brand-new,
        # unclaimed RESERVED row for an unrelated trigger/symbol, then
        # closes, before connection A's own exposure-ledger read.
        AdmissionStore(db_path=db_path).t1_decision_and_initial_reservation(
            trigger_key=qqq_trigger_key,
            trigger_type="strategy_signal",
            decision_state="ADMITTED",
            entry_reservation={
                "entry_reservation_id": "er-qqq-1",
                "strategy_id": "strategy-1",
                "symbol": "QQQ",
                "quantity_scale": 0,
                "price_scale": 2,
                "money_scale": 2,
                "original_quantity": 5,
                "max_limit_price": 35000,
                "original_notional": 175000,
                "original_risk_amount": 1750,
                "expires_at": (BAR_END + timedelta(days=1)).isoformat(),
            },
        )

        ledger = ExposureLedgerAdapter(conn_a).build_snapshot(
            portfolio_snapshot, evaluated_at=_evaluated_at()
        )
        obligation_ids = {o.entry_reservation_id for o in ledger.entry_obligations}
        assert "er-qqq-1" not in obligation_ids
        assert all(o.symbol != "QQQ" for o in ledger.entry_obligations)
    finally:
        conn_a.rollback()
        conn_a.close()


def test_a_fresh_transaction_does_see_the_committed_write(tmp_path):
    db_path, trigger_key, qqq_trigger_key = _seeded_fixture(tmp_path)
    broker_evidence = _broker_evidence()

    AdmissionStore(db_path=db_path).t1_decision_and_initial_reservation(
        trigger_key=qqq_trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": "er-qqq-2",
            "strategy_id": "strategy-1",
            "symbol": "QQQ",
            "quantity_scale": 0,
            "price_scale": 2,
            "money_scale": 2,
            "original_quantity": 5,
            "max_limit_price": 35000,
            "original_notional": 175000,
            "original_risk_amount": 1750,
            "expires_at": (BAR_END + timedelta(days=1)).isoformat(),
        },
    )

    conn_b = open_connection(db_path)
    conn_b.execute("BEGIN")
    try:
        bundle = RiskEvidenceComposer(conn_b).compose_for_trigger(
            trigger_key, evaluated_at=_evaluated_at(), broker_evidence=broker_evidence
        )
        matching = [
            o
            for o in bundle.exposure_ledger_snapshot.entry_obligations
            if o.entry_reservation_id == "er-qqq-2"
        ]
        assert len(matching) == 1
        assert matching[0].state == "RESERVED"
    finally:
        conn_b.rollback()
        conn_b.close()


# --- Finding 4 (independent review): production risk-on correlation
# boundary must see a real pending QQQ reservation, not an omittable one.
# Re-scoped by Finding 2 (independent review, Phase 7 policy-fast
# remediation): the sanctioned production boundary moved from
# CoherentRiskEvidenceBundle.evaluate_risk_on_correlation (removed --
# a publicly constructible DTO could not structurally prove its evidence's
# provenance, see that module's own docstring) onto RiskEvidenceComposer.
# evaluate_risk_on_correlation_for_trigger, which composes and evaluates in
# one call on the caller's own retained transaction. ---


def test_composer_evaluate_risk_on_correlation_sees_a_real_pending_qqq_reservation(tmp_path):
    """The sanctioned production boundary is `RiskEvidenceComposer.
    evaluate_risk_on_correlation_for_trigger`, which only ever evaluates
    against evidence it composed itself in the same call -- an
    `exposure_ledger_snapshot` from one retained transaction and one
    complete `ExposureLedgerAdapter` SQL read. This test seeds one real,
    genuinely persisted, still-RESERVED (never filled) QQQ entry
    reservation alongside a real SPY one, and proves the production
    boundary sees it and blocks a new BTC/USD long, closing the omission
    path structurally rather than relying on caller discipline."""
    db_path, spy_trigger_key, _qqq_trigger_key = _seeded_fixture(
        tmp_path, with_qqq_reservation=True
    )
    broker_evidence = _broker_evidence()

    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        composer = RiskEvidenceComposer(conn)
        bundle = composer.compose_for_trigger(
            spy_trigger_key, evaluated_at=_evaluated_at(), broker_evidence=broker_evidence
        )
        obligation_symbols = {o.symbol for o in bundle.exposure_ledger_snapshot.entry_obligations}
        assert {"SPY", "QQQ"} <= obligation_symbols

        result = composer.evaluate_risk_on_correlation_for_trigger(
            spy_trigger_key,
            evaluated_at=_evaluated_at(),
            broker_evidence=broker_evidence,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )
    finally:
        conn.rollback()
        conn.close()

    assert [f.kind for f in result.findings] == [
        RiskOnCorrelationFindingKind.RISK_ON_CORRELATION_BLOCKED
    ]


def test_composer_evaluate_risk_on_correlation_delegates_to_pure_evaluator_with_the_same_evidence(
    tmp_path,
):
    """The composer method must be a pure delegation onto its own freshly
    composed evidence -- calling the free function directly with exactly
    the same trigger's composed bundle evidence must produce an identical
    result, proving the production boundary adds no independent decision
    logic of its own, only a structural guarantee about where the evidence
    came from."""
    db_path, spy_trigger_key, _qqq_trigger_key = _seeded_fixture(
        tmp_path, with_qqq_reservation=True
    )
    broker_evidence = _broker_evidence()

    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        composer = RiskEvidenceComposer(conn)
        evaluated_at = _evaluated_at()
        bundle = composer.compose_for_trigger(
            spy_trigger_key, evaluated_at=evaluated_at, broker_evidence=broker_evidence
        )
        via_direct_call = evaluate_risk_on_correlation(
            risk_config=bundle.policy_evidence.risk_config,
            portfolio_snapshot=bundle.portfolio_snapshot,
            exposure_ledger_snapshot=bundle.exposure_ledger_snapshot,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )
    finally:
        conn.rollback()
        conn.close()

    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        via_composer = RiskEvidenceComposer(conn).evaluate_risk_on_correlation_for_trigger(
            spy_trigger_key,
            evaluated_at=evaluated_at,
            broker_evidence=broker_evidence,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )
    finally:
        conn.rollback()
        conn.close()

    assert via_composer == via_direct_call


def test_hand_assembled_exposure_ledger_omitting_the_real_qqq_reservation_would_wrongly_admit(
    tmp_path,
):
    """Characterization test proving exactly the omission the independent
    review identified, and why a caller-suppliable evidence path is never
    production-sanctioned: a hand-assembled ExposureLedgerSnapshot that
    matches portfolio_snapshot's account_snapshot_identity but simply drops
    the real QQQ obligation the composer's own adapter read would have
    included lets the pure evaluator wrongly admit a BTC/USD long. This is
    not a defect in evaluate_risk_on_correlation itself (its contract never
    promised completeness, only self-consistency, see its own docstring) --
    it demonstrates why calling it directly, instead of through
    RiskEvidenceComposer.evaluate_risk_on_correlation_for_trigger (which
    accepts no caller-supplied ledger/portfolio evidence at all -- see
    test_risk_evidence_composer_correlation_method_accepts_no_caller_supplied_evidence
    in test_architecture_boundaries.py), is never the trusted production
    path."""
    db_path, spy_trigger_key, _qqq_trigger_key = _seeded_fixture(
        tmp_path, with_qqq_reservation=True
    )
    broker_evidence = _broker_evidence()

    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        bundle = RiskEvidenceComposer(conn).compose_for_trigger(
            spy_trigger_key, evaluated_at=_evaluated_at(), broker_evidence=broker_evidence
        )
    finally:
        conn.rollback()
        conn.close()

    real_ledger = bundle.exposure_ledger_snapshot
    real_obligation_symbols = {o.symbol for o in real_ledger.entry_obligations}
    assert "QQQ" in real_obligation_symbols

    # Rebuild a self-consistent (fresh, correctly recomputed identity and
    # notional totals), but genuinely-incomplete ledger snapshot -- the
    # exact "matching-identity ledger omitting a real pending QQQ
    # reservation" the independent review described, not merely a stale
    # model_copy() whose old identity hash would fail reconstruction. A
    # caller could go on to build a structurally valid
    # CoherentRiskEvidenceBundle from this (its own coherence checks only
    # prove self-consistency, never completeness) -- but that bundle would
    # expose no evaluation method to invoke (Finding 2), so the only
    # remaining route to a decision is calling this pure free function
    # directly, which this test's docstring documents is never the trusted
    # production path.
    truncated_obligations = tuple(o for o in real_ledger.entry_obligations if o.symbol != "QQQ")
    reserved_entry_notional = sum(
        (o.original_notional for o in truncated_obligations), start=Decimal("0")
    )
    gross_committed_notional = real_ledger.gross_position_notional + reserved_entry_notional
    identity = compute_exposure_ledger_snapshot_identity(
        schema_version=real_ledger.schema_version,
        account_snapshot_identity=real_ledger.account_snapshot_identity,
        account_currency=real_ledger.account_currency,
        account_equity=real_ledger.account_equity,
        positions=real_ledger.positions,
        entry_obligations=truncated_obligations,
        gross_position_notional=real_ledger.gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=real_ledger.computed_at,
    )
    omitting_ledger_snapshot = ExposureLedgerSnapshot(
        schema_version=real_ledger.schema_version,
        account_snapshot_identity=real_ledger.account_snapshot_identity,
        account_currency=real_ledger.account_currency,
        account_equity=real_ledger.account_equity,
        positions=real_ledger.positions,
        entry_obligations=truncated_obligations,
        gross_position_notional=real_ledger.gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=real_ledger.computed_at,
        exposure_ledger_snapshot_identity=identity,
    )

    # The exact reproduced bypass shape: a structurally valid
    # CoherentRiskEvidenceBundle built from the real portfolio/policy/
    # envelope/spy_qqq evidence but the hand-rebuilt, QQQ-omitting ledger.
    # Its own coherence checks (identity/trigger_key/policy_hash agreement)
    # all pass -- proving construction alone can never be the safeguard.
    bad_bundle = CoherentRiskEvidenceBundle(
        trigger_key=bundle.trigger_key,
        evaluated_at=bundle.evaluated_at,
        portfolio_snapshot=bundle.portfolio_snapshot,
        policy_evidence=bundle.policy_evidence,
        envelope_evidence=bundle.envelope_evidence,
        exposure_ledger_snapshot=omitting_ledger_snapshot,
        spy_qqq_open_risk_snapshot=bundle.spy_qqq_open_risk_snapshot,
    )
    assert not hasattr(bad_bundle, "evaluate_risk_on_correlation"), (
        "CoherentRiskEvidenceBundle must never expose a correlation-evaluation method -- "
        "reintroducing one would let this hand-assembled, QQQ-omitting bundle produce a "
        "trusted-looking verdict"
    )

    result = evaluate_risk_on_correlation(
        risk_config=bundle.policy_evidence.risk_config,
        portfolio_snapshot=bundle.portfolio_snapshot,
        exposure_ledger_snapshot=omitting_ledger_snapshot,
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )

    assert result.findings == ()


# --- compose_for_trigger_with_risk_on_correlation (independent-review
# remediation, Finding 6): RiskContextService previously called
# compose_for_trigger() for its own bundle, then separately called
# evaluate_risk_on_correlation_for_trigger() (which internally calls
# compose_for_trigger() *again*) -- two full adapter-read passes for one
# admission evaluation. This single composer operation performs exactly
# one adapter-read pass and returns both the bundle and the correlation
# verdict computed from that same read. ---


def test_compose_for_trigger_with_risk_on_correlation_matches_separate_calls(tmp_path):
    db_path, spy_trigger_key, _qqq_trigger_key = _seeded_fixture(
        tmp_path, with_qqq_reservation=True
    )
    broker_evidence = _broker_evidence()
    evaluated_at = _evaluated_at()

    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        composed = RiskEvidenceComposer(conn).compose_for_trigger_with_risk_on_correlation(
            spy_trigger_key,
            evaluated_at=evaluated_at,
            broker_evidence=broker_evidence,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )
    finally:
        conn.rollback()
        conn.close()

    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        expected_bundle = RiskEvidenceComposer(conn).compose_for_trigger(
            spy_trigger_key, evaluated_at=evaluated_at, broker_evidence=broker_evidence
        )
    finally:
        conn.rollback()
        conn.close()

    expected_correlation = evaluate_risk_on_correlation(
        risk_config=expected_bundle.policy_evidence.risk_config,
        portfolio_snapshot=expected_bundle.portfolio_snapshot,
        exposure_ledger_snapshot=expected_bundle.exposure_ledger_snapshot,
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )

    assert composed.bundle == expected_bundle
    assert composed.risk_on_correlation == expected_correlation
    assert [f.kind for f in composed.risk_on_correlation.findings] == [
        RiskOnCorrelationFindingKind.RISK_ON_CORRELATION_BLOCKED
    ]


def test_compose_for_trigger_with_risk_on_correlation_performs_exactly_one_adapter_read_pass(
    tmp_path, monkeypatch
):
    """The exact regression this method exists to close: only one
    `list_orders_using_connection` call (compose_for_trigger's own
    journal read, called once per full composition) -- never two."""
    import tradebot.execution.risk_evidence_composer as risk_evidence_composer_module

    db_path, spy_trigger_key, _qqq_trigger_key = _seeded_fixture(
        tmp_path, with_qqq_reservation=True
    )
    broker_evidence = _broker_evidence()

    call_count = {"n": 0}
    real_list_orders = risk_evidence_composer_module.list_orders_using_connection

    def _counting_list_orders(conn):
        call_count["n"] += 1
        return real_list_orders(conn)

    monkeypatch.setattr(
        risk_evidence_composer_module, "list_orders_using_connection", _counting_list_orders
    )

    conn = open_connection(db_path)
    conn.execute("BEGIN")
    try:
        RiskEvidenceComposer(conn).compose_for_trigger_with_risk_on_correlation(
            spy_trigger_key,
            evaluated_at=_evaluated_at(),
            broker_evidence=broker_evidence,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )
    finally:
        conn.rollback()
        conn.close()

    assert call_count["n"] == 1
