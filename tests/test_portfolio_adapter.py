"""Tests for tradebot.execution.portfolio_adapter.PortfolioAdapter: the
coherent double-read snapshot algorithm (Phase 7 architecture review v5
§10)."""

from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.models import (
    AccountInfo,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    TimeInForce,
)
from tradebot.core.portfolio_snapshot import (
    BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    AccountExclusivityEvidence,
    BrokerOnlyEvidence,
    LocalPositionQuantity,
    compute_account_snapshot_identity,
    merge_broker_and_journal_evidence,
)
from tradebot.execution import broker_evidence_adapter as broker_evidence_adapter_module
from tradebot.execution import portfolio_adapter as portfolio_adapter_module
from tradebot.execution.journal import OrderJournal
from tradebot.execution.portfolio_adapter import PortfolioAdapter

DECISION_TIME = datetime(2026, 7, 19, 13, 45, tzinfo=UTC)


def _account(**overrides) -> AccountInfo:
    defaults = dict(
        account_id="acct-1",
        is_active=True,
        is_trading_blocked=False,
        currency="USD",
        cash=100_000.0,
        equity=100_000.0,
        buying_power=400_000.0,
    )
    defaults.update(overrides)
    return AccountInfo(**defaults)


def _position(**overrides) -> Position:
    defaults = dict(symbol="SPY", quantity=10.0, avg_entry_price=450.0, current_price=455.0)
    defaults.update(overrides)
    return Position(**defaults)


def _order(**overrides) -> Order:
    defaults = dict(
        client_order_id="tb-1",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        status=OrderStatus.SUBMITTED,
        broker_order_id="broker-1",
    )
    defaults.update(overrides)
    return Order(**defaults)


class _FakeBroker(BrokerInterface):
    """Returns a fresh sequence of (account, positions, open_orders)
    *logical reads* — one per PortfolioAdapter._read_once() call, i.e. one
    per get_account() call, with get_positions()/list_open_orders()
    reading whatever the most recent get_account() selected. Tests
    configure `.readings` to simulate a stable broker or one that changes
    mid-assembly."""

    def __init__(self, readings: list[tuple]) -> None:
        self._readings = list(readings)
        self._read_index = 0
        self._current = self._readings[0]
        self.get_account_calls = 0
        self.get_positions_calls = 0
        self.list_open_orders_calls = 0

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise NotImplementedError

    def get_account(self) -> AccountInfo:
        self.get_account_calls += 1
        idx = min(self._read_index, len(self._readings) - 1)
        self._current = self._readings[idx]
        self._read_index += 1
        return self._current[0]

    def get_positions(self) -> list[Position]:
        self.get_positions_calls += 1
        return list(self._current[1])

    def submit_order(self, order: Order) -> Order:
        raise AssertionError("PortfolioAdapter must never submit orders")

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError("PortfolioAdapter must never cancel orders")

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def list_open_orders(self) -> list[Order]:
        self.list_open_orders_calls += 1
        return list(self._current[2])

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError


def _journal(tmp_path) -> OrderJournal:
    return OrderJournal(db_path=tmp_path / "journal.sqlite3")


# --- coherent on the first pair of reads ---


def test_stable_broker_produces_a_coherent_snapshot(tmp_path):
    reading = (_account(), [_position()], [_order()])
    broker = _FakeBroker([reading, reading, reading, reading])
    adapter = PortfolioAdapter(broker, _journal(tmp_path))

    snapshot = adapter.build_snapshot()
    assert snapshot.is_coherent is True
    assert snapshot.retry_count == 1
    assert snapshot.account == _account()
    assert snapshot.positions == (_position(),)
    assert snapshot.broker_open_orders == (_order(),)
    assert any(o.client_order_id == "tb-1" for o in snapshot.nonterminal_orders)
    assert snapshot.schema_version == BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION
    assert snapshot.account_snapshot_identity == compute_account_snapshot_identity(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=snapshot.assembly_started_at,
        assembly_completed_at=snapshot.assembly_completed_at,
        is_coherent=True,
        retry_count=1,
        account=_account(),
        positions=(_position(),),
        broker_open_orders=(_order(),),
    )
    assert (
        broker.get_account_calls,
        broker.get_positions_calls,
        broker.list_open_orders_calls,
    ) == (2, 2, 2)


# --- instability detected and retried ---


def test_position_change_between_reads_triggers_a_retry(tmp_path):
    unstable = (_account(), [_position(quantity=10.0)], [])
    stabilized = (_account(), [_position(quantity=15.0)], [])
    # First pair (attempt 1): unstable vs stabilized -> mismatch, retry.
    # Second pair (attempt 2): stabilized vs stabilized -> coherent.
    broker = _FakeBroker([unstable, stabilized, stabilized, stabilized])
    adapter = PortfolioAdapter(broker, _journal(tmp_path))

    snapshot = adapter.build_snapshot()
    assert snapshot.is_coherent is True
    assert snapshot.retry_count == 2
    assert snapshot.positions == (_position(quantity=15.0),)


def test_persistent_instability_exhausts_retries_and_reports_incoherent(tmp_path):
    class _EverChangingBroker(_FakeBroker):
        def __init__(self):
            super().__init__([(_account(), [_position()], [])])
            self._n = 0

        def get_account(self):
            return _account()

        def get_positions(self):
            self._n += 1
            return [_position(quantity=float(self._n))]

        def list_open_orders(self):
            return []

    broker = _EverChangingBroker()
    adapter = PortfolioAdapter(broker, _journal(tmp_path), max_retries=3)

    snapshot = adapter.build_snapshot()
    assert snapshot.is_coherent is False
    assert snapshot.retry_count == 3
    assert any("did not stabilize" in flag for flag in snapshot.integrity_flags)


# --- journal merge ---


def test_journal_only_nonterminal_order_is_merged_in_with_an_integrity_flag(tmp_path):
    reading = (_account(), [], [])  # broker has no open orders at all
    broker = _FakeBroker([reading, reading, reading, reading])
    journal = _journal(tmp_path)
    journal.record_order(
        _order(status=OrderStatus.PENDING_SUBMIT, broker_order_id=None),
        canonical_identity="x",
        strategy_id="spy_mean_reversion",
    )
    adapter = PortfolioAdapter(broker, journal)

    snapshot = adapter.build_snapshot()
    assert snapshot.is_coherent is True
    assert any(o.client_order_id == "tb-1" for o in snapshot.nonterminal_orders)
    assert any("journal-only nonterminal order" in flag for flag in snapshot.integrity_flags)


def test_journal_terminal_orders_are_never_merged_in(tmp_path):
    reading = (_account(), [], [])
    broker = _FakeBroker([reading, reading, reading, reading])
    journal = _journal(tmp_path)
    journal.record_order(
        _order(status=OrderStatus.FILLED, filled_quantity=10.0),
        canonical_identity="x",
        strategy_id="spy_mean_reversion",
    )
    adapter = PortfolioAdapter(broker, journal)

    snapshot = adapter.build_snapshot()
    assert snapshot.nonterminal_orders == ()


def test_broker_order_matching_a_journal_order_is_not_duplicated(tmp_path):
    reading = (_account(), [], [_order()])
    broker = _FakeBroker([reading, reading, reading, reading])
    journal = _journal(tmp_path)
    journal.record_order(_order(), canonical_identity="x", strategy_id="spy_mean_reversion")
    adapter = PortfolioAdapter(broker, journal)

    snapshot = adapter.build_snapshot()
    assert len(snapshot.nonterminal_orders) == 1


# --- assembly timestamps ---


def test_assembly_timestamps_are_recorded_and_ordered(tmp_path):
    reading = (_account(), [], [])
    broker = _FakeBroker([reading, reading, reading, reading])
    adapter = PortfolioAdapter(broker, _journal(tmp_path))

    snapshot = adapter.build_snapshot()
    assert snapshot.assembly_started_at <= snapshot.assembly_completed_at


def test_journal_delay_and_rows_cannot_extend_or_change_broker_identity(tmp_path, monkeypatch):
    started_at = datetime(2026, 8, 1, 20, 0, tzinfo=UTC)
    broker_completed_at = started_at + timedelta(seconds=3)
    after_journal_delay = started_at + timedelta(minutes=5)

    class _ControlledClock:
        calls = 0

        @classmethod
        def now(cls):
            values = (started_at, broker_completed_at, after_journal_delay)
            value = values[min(cls.calls, len(values) - 1)]
            cls.calls += 1
            return value

    class _ClockedBrokerEvidenceAdapter(broker_evidence_adapter_module.BrokerEvidenceAdapter):
        def __init__(self, broker, max_retries):
            super().__init__(broker, max_retries=max_retries, clock=_ControlledClock.now)

    # Preserve datetime's exact runtime type authority and inject time through
    # BrokerEvidenceAdapter's supported clock seam. Replacing the module's
    # `datetime` name makes its intentional `type(value) is datetime` guard
    # compare genuine datetime values against the test double's class.
    monkeypatch.setattr(
        portfolio_adapter_module, "BrokerEvidenceAdapter", _ClockedBrokerEvidenceAdapter
    )
    reading = (_account(), [_position()], [])
    broker = _FakeBroker([reading, reading])
    journal = _journal(tmp_path)
    journal.record_order(
        _order(
            client_order_id="journal-only",
            status=OrderStatus.PENDING_SUBMIT,
            broker_order_id=None,
        ),
        canonical_identity="journal-only",
        strategy_id="spy_mean_reversion",
    )
    original_list_orders = journal.list_orders

    def delayed_list_orders():
        assert _ControlledClock.calls == 2
        _ControlledClock.calls += 1  # simulate clock advancing during journal work
        return original_list_orders()

    monkeypatch.setattr(journal, "list_orders", delayed_list_orders)

    snapshot = PortfolioAdapter(broker, journal).build_snapshot()

    assert snapshot.assembly_started_at == started_at
    assert snapshot.assembly_completed_at == broker_completed_at
    assert snapshot.assembly_completed_at != after_journal_delay
    assert tuple(order.client_order_id for order in snapshot.nonterminal_orders) == (
        "journal-only",
    )
    assert snapshot.broker_open_orders == ()
    assert snapshot.account_snapshot_identity == compute_account_snapshot_identity(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=started_at,
        assembly_completed_at=broker_completed_at,
        is_coherent=True,
        retry_count=1,
        account=_account(),
        positions=(_position(),),
        broker_open_orders=(),
    )


# --- Phase 7B Slice 7 account-exclusivity evidence ---


def test_snapshot_captures_sorted_broker_and_journal_known_order_ids(tmp_path):
    broker_orders = [
        _order(client_order_id="tb-z", broker_order_id="broker-z"),
        _order(client_order_id="tb-a", broker_order_id="broker-a"),
    ]
    reading = (_account(), [], broker_orders)
    journal = _journal(tmp_path)
    journal.record_order(
        _order(client_order_id="tb-z", broker_order_id="broker-z"),
        canonical_identity="known-z",
        strategy_id="spy_mean_reversion",
    )

    snapshot = PortfolioAdapter(_FakeBroker([reading, reading]), journal).build_snapshot()

    assert snapshot.account_exclusivity.broker_open_client_order_ids == ("tb-a", "tb-z")
    assert snapshot.account_exclusivity.journal_known_broker_open_client_order_ids == ("tb-z",)


def test_terminal_fills_feed_local_positions_but_are_not_merged_as_open(tmp_path):
    reading = (_account(), [_position(quantity=6.0)], [])
    journal = _journal(tmp_path)
    journal.record_order(
        _order(
            client_order_id="filled-buy",
            status=OrderStatus.FILLED,
            filled_quantity=10.0,
            broker_order_id="broker-buy",
        ),
        canonical_identity="filled-buy",
        strategy_id="spy_mean_reversion",
    )
    journal.record_order(
        _order(
            client_order_id="filled-sell",
            status=OrderStatus.FILLED,
            side=OrderSide.SELL,
            quantity=4.0,
            filled_quantity=4.0,
            broker_order_id="broker-sell",
        ),
        canonical_identity="filled-sell",
        strategy_id="spy_mean_reversion",
    )

    snapshot = PortfolioAdapter(_FakeBroker([reading, reading]), journal).build_snapshot()

    assert snapshot.nonterminal_orders == ()
    assert snapshot.account_exclusivity.local_positions == (
        LocalPositionQuantity(symbol="SPY", quantity=6.0),
    )


def test_journal_only_pending_order_is_merged_but_not_labeled_broker_open(tmp_path):
    reading = (_account(), [], [])
    journal = _journal(tmp_path)
    journal.record_order(
        _order(status=OrderStatus.PENDING_SUBMIT, broker_order_id=None),
        canonical_identity="pending",
        strategy_id="spy_mean_reversion",
    )

    snapshot = PortfolioAdapter(_FakeBroker([reading, reading]), journal).build_snapshot()

    assert tuple(order.client_order_id for order in snapshot.nonterminal_orders) == ("tb-1",)
    assert snapshot.account_exclusivity.broker_open_client_order_ids == ()
    assert snapshot.account_exclusivity.journal_known_broker_open_client_order_ids == ()


def test_local_position_evidence_is_signed_fractional_and_symbol_sorted(tmp_path):
    reading = (_account(), [], [])
    journal = _journal(tmp_path)
    journal.record_order(
        _order(
            client_order_id="btc-sell",
            symbol="BTC/USD",
            status=OrderStatus.FILLED,
            side=OrderSide.SELL,
            quantity=0.12345678,
            filled_quantity=0.12345678,
        ),
        canonical_identity="btc-sell",
        strategy_id="btc_momentum_breakout",
    )
    journal.record_order(
        _order(
            client_order_id="spy-buy",
            status=OrderStatus.FILLED,
            filled_quantity=2.5,
        ),
        canonical_identity="spy-buy",
        strategy_id="spy_mean_reversion",
    )

    snapshot = PortfolioAdapter(_FakeBroker([reading, reading]), journal).build_snapshot()

    assert snapshot.account_exclusivity.local_positions == (
        LocalPositionQuantity(symbol="BTC/USD", quantity=-0.12345678),
        LocalPositionQuantity(symbol="SPY", quantity=2.5),
    )


def test_portfolio_adapter_reads_journal_exactly_once(tmp_path, monkeypatch):
    reading = (_account(), [], [])
    journal = _journal(tmp_path)
    original_list_orders = journal.list_orders
    calls = 0

    def counted_list_orders():
        nonlocal calls
        calls += 1
        return original_list_orders()

    monkeypatch.setattr(journal, "list_orders", counted_list_orders)

    PortfolioAdapter(_FakeBroker([reading, reading]), journal).build_snapshot()

    assert calls == 1


def test_account_exclusivity_evidence_is_frozen_and_schema_exact():
    evidence = AccountExclusivityEvidence(
        broker_open_client_order_ids=("tb-1",),
        journal_known_broker_open_client_order_ids=("tb-1",),
        local_positions=(LocalPositionQuantity(symbol="SPY", quantity=1.0),),
    )
    with pytest.raises(ValidationError):
        evidence.broker_open_client_order_ids = ()
    with pytest.raises(ValidationError):
        AccountExclusivityEvidence(
            broker_open_client_order_ids=("tb-1",),
            journal_known_broker_open_client_order_ids=("tb-1",),
            local_positions=(),
            unexpected=True,
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"broker_open_client_order_ids": ("",)},
        {"broker_open_client_order_ids": ("tb-1", "tb-1")},
        {
            "broker_open_client_order_ids": ("tb-1",),
            "journal_known_broker_open_client_order_ids": ("tb-2",),
        },
        {
            "local_positions": (
                LocalPositionQuantity(symbol="SPY", quantity=1.0),
                LocalPositionQuantity(symbol="SPY", quantity=2.0),
            )
        },
    ],
)
def test_account_exclusivity_evidence_rejects_invalid_shape(kwargs):
    defaults = {
        "broker_open_client_order_ids": (),
        "journal_known_broker_open_client_order_ids": (),
        "local_positions": (),
    }
    defaults.update(kwargs)
    with pytest.raises(ValidationError):
        AccountExclusivityEvidence(**defaults)


@pytest.mark.parametrize("quantity", [float("nan"), float("inf"), float("-inf"), 0.0])
def test_local_position_quantity_rejects_nonfinite_or_flat_quantity(quantity):
    with pytest.raises(ValidationError):
        LocalPositionQuantity(symbol="SPY", quantity=quantity)


# --- Phase 7B Slice 14, Task 2: BrokerEvidenceAdapter delegation ---


def test_build_snapshot_delegates_to_broker_evidence_adapter_and_merge(tmp_path, monkeypatch):
    """PortfolioAdapter.build_snapshot() must combine broker evidence and
    journal orders identically to a direct call of
    merge_broker_and_journal_evidence(broker_evidence, journal.list_orders()) —
    proving the refactor changed nothing observable. BrokerEvidenceAdapter is
    monkeypatched to return one fixed evidence fixture rather than two
    independent live acquisitions, since two real acquisitions could never
    produce byte-identical assembly timestamps by chance."""
    fixed_broker_evidence = BrokerOnlyEvidence(
        assembly_started_at=DECISION_TIME,
        assembly_completed_at=DECISION_TIME + timedelta(seconds=1),
        is_coherent=True,
        retry_count=1,
        account=_account(),
        positions=(_position(),),
        broker_open_orders=(_order(),),
        account_snapshot_identity=compute_account_snapshot_identity(
            schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
            assembly_started_at=DECISION_TIME,
            assembly_completed_at=DECISION_TIME + timedelta(seconds=1),
            is_coherent=True,
            retry_count=1,
            account=_account(),
            positions=(_position(),),
            broker_open_orders=(_order(),),
        ),
    )

    class _FixedBrokerEvidenceAdapter:
        def __init__(self, broker, max_retries=None):
            pass

        def acquire(self):
            return fixed_broker_evidence

    monkeypatch.setattr(
        portfolio_adapter_module, "BrokerEvidenceAdapter", _FixedBrokerEvidenceAdapter
    )

    journal = _journal(tmp_path)
    journal.record_order(
        _order(client_order_id="journal-only", status=OrderStatus.PENDING_SUBMIT),
        canonical_identity="journal-only",
        strategy_id="spy_mean_reversion",
    )
    broker = _FakeBroker([(_account(), [_position()], [_order()])])

    actual = PortfolioAdapter(broker, journal).build_snapshot()
    expected = merge_broker_and_journal_evidence(fixed_broker_evidence, journal.list_orders())

    assert actual == expected
