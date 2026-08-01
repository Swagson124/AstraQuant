"""Tests for tradebot.execution.portfolio_adapter.PortfolioAdapter: the
coherent double-read snapshot algorithm (Phase 7 architecture review v5
§10)."""

from datetime import UTC, datetime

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
from tradebot.core.portfolio_snapshot import AccountExclusivityEvidence, LocalPositionQuantity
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
    defaults = dict(symbol="SPY", quantity=10.0, avg_entry_price=450.0)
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

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise NotImplementedError

    def get_account(self) -> AccountInfo:
        idx = min(self._read_index, len(self._readings) - 1)
        self._current = self._readings[idx]
        self._read_index += 1
        return self._current[0]

    def get_positions(self) -> list[Position]:
        return list(self._current[1])

    def submit_order(self, order: Order) -> Order:  # pragma: no cover - unused
        raise NotImplementedError

    def cancel_order(self, client_order_id: str) -> Order:  # pragma: no cover - unused
        raise NotImplementedError

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def list_open_orders(self) -> list[Order]:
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
    assert any(o.client_order_id == "tb-1" for o in snapshot.nonterminal_orders)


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
