"""Tests for tradebot.execution.reconciliation.Reconciler.

Uses a fake BrokerInterface implementation (never Alpaca) whose
list_open_orders() is *derived* from stored orders' terminal status —
mirroring real broker behavior where a terminal order silently falls out
of the open-orders list while remaining fully discoverable via
get_order(). This is the exact scenario CLAUDE.md rule #1 adjustment #1
is about: absence from the open list must never, by itself, be treated as
"missing at broker."
"""

from datetime import UTC, datetime

import pytest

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
from tradebot.execution.journal import OrderJournal
from tradebot.execution.order_manager import OrderManager
from tradebot.execution.reconciliation import (
    Discrepancy,
    DiscrepancyType,
    Reconciler,
    ReconciliationError,
)

DECISION_TIME = datetime(2026, 6, 15, 13, 45, tzinfo=UTC)


class _FakeBroker(BrokerInterface):
    """list_open_orders() is computed from stored orders' status, exactly
    like a real broker: set an order to a terminal status and it
    disappears from the open list on its own, with no separate bookkeeping
    needed in tests."""

    def __init__(self):
        self._orders: dict[str, Order] = {}
        self._positions: dict[str, Position] = {}
        self.submit_calls: list[Order] = []
        self.cancel_calls: list[str] = []
        self.raise_on_read: Exception | None = None

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise NotImplementedError

    def get_account(self) -> AccountInfo:  # pragma: no cover - unused
        raise NotImplementedError

    def get_positions(self) -> list[Position]:
        if self.raise_on_read is not None:
            raise self.raise_on_read
        return list(self._positions.values())

    def submit_order(self, order: Order) -> Order:
        self.submit_calls.append(order)
        raise AssertionError("Reconciler must never submit orders")

    def cancel_order(self, client_order_id: str) -> Order:
        self.cancel_calls.append(client_order_id)
        raise AssertionError("Reconciler must never cancel orders")

    def get_order(self, client_order_id: str) -> Order | None:
        if self.raise_on_read is not None:
            raise self.raise_on_read
        return self._orders.get(client_order_id)

    def list_open_orders(self) -> list[Order]:
        if self.raise_on_read is not None:
            raise self.raise_on_read
        return [o for o in self._orders.values() if not o.status.is_terminal]

    # --- test helpers ---

    def set_order(self, order: Order) -> None:
        self._orders[order.client_order_id] = order

    def set_position(self, position: Position) -> None:
        self._positions[position.symbol] = position


def _order(**overrides) -> Order:
    defaults = dict(
        client_order_id="tb-abc123",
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


def _setup(tmp_path):
    broker = _FakeBroker()
    journal = OrderJournal(db_path=tmp_path / "journal.sqlite3")
    order_manager = OrderManager(broker=broker, journal=journal)
    reconciler = Reconciler(broker=broker, journal=journal, order_manager=order_manager)
    return reconciler, broker, journal


def _journal_order(journal, order, strategy_id="spy_mean_reversion", canonical="c"):
    journal.record_order(order, canonical_identity=canonical, strategy_id=strategy_id)


# --- Clean state ---


def test_no_discrepancies_when_journal_and_broker_fully_agree(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    order = _order(status=OrderStatus.SUBMITTED)
    _journal_order(journal, order)
    broker.set_order(order)

    report = reconciler.run()

    assert report.order_discrepancies == []
    assert report.position_discrepancies == []
    assert report.synced_client_order_ids == []
    assert report.has_discrepancies is False


# --- Order: unknown locally ---


def test_order_unknown_locally_is_reported_and_never_adopted(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    broker.set_order(_order(client_order_id="tb-unknown", status=OrderStatus.SUBMITTED))

    report = reconciler.run()

    assert len(report.order_discrepancies) == 1
    discrepancy = report.order_discrepancies[0]
    assert discrepancy.type == DiscrepancyType.ORDER_UNKNOWN_LOCALLY
    assert discrepancy.identifier == "tb-unknown"
    # Never silently adopted into the journal — no fabricated audit trail.
    assert journal.get_order("tb-unknown") is None


# --- Order: missing at broker ---


def test_order_missing_at_broker_when_broker_has_no_record_at_all(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    _journal_order(journal, _order(status=OrderStatus.SUBMITTED))
    # Deliberately never registered with the fake broker at all.

    report = reconciler.run()

    assert len(report.order_discrepancies) == 1
    discrepancy = report.order_discrepancies[0]
    assert discrepancy.type == DiscrepancyType.ORDER_MISSING_AT_BROKER
    assert discrepancy.identifier == "tb-abc123"


# --- Adjustment 1: terminal orders vanish from the open list, not from get_order() ---


def test_order_that_became_terminal_at_broker_is_status_mismatch_not_missing(tmp_path):
    """The key regression test for the "don't declare missing after only
    list_open_orders() omits it" adjustment: the order is SUBMITTED
    locally, FILLED at the broker (so it no longer appears in
    list_open_orders()), but get_order() still finds it. This must be
    classified as a status mismatch and synced — never as missing."""
    reconciler, broker, journal = _setup(tmp_path)
    _journal_order(journal, _order(status=OrderStatus.SUBMITTED))
    broker.set_order(
        _order(status=OrderStatus.FILLED, filled_quantity=10.0, filled_avg_price=451.0)
    )
    assert broker.list_open_orders() == []  # confirms the fixture actually exercises this path

    report = reconciler.run()

    types = {d.type for d in report.order_discrepancies}
    assert DiscrepancyType.ORDER_MISSING_AT_BROKER not in types
    assert types == {DiscrepancyType.ORDER_STATUS_MISMATCH}
    assert report.synced_client_order_ids == ["tb-abc123"]
    assert journal.get_order("tb-abc123").status == OrderStatus.FILLED


def test_terminal_orders_agreeing_on_both_sides_are_never_examined(tmp_path):
    """An order both sides already agree is terminal shouldn't surface as
    any kind of discrepancy — it's outside the "open orders" scope
    entirely once settled and confirmed."""
    reconciler, broker, journal = _setup(tmp_path)
    _journal_order(journal, _order(status=OrderStatus.FILLED, filled_quantity=10.0))
    broker.set_order(_order(status=OrderStatus.FILLED, filled_quantity=10.0))

    report = reconciler.run()

    assert report.order_discrepancies == []
    assert report.synced_client_order_ids == []


# --- Order: status mismatch (general) ---


def test_order_status_mismatch_between_two_non_terminal_states_syncs(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    _journal_order(journal, _order(status=OrderStatus.SUBMITTED))
    broker.set_order(_order(status=OrderStatus.PARTIALLY_FILLED, filled_quantity=4.0))

    report = reconciler.run()

    assert len(report.order_discrepancies) == 1
    assert report.order_discrepancies[0].type == DiscrepancyType.ORDER_STATUS_MISMATCH
    assert report.synced_client_order_ids == ["tb-abc123"]
    assert journal.get_order("tb-abc123").status == OrderStatus.PARTIALLY_FILLED


# --- Position: short positions and fractional (crypto) quantities ---


def test_position_missing_at_broker(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    _journal_order(
        journal,
        _order(client_order_id="tb-1", status=OrderStatus.FILLED, filled_quantity=10.0),
    )
    # Broker has no position at all for SPY.

    report = reconciler.run()

    assert len(report.position_discrepancies) == 1
    discrepancy = report.position_discrepancies[0]
    assert discrepancy.type == DiscrepancyType.POSITION_MISSING_AT_BROKER
    assert discrepancy.identifier == "SPY"


def test_position_unknown_locally(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    broker.set_position(Position(symbol="QQQ", quantity=5.0, avg_entry_price=380.0))
    # No journaled orders for QQQ at all.

    report = reconciler.run()

    assert len(report.position_discrepancies) == 1
    discrepancy = report.position_discrepancies[0]
    assert discrepancy.type == DiscrepancyType.POSITION_UNKNOWN_LOCALLY
    assert discrepancy.identifier == "QQQ"


def test_position_quantity_mismatch(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    _journal_order(
        journal,
        _order(client_order_id="tb-1", status=OrderStatus.FILLED, filled_quantity=10.0),
    )
    broker.set_position(Position(symbol="SPY", quantity=7.0, avg_entry_price=451.0))

    report = reconciler.run()

    assert len(report.position_discrepancies) == 1
    discrepancy = report.position_discrepancies[0]
    assert discrepancy.type == DiscrepancyType.POSITION_QUANTITY_MISMATCH
    assert "10.0" in discrepancy.detail
    assert "7.0" in discrepancy.detail


def test_position_nets_multiple_fills_correctly(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    _journal_order(
        journal,
        _order(
            client_order_id="tb-1",
            side=OrderSide.BUY,
            status=OrderStatus.FILLED,
            filled_quantity=10.0,
        ),
    )
    _journal_order(
        journal,
        _order(
            client_order_id="tb-2",
            side=OrderSide.SELL,
            status=OrderStatus.FILLED,
            filled_quantity=4.0,
        ),
    )
    broker.set_position(Position(symbol="SPY", quantity=6.0, avg_entry_price=451.0))

    report = reconciler.run()

    assert report.position_discrepancies == []


def test_short_position_computed_correctly_matches_broker_short(tmp_path):
    """A net-sell with no prior long is a short — the sign alone encodes
    it, no separate short-handling branch needed. Not expected from any
    current strategy (SPEC.md strategies are long-only), but the
    computation itself must not assume long-only."""
    reconciler, broker, journal = _setup(tmp_path)
    _journal_order(
        journal,
        _order(
            client_order_id="tb-1",
            symbol="SPY",
            side=OrderSide.SELL,
            status=OrderStatus.FILLED,
            filled_quantity=5.0,
        ),
    )
    broker.set_position(Position(symbol="SPY", quantity=-5.0, avg_entry_price=451.0))

    report = reconciler.run()

    assert report.position_discrepancies == []


def test_fractional_crypto_position_matches_within_epsilon(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    _journal_order(
        journal,
        _order(
            client_order_id="tb-1",
            symbol="BTC/USD",
            side=OrderSide.BUY,
            status=OrderStatus.FILLED,
            filled_quantity=0.12345678,
        ),
    )
    # Tiny float-noise difference, well within tolerance.
    broker.set_position(
        Position(symbol="BTC/USD", quantity=0.12345678 + 1e-10, avg_entry_price=60000.0)
    )

    report = reconciler.run()

    assert report.position_discrepancies == []


def test_fractional_crypto_position_mismatch_beyond_epsilon_is_flagged(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    _journal_order(
        journal,
        _order(
            client_order_id="tb-1",
            symbol="BTC/USD",
            side=OrderSide.BUY,
            status=OrderStatus.FILLED,
            filled_quantity=0.12345678,
        ),
    )
    broker.set_position(Position(symbol="BTC/USD", quantity=0.1, avg_entry_price=60000.0))

    report = reconciler.run()

    assert len(report.position_discrepancies) == 1
    assert report.position_discrepancies[0].type == DiscrepancyType.POSITION_QUANTITY_MISMATCH


# --- Never submits corrective trades ---


def test_reconciliation_never_submits_or_cancels_orders(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    # Populate every discrepancy type at once.
    broker.set_order(_order(client_order_id="tb-unknown", status=OrderStatus.SUBMITTED))
    _journal_order(journal, _order(client_order_id="tb-missing", status=OrderStatus.SUBMITTED))
    _journal_order(
        journal,
        _order(client_order_id="tb-mismatch", symbol="QQQ", status=OrderStatus.SUBMITTED),
    )
    broker.set_order(
        _order(
            client_order_id="tb-mismatch",
            symbol="QQQ",
            status=OrderStatus.FILLED,
            filled_quantity=10.0,
        )
    )
    broker.set_position(Position(symbol="GLD", quantity=3.0, avg_entry_price=200.0))

    report = reconciler.run()

    assert report.has_discrepancies is True
    assert broker.submit_calls == []
    assert broker.cancel_calls == []


# --- Failure behavior ---


def test_broker_failure_during_reconciliation_raises_reconciliation_error(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    broker.raise_on_read = RuntimeError("connection reset")

    with pytest.raises(ReconciliationError):
        reconciler.run()


def test_reconciliation_error_wraps_the_original_exception(tmp_path):
    reconciler, broker, journal = _setup(tmp_path)
    broker.raise_on_read = RuntimeError("connection reset")

    with pytest.raises(ReconciliationError) as exc_info:
        reconciler.run()

    assert isinstance(exc_info.value.__cause__, RuntimeError)


# --- Idempotency ---


def test_run_twice_with_unresolved_discrepancy_is_stable(tmp_path):
    """A discrepancy Reconciler never auto-corrects (unknown-locally) must
    reappear identically on a second run with zero journal side effects —
    reconciliation itself is a stable, repeatable read."""
    reconciler, broker, journal = _setup(tmp_path)
    broker.set_order(_order(client_order_id="tb-unknown", status=OrderStatus.SUBMITTED))

    report1 = reconciler.run()
    report2 = reconciler.run()

    assert report1.order_discrepancies == report2.order_discrepancies
    assert report1.position_discrepancies == report2.position_discrepancies
    assert report1.synced_client_order_ids == report2.synced_client_order_ids == []
    assert journal.list_orders() == []


def test_run_twice_after_status_mismatch_settles_produces_no_further_changes(tmp_path):
    """The one self-correcting discrepancy type (status mismatch) fixes
    itself on the first run; the second run must find nothing left to do
    and must not write a duplicate journal row."""
    reconciler, broker, journal = _setup(tmp_path)
    _journal_order(journal, _order(status=OrderStatus.SUBMITTED))
    broker.set_order(_order(status=OrderStatus.FILLED, filled_quantity=10.0))

    report1 = reconciler.run()
    report2 = reconciler.run()

    assert len(report1.order_discrepancies) == 1
    assert report1.synced_client_order_ids == ["tb-abc123"]
    assert report2.order_discrepancies == []
    assert report2.synced_client_order_ids == []
    assert len(journal.list_orders()) == 1


# --- ReconciliationReport shape ---


def test_discrepancy_is_frozen():
    discrepancy = Discrepancy(
        type=DiscrepancyType.ORDER_MISSING_AT_BROKER, identifier="tb-1", detail="x"
    )
    with pytest.raises(Exception):
        discrepancy.identifier = "tb-2"
