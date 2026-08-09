"""Tests for tradebot.execution.broker_evidence_adapter.BrokerEvidenceAdapter
and the BrokerOnlyEvidence/merge_broker_and_journal_evidence support it
introduced in core.portfolio_snapshot (Phase 7B Slice 14, Task 2)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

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
    BrokerOnlyEvidence,
    compute_account_snapshot_identity,
    merge_broker_and_journal_evidence,
)
from tradebot.execution.broker_evidence_adapter import (
    DEFAULT_MAX_SNAPSHOT_RETRIES,
    BrokerEvidenceAdapter,
)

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


def _broker_evidence(**overrides) -> BrokerOnlyEvidence:
    defaults = dict(
        assembly_started_at=DECISION_TIME,
        assembly_completed_at=DECISION_TIME + timedelta(seconds=1),
        is_coherent=True,
        retry_count=1,
        account=_account(),
        positions=(_position(),),
        broker_open_orders=(_order(),),
    )
    defaults.update(overrides)
    identity = compute_account_snapshot_identity(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=defaults["assembly_started_at"],
        assembly_completed_at=defaults["assembly_completed_at"],
        is_coherent=defaults["is_coherent"],
        retry_count=defaults["retry_count"],
        account=defaults["account"],
        positions=defaults["positions"],
        broker_open_orders=defaults["broker_open_orders"],
    )
    return BrokerOnlyEvidence(account_snapshot_identity=identity, **defaults)


class _FakeBroker(BrokerInterface):
    """Same convention as tests/test_portfolio_adapter.py's _FakeBroker:
    one (account, positions, open_orders) logical reading per
    _read_once() call."""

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
        raise AssertionError("BrokerEvidenceAdapter must never submit orders")

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError("BrokerEvidenceAdapter must never cancel orders")

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def list_open_orders(self) -> list[Order]:
        self.list_open_orders_calls += 1
        return list(self._current[2])

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError


# --- BrokerOnlyEvidence ---


def test_broker_only_evidence_is_frozen_and_self_verifying():
    evidence = _broker_evidence()
    with pytest.raises(ValidationError):
        evidence.retry_count = 2
    assert evidence.account_snapshot_identity == compute_account_snapshot_identity(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=evidence.assembly_started_at,
        assembly_completed_at=evidence.assembly_completed_at,
        is_coherent=evidence.is_coherent,
        retry_count=evidence.retry_count,
        account=evidence.account,
        positions=evidence.positions,
        broker_open_orders=evidence.broker_open_orders,
    )


def test_broker_only_evidence_rejects_tampered_field_on_ordinary_construction():
    evidence = _broker_evidence()
    with pytest.raises(ValidationError):
        BrokerOnlyEvidence(**{**evidence.__dict__, "retry_count": 99})


# --- merge_broker_and_journal_evidence ---


def test_merge_with_empty_journal_produces_broker_only_content():
    evidence = _broker_evidence()
    snapshot = merge_broker_and_journal_evidence(evidence, [])
    assert snapshot.nonterminal_orders == evidence.broker_open_orders
    assert snapshot.integrity_flags == ()
    assert snapshot.account_snapshot_identity == evidence.account_snapshot_identity


def test_merge_adds_journal_only_nonterminal_order_with_integrity_flag():
    evidence = _broker_evidence(broker_open_orders=())
    journal_order = _order(client_order_id="journal-only", status=OrderStatus.PENDING_SUBMIT)
    snapshot = merge_broker_and_journal_evidence(evidence, [journal_order])
    assert any(o.client_order_id == "journal-only" for o in snapshot.nonterminal_orders)
    assert any("journal-only nonterminal order" in flag for flag in snapshot.integrity_flags)


def test_merge_flags_incoherent_evidence():
    evidence = _broker_evidence(is_coherent=False, retry_count=3)
    snapshot = merge_broker_and_journal_evidence(evidence, [])
    assert any("did not stabilize" in flag for flag in snapshot.integrity_flags)


def test_merge_output_identity_matches_broker_evidence_exactly():
    evidence = _broker_evidence()
    snapshot = merge_broker_and_journal_evidence(evidence, [])
    assert snapshot.account_snapshot_identity == evidence.account_snapshot_identity


# --- BrokerEvidenceAdapter.acquire() ---


def test_acquire_returns_coherent_evidence_on_first_stable_pair():
    reading = (_account(), [_position()], [_order()])
    broker = _FakeBroker([reading, reading, reading, reading])
    evidence = BrokerEvidenceAdapter(broker).acquire()

    assert evidence.is_coherent is True
    assert evidence.retry_count == 1
    assert evidence.account == _account()
    assert evidence.positions == (_position(),)
    assert evidence.broker_open_orders == (_order(),)
    assert (
        broker.get_account_calls,
        broker.get_positions_calls,
        broker.list_open_orders_calls,
    ) == (2, 2, 2)


def test_acquire_retries_on_unstable_reads_then_stabilizes():
    unstable = (_account(), [_position(quantity=10.0)], [])
    stabilized = (_account(), [_position(quantity=15.0)], [])
    broker = _FakeBroker([unstable, stabilized, stabilized, stabilized])
    evidence = BrokerEvidenceAdapter(broker).acquire()

    assert evidence.is_coherent is True
    assert evidence.retry_count == 2
    assert evidence.positions == (_position(quantity=15.0),)


def test_acquire_exhausts_retries_and_reports_incoherent():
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
    evidence = BrokerEvidenceAdapter(broker, max_retries=3).acquire()

    assert evidence.is_coherent is False
    assert evidence.retry_count == 3


def test_default_max_snapshot_retries_is_used_when_not_specified():
    assert DEFAULT_MAX_SNAPSHOT_RETRIES == 3


# --- BrokerEvidenceAdapter clock injection ---


def test_acquire_uses_injected_historical_clock_not_wall_time():
    reading = (_account(), [_position()], [_order()])
    broker = _FakeBroker([reading, reading, reading, reading])
    historical = datetime(2020, 1, 1, tzinfo=UTC)
    calls: list[datetime] = []

    def clock() -> datetime:
        calls.append(historical)
        return historical

    evidence = BrokerEvidenceAdapter(broker, clock=clock).acquire()

    assert evidence.assembly_started_at == historical
    assert evidence.assembly_completed_at == historical
    assert len(calls) == 2


def test_acquire_default_clock_matches_prior_wall_time_behavior():
    reading = (_account(), [_position()], [_order()])
    broker = _FakeBroker([reading, reading, reading, reading])
    before = datetime.now(UTC)

    evidence = BrokerEvidenceAdapter(broker).acquire()

    after = datetime.now(UTC)
    assert before <= evidence.assembly_started_at <= evidence.assembly_completed_at <= after


def test_acquire_calls_clock_exactly_twice():
    reading = (_account(), [_position()], [_order()])
    broker = _FakeBroker([reading, reading, reading, reading])
    call_count = 0
    base = DECISION_TIME

    def clock() -> datetime:
        nonlocal call_count
        call_count += 1
        return base

    BrokerEvidenceAdapter(broker, clock=clock).acquire()

    assert call_count == 2


def test_acquire_rejects_naive_clock_value():
    reading = (_account(), [_position()], [_order()])
    broker = _FakeBroker([reading, reading, reading, reading])

    with pytest.raises(ValueError, match="timezone-aware UTC"):
        BrokerEvidenceAdapter(broker, clock=lambda: datetime(2020, 1, 1)).acquire()


def test_acquire_rejects_non_utc_offset_clock_value():
    reading = (_account(), [_position()], [_order()])
    broker = _FakeBroker([reading, reading, reading, reading])
    non_utc = datetime(2020, 1, 1, tzinfo=timezone(timedelta(hours=5)))

    with pytest.raises(ValueError, match="timezone-aware UTC"):
        BrokerEvidenceAdapter(broker, clock=lambda: non_utc).acquire()


def test_acquire_rejects_non_datetime_clock_value():
    reading = (_account(), [_position()], [_order()])
    broker = _FakeBroker([reading, reading, reading, reading])

    with pytest.raises(ValueError, match="must be an exact datetime"):
        BrokerEvidenceAdapter(broker, clock=lambda: "2020-01-01").acquire()


def test_acquire_rejects_clock_value_subclass():
    reading = (_account(), [_position()], [_order()])
    broker = _FakeBroker([reading, reading, reading, reading])

    class _HostileDatetime(datetime):
        pass

    hostile = _HostileDatetime(2020, 1, 1, tzinfo=UTC)

    with pytest.raises(ValueError, match="must be an exact datetime"):
        BrokerEvidenceAdapter(broker, clock=lambda: hostile).acquire()


def test_acquire_rejects_backward_completion_clock():
    reading = (_account(), [_position()], [_order()])
    broker = _FakeBroker([reading, reading, reading, reading])
    values = [DECISION_TIME, DECISION_TIME - timedelta(seconds=1)]

    def clock() -> datetime:
        return values.pop(0)

    with pytest.raises(ValueError, match="must not precede"):
        BrokerEvidenceAdapter(broker, clock=clock).acquire()
