"""Tests for tradebot.execution.journal.OrderJournal: schema, crash safety,
corruption handling, and the canonical-identity audit trail."""

import sqlite3
from datetime import UTC, datetime, timedelta

import pytest

import tradebot.execution.journal as journal_module
from tradebot.core.models import Fill, Order, OrderSide, OrderStatus, OrderType, TimeInForce
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.journal import (
    JournalCorruptionError,
    OrderJournal,
    list_orders_using_connection,
)

DECISION_TIME = datetime(2026, 6, 15, 13, 45, tzinfo=UTC)


def _order(**overrides):
    defaults = dict(
        client_order_id="tb-abc123",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
    )
    defaults.update(overrides)
    return Order(**defaults)


def _fill(**overrides):
    defaults = dict(
        client_order_id="tb-abc123",
        fill_id="fill-1",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        price=452.10,
        filled_at=DECISION_TIME,
    )
    defaults.update(overrides)
    return Fill(**defaults)


CANONICAL = "spy_mean_reversion|SPY|buy|2026-06-15T13:45:00+00:00"


def _journal(tmp_path) -> OrderJournal:
    return OrderJournal(db_path=tmp_path / "journal.sqlite3")


# --- Schema ---


def test_schema_creates_both_tables(tmp_path):
    journal = _journal(tmp_path)
    with sqlite3.connect(journal._db_path) as conn:
        tables = {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
    assert {"orders", "fills"}.issubset(tables)


def test_wal_mode_is_enabled(tmp_path):
    journal = _journal(tmp_path)
    with sqlite3.connect(journal._db_path) as conn:
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
    assert mode.lower() == "wal"


# --- record_order / get_order round trip ---


def test_record_and_get_order_round_trip(tmp_path):
    journal = _journal(tmp_path)
    order = _order()
    journal.record_order(order, canonical_identity=CANONICAL, strategy_id="spy_mean_reversion")

    retrieved = journal.get_order(order.client_order_id)
    assert retrieved is not None
    assert retrieved.client_order_id == order.client_order_id
    assert retrieved.symbol == "SPY"
    assert retrieved.side == OrderSide.BUY
    assert retrieved.quantity == 10.0
    assert retrieved.status == OrderStatus.PENDING_SUBMIT
    assert retrieved.limit_price is None


def test_get_order_returns_none_for_unknown_id(tmp_path):
    journal = _journal(tmp_path)
    assert journal.get_order("tb-does-not-exist") is None


def test_record_order_round_trips_limit_order_prices(tmp_path):
    journal = _journal(tmp_path)
    order = _order(order_type=OrderType.STOP_LIMIT, limit_price=451.0, stop_price=449.0)
    journal.record_order(order, canonical_identity=CANONICAL, strategy_id="spy_mean_reversion")

    retrieved = journal.get_order(order.client_order_id)
    assert retrieved.limit_price == 451.0
    assert retrieved.stop_price == 449.0


# --- Upsert behavior (lifecycle transitions) ---


def test_record_order_upsert_updates_status_not_duplicates_row(tmp_path):
    journal = _journal(tmp_path)
    order = _order()
    journal.record_order(order, canonical_identity=CANONICAL, strategy_id="spy_mean_reversion")

    submitted = order.model_copy(
        update={"status": OrderStatus.SUBMITTED, "broker_order_id": "alpaca-xyz"}
    )
    journal.record_order(submitted, canonical_identity=CANONICAL, strategy_id="spy_mean_reversion")

    all_orders = journal.list_orders()
    assert len(all_orders) == 1
    assert all_orders[0].status == OrderStatus.SUBMITTED
    assert all_orders[0].broker_order_id == "alpaca-xyz"


def test_record_order_upsert_preserves_original_created_at(tmp_path, monkeypatch):
    journal = _journal(tmp_path)
    order = _order()
    journal.record_order(order, canonical_identity=CANONICAL, strategy_id="spy_mean_reversion")

    with sqlite3.connect(journal._db_path) as conn:
        first_created_at = conn.execute(
            "SELECT created_at FROM orders WHERE client_order_id = ?", (order.client_order_id,)
        ).fetchone()[0]

    filled = order.model_copy(update={"status": OrderStatus.FILLED, "filled_quantity": 10.0})
    journal.record_order(filled, canonical_identity=CANONICAL, strategy_id="spy_mean_reversion")

    with sqlite3.connect(journal._db_path) as conn:
        second_created_at = conn.execute(
            "SELECT created_at FROM orders WHERE client_order_id = ?", (order.client_order_id,)
        ).fetchone()[0]

    assert first_created_at == second_created_at


# --- Canonical identity audit trail ---


def test_get_canonical_identity_round_trip(tmp_path):
    journal = _journal(tmp_path)
    order = _order()
    journal.record_order(order, canonical_identity=CANONICAL, strategy_id="spy_mean_reversion")

    assert journal.get_canonical_identity(order.client_order_id) == CANONICAL


def test_get_canonical_identity_returns_none_for_unknown_id(tmp_path):
    journal = _journal(tmp_path)
    assert journal.get_canonical_identity("tb-does-not-exist") is None


def test_get_strategy_id_round_trip(tmp_path):
    journal = _journal(tmp_path)
    order = _order()
    journal.record_order(order, canonical_identity=CANONICAL, strategy_id="spy_mean_reversion")

    assert journal.get_strategy_id(order.client_order_id) == "spy_mean_reversion"


def test_get_strategy_id_returns_none_for_unknown_id(tmp_path):
    journal = _journal(tmp_path)
    assert journal.get_strategy_id("tb-does-not-exist") is None


# --- list_orders ---


def test_list_orders_returns_all_recorded_orders(tmp_path):
    journal = _journal(tmp_path)
    journal.record_order(
        _order(client_order_id="tb-1"), canonical_identity=CANONICAL, strategy_id="s"
    )
    journal.record_order(
        _order(client_order_id="tb-2"), canonical_identity=CANONICAL, strategy_id="s"
    )
    assert {o.client_order_id for o in journal.list_orders()} == {"tb-1", "tb-2"}


def test_list_orders_filters_by_status(tmp_path):
    journal = _journal(tmp_path)
    journal.record_order(
        _order(client_order_id="tb-open", status=OrderStatus.SUBMITTED),
        canonical_identity=CANONICAL,
        strategy_id="s",
    )
    journal.record_order(
        _order(client_order_id="tb-done", status=OrderStatus.FILLED, filled_quantity=10.0),
        canonical_identity=CANONICAL,
        strategy_id="s",
    )

    open_orders = journal.list_orders(statuses=[OrderStatus.SUBMITTED, OrderStatus.PENDING_SUBMIT])
    assert {o.client_order_id for o in open_orders} == {"tb-open"}


# --- Fills ---


def test_record_and_list_fills_round_trip(tmp_path):
    journal = _journal(tmp_path)
    journal.record_fill(_fill(fill_id="fill-1", quantity=4.0))
    journal.record_fill(
        _fill(fill_id="fill-2", quantity=6.0, filled_at=DECISION_TIME + timedelta(minutes=1))
    )

    fills = journal.list_fills("tb-abc123")
    assert [f.fill_id for f in fills] == ["fill-1", "fill-2"]
    assert sum(f.quantity for f in fills) == 10.0


def test_record_fill_duplicate_fill_id_is_a_noop(tmp_path):
    journal = _journal(tmp_path)
    journal.record_fill(_fill(fill_id="fill-1", quantity=4.0))
    journal.record_fill(_fill(fill_id="fill-1", quantity=4.0))  # e.g. a retried poll

    assert len(journal.list_fills("tb-abc123")) == 1


# --- Crash safety: atomic writes ---


def test_record_order_write_is_atomic_rolls_back_on_failure(tmp_path, monkeypatch):
    """sqlite3.Connection is an immutable C type — its methods can't be
    monkeypatched directly. Instead, wrap the connection sqlite3.connect()
    returns so a specific statement can be made to fail mid-transaction,
    proving OrderJournal's rollback-on-exception behavior actually works."""
    journal = _journal(tmp_path)
    order = _order()

    class _FlakyConnection:
        def __init__(self, real):
            object.__setattr__(self, "_real", real)

        def execute(self, sql, *args, **kwargs):
            if sql.strip().upper().startswith("INSERT INTO ORDERS"):
                raise RuntimeError("simulated crash mid-write")
            return self._real.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._real, name)

        def __setattr__(self, name, value):
            setattr(self._real, name, value)

    real_connect = journal_module.sqlite3.connect

    def flaky_connect(*args, **kwargs):
        return _FlakyConnection(real_connect(*args, **kwargs))

    monkeypatch.setattr(journal_module.sqlite3, "connect", flaky_connect)

    with pytest.raises(RuntimeError, match="simulated crash"):
        journal.record_order(order, canonical_identity=CANONICAL, strategy_id="s")

    monkeypatch.undo()
    assert journal.get_order(order.client_order_id) is None


# --- Corruption handling ---


def test_corrupt_database_file_raises_and_is_not_modified(tmp_path):
    db_path = tmp_path / "corrupt.sqlite3"
    db_path.write_bytes(b"this is not a valid sqlite database file")

    with pytest.raises(JournalCorruptionError, match="not a valid SQLite database"):
        OrderJournal(db_path=db_path)

    # The corrupted file must be left exactly as-is, never deleted/overwritten.
    assert db_path.read_bytes() == b"this is not a valid sqlite database file"


# --- Crash recovery: survives process restart ---


def test_journal_survives_restart_new_instance_same_path(tmp_path):
    db_path = tmp_path / "journal.sqlite3"
    first_instance = OrderJournal(db_path=db_path)
    first_instance.record_order(
        _order(), canonical_identity=CANONICAL, strategy_id="spy_mean_reversion"
    )

    # Simulates a process restart: a brand-new OrderJournal object, same file.
    second_instance = OrderJournal(db_path=db_path)
    retrieved = second_instance.get_order("tb-abc123")
    assert retrieved is not None
    assert second_instance.get_canonical_identity("tb-abc123") == CANONICAL


# --- OrderStatus.HELD round trip (Phase 7A, added 2026-07-19) ---


def test_held_status_round_trips_through_journal(tmp_path):
    journal = _journal(tmp_path)
    held_order = _order(status=OrderStatus.HELD, stop_price=5.00, order_type=OrderType.STOP)
    journal.record_order(held_order, canonical_identity=CANONICAL, strategy_id="spy_mean_reversion")

    retrieved = journal.get_order("tb-abc123")
    assert retrieved is not None
    assert retrieved.status == OrderStatus.HELD
    assert retrieved.status.is_terminal is False


def test_held_status_included_in_open_style_status_filter(tmp_path):
    journal = _journal(tmp_path)
    journal.record_order(
        _order(status=OrderStatus.HELD, stop_price=5.00, order_type=OrderType.STOP),
        canonical_identity=CANONICAL,
        strategy_id="spy_mean_reversion",
    )
    nonterminal = [s for s in OrderStatus if not s.is_terminal]
    results = journal.list_orders(statuses=nonterminal)
    assert len(results) == 1
    assert results[0].status == OrderStatus.HELD


# --- list_orders_using_connection (Phase 7B Slice 14, Task 1) ---


def test_list_orders_using_connection_matches_list_orders_for_an_empty_journal(tmp_path):
    journal = _journal(tmp_path)
    conn = open_connection(journal._db_path)
    try:
        assert list_orders_using_connection(conn) == journal.list_orders() == []
    finally:
        conn.close()


def test_list_orders_using_connection_matches_list_orders_with_a_status_filter(tmp_path):
    journal = _journal(tmp_path)
    journal.record_order(
        _order(client_order_id="tb-open", status=OrderStatus.SUBMITTED),
        canonical_identity=CANONICAL,
        strategy_id="s",
    )
    journal.record_order(
        _order(client_order_id="tb-done", status=OrderStatus.FILLED, filled_quantity=10.0),
        canonical_identity=CANONICAL,
        strategy_id="s",
    )
    statuses = [OrderStatus.SUBMITTED, OrderStatus.PENDING_SUBMIT]

    conn = open_connection(journal._db_path)
    try:
        via_connection = list_orders_using_connection(conn, statuses=statuses)
    finally:
        conn.close()

    assert via_connection == journal.list_orders(statuses=statuses)
    assert {o.client_order_id for o in via_connection} == {"tb-open"}


def test_list_orders_using_connection_preserves_created_at_ordering(tmp_path):
    journal = _journal(tmp_path)
    journal.record_order(
        _order(client_order_id="tb-1"), canonical_identity=CANONICAL, strategy_id="s"
    )
    journal.record_order(
        _order(client_order_id="tb-2"), canonical_identity=CANONICAL, strategy_id="s"
    )
    journal.record_order(
        _order(client_order_id="tb-3"), canonical_identity=CANONICAL, strategy_id="s"
    )

    conn = open_connection(journal._db_path)
    try:
        via_connection = list_orders_using_connection(conn)
    finally:
        conn.close()

    assert [o.client_order_id for o in via_connection] == [
        o.client_order_id for o in journal.list_orders()
    ]


class _LifecycleSpyConnection:
    """Wraps a real sqlite3.Connection, recording every lifecycle-affecting
    call (commit/rollback/close/BEGIN) without changing its real behavior —
    proves list_orders_using_connection never touches any of them."""

    def __init__(self, real: sqlite3.Connection) -> None:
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


def test_list_orders_using_connection_never_touches_connection_lifecycle(tmp_path):
    journal = _journal(tmp_path)
    journal.record_order(_order(), canonical_identity=CANONICAL, strategy_id="s")
    real_conn = open_connection(journal._db_path)
    spy = _LifecycleSpyConnection(real_conn)
    try:
        orders = list_orders_using_connection(spy)
    finally:
        real_conn.close()

    assert len(orders) == 1
    assert (spy.commit_calls, spy.rollback_calls, spy.close_calls, spy.begin_calls) == (0, 0, 0, 0)


def test_list_orders_using_connection_never_opens_its_own_connection(tmp_path, monkeypatch):
    journal = _journal(tmp_path)
    journal.record_order(_order(), canonical_identity=CANONICAL, strategy_id="s")
    real_conn = open_connection(journal._db_path)

    def _forbidden_connect(*args, **kwargs):
        raise AssertionError("list_orders_using_connection must never open its own connection")

    monkeypatch.setattr(journal_module.sqlite3, "connect", _forbidden_connect)
    try:
        orders = list_orders_using_connection(real_conn)
    finally:
        monkeypatch.undo()
        real_conn.close()

    assert len(orders) == 1


class _RaisingExecuteConnection:
    """A connection double whose execute() raises before any cursor exists —
    the execute-failure case is structurally distinct from a cursor-close
    failure, since no cursor exists yet to close."""

    def execute(self, *args, **kwargs):
        raise sqlite3.OperationalError("simulated execute failure")


def test_list_orders_using_connection_propagates_raw_execute_error_with_no_cursor():
    with pytest.raises(sqlite3.OperationalError, match="simulated execute failure"):
        list_orders_using_connection(_RaisingExecuteConnection())


class _FailingCursor:
    def __init__(
        self, *, fetch_error: sqlite3.Error | None = None, close_error: sqlite3.Error | None = None
    ) -> None:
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


class _FixedCursorConnection:
    def __init__(self, cursor: _FailingCursor) -> None:
        self._cursor = cursor

    def execute(self, *args, **kwargs):
        return self._cursor


def test_list_orders_using_connection_body_error_wins_over_a_distinct_close_error():
    cursor = _FailingCursor(
        fetch_error=sqlite3.OperationalError("simulated body failure"),
        close_error=sqlite3.OperationalError("simulated close failure"),
    )
    with pytest.raises(sqlite3.OperationalError, match="simulated body failure"):
        list_orders_using_connection(_FixedCursorConnection(cursor))
    assert cursor.close_calls == 1


def test_list_orders_using_connection_close_only_failure_propagates():
    cursor = _FailingCursor(close_error=sqlite3.OperationalError("simulated close failure"))
    with pytest.raises(sqlite3.OperationalError, match="simulated close failure"):
        list_orders_using_connection(_FixedCursorConnection(cursor))
    assert cursor.close_calls == 1
