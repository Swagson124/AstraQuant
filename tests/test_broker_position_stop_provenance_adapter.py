"""Tests for tradebot.execution.broker_position_stop_provenance_adapter
(independent-review remediation, 6th round Finding 3; rewritten for 7th
round Findings 1/2/4): real SQLite, the real admission schema, no
broker/paper/live action."""

from __future__ import annotations

import decimal
from decimal import Decimal

import pytest

from tradebot.core.models import Order, OrderSide, OrderStatus, OrderType, Position, TimeInForce
from tradebot.core.scaled_decimal import RoundingDirection, to_scaled_int
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.broker_position_stop_provenance_adapter import (
    BrokerPositionStopProvenanceAdapter,
    BrokerPositionStopProvenanceIntegrityError,
    BrokerPositionStopProvenanceUnresolvedError,
)

_NOW = "2026-08-03T00:00:00+00:00"


def _scaled(value: Decimal, scale: int) -> int:
    return to_scaled_int(value, scale, RoundingDirection.FLOOR)


def _seed_protected_position(
    conn,
    *,
    symbol: str = "SPY",
    strategy_id: str = "momentum",
    entry_price: Decimal = Decimal("450.00"),
    quantity: Decimal = Decimal("10"),
    stop_price: Decimal = Decimal("440.00"),
    covered_quantity: Decimal | None = None,
    price_scale: int = 2,
    quantity_scale: int = 0,
    episode_state: str = "OPEN",
    stop_state: str = "ACTIVE",
    protection_mode: str = "oto_stop_attached",
    reservation_symbol: str | None = None,
    reservation_episode_id: str | None = None,
    reservation_state: str = "FILLED",
    close_reservation_symbol: str | None = None,
    close_reservation_episode_id: str | None = None,
    close_reservation_kind: str = "protective_stop",
    close_reservation_state: str = "CLAIMED",
    claimed_client_order_id: str | None = "__default__",
    suffix: str = "1",
    skip_entry_reservation: bool = False,
) -> dict[str, str]:
    if covered_quantity is None:
        covered_quantity = quantity
    reservation_symbol = symbol if reservation_symbol is None else reservation_symbol
    close_reservation_symbol = (
        symbol if close_reservation_symbol is None else close_reservation_symbol
    )

    trigger_key = f"trigger-{symbol.lower()}-{suffix}"
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'strategy_signal', ?)",
        (f"trg-{symbol.lower()}-{suffix}", trigger_key, _NOW),
    )

    position_episode_id = f"pe-{symbol.lower()}-{suffix}"
    conn.execute(
        "INSERT INTO position_episodes "
        "(position_episode_id, symbol, strategy_id, opened_at, state, "
        "quantity_scale, actual_avg_entry_price, price_scale) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (
            position_episode_id,
            symbol,
            strategy_id,
            _NOW,
            episode_state,
            quantity_scale,
            _scaled(entry_price, price_scale),
            price_scale,
        ),
    )

    entry_reservation_id = f"er-{symbol.lower()}-{suffix}"
    reservation_episode_id_value = (
        position_episode_id if reservation_episode_id is None else reservation_episode_id
    )
    if not skip_entry_reservation:
        conn.execute(
            "INSERT INTO entry_reservations "
            "(entry_reservation_id, trigger_key, position_episode_id, strategy_id, symbol, "
            "quantity_scale, price_scale, money_scale, original_quantity, filled_quantity, "
            "remaining_quantity, released_quantity, max_limit_price, original_notional, "
            "original_risk_amount, state, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?, ?, ?, ?, ?)",
            (
                entry_reservation_id,
                trigger_key,
                reservation_episode_id_value,
                strategy_id,
                reservation_symbol,
                quantity_scale,
                price_scale,
                price_scale,
                _scaled(quantity, quantity_scale),
                _scaled(quantity, quantity_scale),
                _scaled(entry_price, price_scale),
                _scaled(quantity * entry_price, price_scale),
                _scaled(quantity * (entry_price - stop_price), price_scale),
                reservation_state,
                _NOW,
                _NOW,
            ),
        )

    resolved_claimed_client_order_id = (
        f"co-{symbol.lower()}-{suffix}"
        if claimed_client_order_id == "__default__"
        else claimed_client_order_id
    )
    if resolved_claimed_client_order_id is not None:
        # close_reservations.claimed_client_order_id carries a FOREIGN KEY
        # against the journal's own `orders` table -- a matching row must
        # exist first. The adapter itself never reads this local `orders`
        # row; broker-order confirmation comes only from the caller-
        # supplied `broker_open_orders` evidence passed to `resolve()`.
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, stop_price, created_at) "
            "VALUES (?, ?, ?, ?, 'sell', ?, 'stop', 'gtc', 'submitted', ?, ?)",
            (
                resolved_claimed_client_order_id,
                f"identity-{resolved_claimed_client_order_id}",
                strategy_id,
                symbol,
                float(quantity),
                float(stop_price),
                _NOW,
            ),
        )

    close_reservation_id = f"cr-{symbol.lower()}-{suffix}"
    conn.execute(
        "INSERT INTO close_reservations "
        "(close_reservation_id, trigger_key, position_episode_id, parent_entry_reservation_id, "
        "reservation_kind, strategy_id, symbol, quantity_scale, price_scale, "
        "requested_quantity, granted_quantity, filled_quantity, remaining_quantity, "
        "released_quantity, state, claimed_client_order_id, created_at, expires_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 0, ?, ?, ?, ?)",
        (
            close_reservation_id,
            trigger_key,
            (
                position_episode_id
                if close_reservation_episode_id is None
                else close_reservation_episode_id
            ),
            entry_reservation_id,
            close_reservation_kind,
            strategy_id,
            close_reservation_symbol,
            quantity_scale,
            price_scale,
            _scaled(quantity, quantity_scale),
            _scaled(quantity, quantity_scale),
            _scaled(quantity, quantity_scale),
            close_reservation_state,
            resolved_claimed_client_order_id,
            _NOW,
            _NOW,
        ),
    )

    protective_stop_id = f"ps-{symbol.lower()}-{suffix}"
    conn.execute(
        "INSERT INTO protective_stops "
        "(protective_stop_id, position_episode_id, parent_entry_reservation_id, "
        "close_reservation_id, protection_mode, state, stop_price, price_scale, "
        "covered_quantity, quantity_scale, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            protective_stop_id,
            position_episode_id,
            entry_reservation_id,
            close_reservation_id,
            protection_mode,
            stop_state,
            _scaled(stop_price, price_scale),
            price_scale,
            _scaled(covered_quantity, quantity_scale),
            quantity_scale,
            _NOW,
        ),
    )
    conn.commit()
    return {
        "position_episode_id": position_episode_id,
        "entry_reservation_id": entry_reservation_id,
        "close_reservation_id": close_reservation_id,
        "protective_stop_id": protective_stop_id,
        "trigger_key": trigger_key,
        "claimed_client_order_id": resolved_claimed_client_order_id,
    }


def _position(
    symbol: str = "SPY", quantity: float = 10.0, avg_entry_price: float = 450.0
) -> Position:
    return Position(
        symbol=symbol, quantity=quantity, avg_entry_price=avg_entry_price, current_price=451.0
    )


def _broker_stop_order(
    *,
    symbol: str = "SPY",
    client_order_id: str = "co-spy-1",
    quantity: Decimal = Decimal("10"),
    filled_quantity: Decimal = Decimal("0"),
    stop_price: Decimal = Decimal("440.00"),
    status: OrderStatus = OrderStatus.SUBMITTED,
    side: OrderSide = OrderSide.SELL,
    order_type: OrderType = OrderType.STOP,
) -> Order:
    return Order(
        client_order_id=client_order_id,
        symbol=symbol,
        side=side,
        quantity=float(quantity),
        order_type=order_type,
        time_in_force=TimeInForce.GTC,
        status=status,
        stop_price=float(stop_price),
        filled_quantity=float(filled_quantity),
    )


def _connect(tmp_path):
    db_path = tmp_path / "j.sqlite3"
    conn = open_connection(db_path)
    init_schema(conn)
    conn.commit()
    return conn


class TestValidProvenanceResolves:
    def test_resolves_spy_only_valid_provenance(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.symbol == "SPY"
        assert evidence.quantity == Decimal("10")
        assert evidence.stop_distance == Decimal("10.00")
        assert evidence.open_risk_amount == Decimal("100.00")

    def test_resolves_qqq_only_valid_provenance(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="QQQ", entry_price=Decimal("380.00"), stop_price=Decimal("370.00")
        )
        order = _broker_stop_order(
            symbol="QQQ",
            client_order_id=seeded["claimed_client_order_id"],
            stop_price=Decimal("370.00"),
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("QQQ", 10.0, avg_entry_price=380.0), (order,)
        )
        assert evidence.symbol == "QQQ"
        assert evidence.stop_distance == Decimal("10.00")

    def test_resolves_a_negative_broker_quantity_short_via_absolute_value(self, tmp_path):
        """Broker-reported quantity may be negative for a short; the
        resolver compares against the absolute covered quantity."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", quantity=Decimal("10"))
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", -10.0), (order,)
        )
        assert evidence.quantity == Decimal("10")

    def test_resolves_via_post_fill_best_effort_broker_stop_protection_mode(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", protection_mode="post_fill_best_effort_broker_stop"
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.stop_distance == Decimal("10.00")

    def test_resolves_when_broker_order_and_reservation_are_partially_filled(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("10"),
            reservation_state="PARTIALLY_FILLED",
            close_reservation_state="PARTIALLY_FILLED",
        )
        # The order's total quantity was originally larger; 3 shares have
        # already been sold at the stop, 10 remain resting -- exactly the
        # broker-reported remaining position.
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("13"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.quantity == Decimal("10")

    def test_stop_distance_computation_is_exact_under_low_ambient_precision(self, tmp_path):
        conn = _connect(tmp_path)
        entry_price = Decimal("123456789012.34")
        stop_price = Decimal("0.10")
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            entry_price=entry_price,
            stop_price=stop_price,
            price_scale=2,
        )
        order = _broker_stop_order(
            symbol="SPY", client_order_id=seeded["claimed_client_order_id"], stop_price=stop_price
        )
        with decimal.localcontext() as ctx:
            ctx.prec = 1
            ctx.traps[decimal.Inexact] = True
            ctx.traps[decimal.Rounded] = True
            evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
                _position("SPY", 10.0, avg_entry_price=float(entry_price)), (order,)
            )
        assert evidence.stop_distance == Decimal("123456789012.24")


class TestMissingOrAmbiguousProvenanceBlocks:
    def test_no_position_episode_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="no OPEN position_episode"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_closed_episode_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", episode_state="CLOSED")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="no OPEN position_episode"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_no_active_protective_stop_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", stop_state="PENDING")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="no currently ACTIVE"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    @pytest.mark.parametrize(
        "stop_state",
        [
            "CANCELED",
            "SUPERSEDED",
            "TRIGGERED_UNFILLED",
            "REJECTED",
            "REPLACE_PENDING",
            "REPLACE_AMBIGUOUS",
            "PARTIAL_COVERAGE",
            "PENDING_ENTRY_FILL",
        ],
    )
    def test_stale_cancelled_or_superseded_stop_blocks(self, tmp_path, stop_state):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", stop_state=stop_state)
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_duplicate_open_episodes_for_same_symbol_blocks(self, tmp_path):
        """Two different strategies both holding an OPEN episode for the
        same symbol is a genuine architecture ambiguity (§20 leaves no
        single-episode-per-symbol invariant) -- fail closed rather than
        silently pick one."""
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", strategy_id="momentum", suffix="1")
        _seed_protected_position(conn, symbol="SPY", strategy_id="mean_reversion", suffix="2")
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="ambiguous"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_duplicate_active_protective_stops_for_same_episode_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        ids = _seed_protected_position(conn, symbol="SPY", suffix="1")
        # A second, independently-minted ACTIVE protective stop for the
        # *same* episode -- two conflicting sources of truth.
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, stop_price, created_at) "
            "VALUES ('co-spy-dup', 'identity-co-spy-dup', 'momentum', 'SPY', 'sell', 10, "
            "'stop', 'gtc', 'submitted', 430.0, ?)",
            (_NOW,),
        )
        conn.execute(
            "INSERT INTO entry_reservations "
            "(entry_reservation_id, trigger_key, position_episode_id, strategy_id, symbol, "
            "quantity_scale, price_scale, money_scale, original_quantity, filled_quantity, "
            "remaining_quantity, released_quantity, max_limit_price, original_notional, "
            "original_risk_amount, state, created_at, expires_at) "
            "VALUES ('er-spy-dup', 'trigger-spy-1', ?, 'momentum', 'SPY', 0, 2, 2, 10, 10, 0, 0, "
            "45000, 450000, 10000, 'FILLED', ?, ?)",
            (ids["position_episode_id"], _NOW, _NOW),
        )
        conn.execute(
            "INSERT INTO close_reservations "
            "(close_reservation_id, trigger_key, position_episode_id, "
            "parent_entry_reservation_id, reservation_kind, strategy_id, symbol, "
            "quantity_scale, price_scale, requested_quantity, granted_quantity, "
            "filled_quantity, remaining_quantity, released_quantity, state, "
            "claimed_client_order_id, created_at, expires_at) "
            "VALUES ('cr-spy-dup', 'trigger-spy-1', ?, 'er-spy-dup', 'protective_stop', "
            "'momentum', 'SPY', 0, 2, 10, 10, 0, 10, 0, 'CLAIMED', 'co-spy-dup', ?, ?)",
            (ids["position_episode_id"], _NOW, _NOW),
        )
        conn.execute(
            "INSERT INTO protective_stops "
            "(protective_stop_id, position_episode_id, parent_entry_reservation_id, "
            "close_reservation_id, protection_mode, state, stop_price, price_scale, "
            "covered_quantity, quantity_scale, updated_at) "
            "VALUES ('ps-spy-dup', ?, 'er-spy-dup', 'cr-spy-dup', 'oto_stop_attached', "
            "'ACTIVE', 43000, 2, 10, 0, ?)",
            (ids["position_episode_id"], _NOW),
        )
        conn.commit()
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="ambiguous"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())


class TestIdentityMismatchBlocks:
    def test_mismatched_reservation_symbol_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", reservation_symbol="QQQ")
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="disagrees"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_mismatched_reservation_episode_id_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        # A second, unrelated OPEN episode for QQQ so the mismatched
        # episode id genuinely resolves to a real (but wrong) row.
        _seed_protected_position(conn, symbol="QQQ", suffix="unrelated")
        _seed_protected_position(conn, symbol="SPY", reservation_episode_id="pe-qqq-unrelated")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="episode/order identity"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_mismatched_close_reservation_symbol_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", close_reservation_symbol="QQQ")
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="disagrees"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_mismatched_close_reservation_episode_id_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="QQQ", suffix="unrelated")
        _seed_protected_position(
            conn, symbol="SPY", close_reservation_episode_id="pe-qqq-unrelated"
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagreeing with the protective stop's own",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_wrong_close_reservation_kind_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", close_reservation_kind="strategy_exit")
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="reservation_kind"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())


class TestQuantityCoverageBlocks:
    def test_partial_coverage_quantity_mismatch_blocks(self, tmp_path):
        """An ACTIVE stop that (contrary to the intended invariant)
        covers fewer shares than the broker reports must still be
        rejected -- defense in depth, not just trusting the ACTIVE
        state's own intended meaning."""
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn, symbol="SPY", quantity=Decimal("10"), covered_quantity=Decimal("6")
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="quantity-incomplete"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_broker_local_divergence_larger_broker_quantity_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn, symbol="SPY", quantity=Decimal("10"), covered_quantity=Decimal("10")
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="quantity-incomplete"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 15.0), ())

    def test_non_positive_stop_distance_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", entry_price=Decimal("450.00"), stop_price=Decimal("460.00")
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            stop_price=Decimal("460.00"),
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="non-positive"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))


# --- Independent-review remediation, 7th round, Finding 1: broker-
# groundedness -- a local ACTIVE protective_stops row alone (journal
# intent) must never be sufficient; a currently live, identity-matched
# broker order is always required. ---


class TestBrokerGroundednessBlocks:
    def test_zero_broker_open_orders_blocks(self, tmp_path):
        """The exact 7th-round exploit: a real local chain (FILLED entry,
        CLAIMED close reservation, ACTIVE protective stop) with *zero*
        broker open orders must never be admitted -- local journal intent
        alone is never broker-grounded provenance."""
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no order in the canonical broker open-order evidence",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_cancelled_or_replaced_broker_order_blocks(self, tmp_path):
        """The claimed client_order_id names no order among *other*,
        unrelated broker open orders -- proves this is about identity,
        not merely an empty broker_open_orders tuple."""
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY")
        unrelated_order = _broker_stop_order(symbol="QQQ", client_order_id="co-qqq-unrelated")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no order in the canonical broker open-order evidence",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(
                _position("SPY", 10.0), (unrelated_order,)
            )

    def test_ambiguous_multiple_matching_broker_orders_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order_a = _broker_stop_order(
            symbol="SPY", client_order_id=seeded["claimed_client_order_id"]
        )
        order_b = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            stop_price=Decimal("441.00"),
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="ambiguous"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(
                _position("SPY", 10.0), (order_a, order_b)
            )

    def test_unfilled_entry_reservation_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", reservation_state="RESERVED")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="not FILLED/PARTIALLY_FILLED",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_unclaimed_reserved_close_reservation_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn, symbol="SPY", close_reservation_state="RESERVED", claimed_client_order_id=None
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="unclaimed RESERVED, released, or cancellation-pending",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_missing_claimed_client_order_id_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn,
            symbol="SPY",
            close_reservation_state="CLAIMED",
            claimed_client_order_id=None,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no claimed_client_order_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_synthetic_protection_mode_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn, symbol="SPY", protection_mode="post_fill_best_effort_synthetic"
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no broker-side order to verify against",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_broker_order_wrong_symbol_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = _broker_stop_order(symbol="QQQ", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagrees with the broker-reported position symbol",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_broker_order_wrong_side_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = _broker_stop_order(
            symbol="SPY", client_order_id=seeded["claimed_client_order_id"], side=OrderSide.BUY
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="not SELL"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_broker_order_wrong_type_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = Order(
            client_order_id=seeded["claimed_client_order_id"],
            symbol="SPY",
            side=OrderSide.SELL,
            quantity=10.0,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            status=OrderStatus.SUBMITTED,
            limit_price=440.0,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="not stop/stop_limit"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    @pytest.mark.parametrize(
        "status",
        [
            OrderStatus.PENDING_SUBMIT,
            OrderStatus.HELD,
            OrderStatus.PENDING_CANCEL,
            OrderStatus.FILLED,
            OrderStatus.CANCELED,
            OrderStatus.REJECTED,
            OrderStatus.EXPIRED,
        ],
    )
    def test_broker_order_unsupported_status_blocks(self, tmp_path, status):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = _broker_stop_order(
            symbol="SPY", client_order_id=seeded["claimed_client_order_id"], status=status
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="not a supported live/nonterminal protective status",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_broker_order_stop_price_mismatch_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", stop_price=Decimal("440.00"))
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            stop_price=Decimal("445.00"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagrees with the locally recorded protective stop price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_broker_order_resting_quantity_mismatch_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", quantity=Decimal("10"))
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("10"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagrees with the broker-reported position quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_broker_order_filled_quantity_exceeding_quantity_via_bypass_is_integrity_error(
        self, tmp_path
    ):
        """A `model_construct` bypass can smuggle a `filled_quantity` in
        excess of `quantity` past `Order`'s own validator -- must be a
        typed integrity failure, never an unguarded exception."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", quantity=Decimal("10"))
        valid_order = _broker_stop_order(
            symbol="SPY", client_order_id=seeded["claimed_client_order_id"]
        )
        bypassed = Order.model_construct(
            **{**valid_order.__dict__, "quantity": 10.0, "filled_quantity": 11.0}
        )
        with pytest.raises(BrokerPositionStopProvenanceIntegrityError):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (bypassed,))


# --- Independent-review remediation, 7th round, Finding 2: broker
# entry-price authority -- the broker's own Position.avg_entry_price is
# always the source of truth; local provenance must exactly agree or the
# whole resolution fails closed. ---


class TestBrokerEntryPriceAuthorityBlocks:
    def test_broker_entry_price_higher_than_local_blocks(self, tmp_path):
        """The exact 7th-round exploit: local basis 450/stop 440 (would
        wrongly resolve distance 10) against a broker-authoritative entry
        of 500 (true distance 60) -- must reject, never silently use
        either figure alone."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", entry_price=Decimal("450.00"), stop_price=Decimal("440.00")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagrees with the broker-reported Position.avg_entry_price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(
                _position("SPY", 10.0, avg_entry_price=500.0), (order,)
            )

    def test_broker_entry_price_lower_than_local_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", entry_price=Decimal("450.00"), stop_price=Decimal("440.00")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagrees with the broker-reported Position.avg_entry_price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(
                _position("SPY", 10.0, avg_entry_price=400.0), (order,)
            )

    def test_broker_entry_price_authoritative_when_agreeing_with_local(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", entry_price=Decimal("450.00"), stop_price=Decimal("440.00")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0, avg_entry_price=450.0), (order,)
        )
        assert evidence.stop_distance == Decimal("10.00")
