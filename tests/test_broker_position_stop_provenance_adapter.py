"""Tests for tradebot.execution.broker_position_stop_provenance_adapter
(independent-review remediation, 6th round Finding 3; rewritten for 7th
round Findings 1/2/4): real SQLite, the real admission schema, no
broker/paper/live action."""

from __future__ import annotations

import decimal
from decimal import Decimal

import pytest
from pydantic import ValidationError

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


def _canonical_identity(strategy_id: str, symbol: str, side: str) -> str:
    """Mirrors `execution.idempotency.build_canonical_identity`'s own
    `strategy_id|symbol|side|decision_time` join format (that module's
    `_DELIMITER`/field order) closely enough for the resolver's own
    prefix-based `canonical_identity` cross-check -- the exact
    `decision_time` value is not independently reconstructible from this
    schema and is not asserted on."""
    return f"{strategy_id}|{symbol}|{side}|{_NOW}"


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
    entry_reservation_strategy_id: str | None = None,
    entry_filled_quantity: Decimal | None = None,
    entry_order_broker_order_id: str | None = "__default__",
    entry_order_status: str | None = None,
    entry_order_strategy_id: str | None = None,
    entry_order_type: str = "limit",
    entry_order_quantity: Decimal | None = None,
    entry_order_limit_price: Decimal | None = None,
    entry_order_canonical_identity: str | None = None,
    close_reservation_symbol: str | None = None,
    close_reservation_episode_id: str | None = None,
    close_reservation_kind: str = "protective_stop",
    close_reservation_state: str = "CLAIMED",
    close_reservation_strategy_id: str | None = None,
    close_reservation_parent_entry_reservation_id: str | None = "__default__",
    close_granted_quantity: Decimal | None = None,
    close_filled_quantity: Decimal = Decimal("0"),
    close_released_quantity: Decimal = Decimal("0"),
    close_order_broker_order_id: str | None = "__default__",
    close_order_status: str = "submitted",
    close_order_strategy_id: str | None = None,
    close_order_order_type: str = "stop",
    close_order_time_in_force: str = "gtc",
    close_order_canonical_identity: str | None = None,
    claimed_client_order_id: str | None = "__default__",
    suffix: str = "1",
    skip_entry_reservation: bool = False,
    include_oto_chain: bool | None = None,
    oto_child_client_order_id: str | None = "__default__",
    oto_expected_max_quantity: Decimal | None = None,
    oto_expected_stop_price: Decimal | None = None,
    oto_expected_order_type: str = "stop",
    oto_expected_time_in_force: str | None = None,
    cpa_state: str = "CONVERTED",
    cpa_entry_reservation_id: str | None = "__default__",
    cpa_parent_client_order_id: str | None = "__default__",
) -> dict[str, str]:
    """Seeds a complete, durable local provenance chain: an OPEN
    position_episode; a genuinely FILLED entry_reservations row claimed
    against a real local BUY `orders` row (broker_order_id set); a
    CLAIMED close_reservations row (kind `protective_stop`) claimed
    against a real local SELL stop `orders` row (broker_order_id set);
    an ACTIVE protective_stops row naming both; and, for the default
    `oto_stop_attached` protection_mode, the full
    contingent_protective_authorizations/oto_expected_children/
    oto_children chain the resolver requires (independent-review
    remediation, 8th round, Finding 1, and 9th round, Finding 2). Every
    optional override lets a test break exactly one link to prove the
    resolver's own fail-closed behavior.

    `entry_reservations.original_quantity` is always the entry order's own
    `quantity` (never `entry_filled_quantity`) -- mirroring production
    (`phase7b_entry_reservation_store._admit_reserved`/
    `AdmissionStore.t2a_presubmit_admission` both set the journaled order's
    `quantity` from `original_quantity`), with `remaining_quantity` derived
    so the schema's own `filled_quantity + remaining_quantity +
    released_quantity = original_quantity` CHECK holds for a genuinely
    partial entry fill.
    """
    if covered_quantity is None:
        covered_quantity = quantity
    if entry_filled_quantity is None:
        entry_filled_quantity = quantity
    if close_granted_quantity is None:
        close_granted_quantity = quantity
    if include_oto_chain is None:
        include_oto_chain = protection_mode == "oto_stop_attached"
    reservation_symbol = symbol if reservation_symbol is None else reservation_symbol
    close_reservation_symbol = (
        symbol if close_reservation_symbol is None else close_reservation_symbol
    )
    entry_reservation_strategy_id = (
        strategy_id if entry_reservation_strategy_id is None else entry_reservation_strategy_id
    )
    close_reservation_strategy_id = (
        strategy_id if close_reservation_strategy_id is None else close_reservation_strategy_id
    )
    entry_order_strategy_id = (
        strategy_id if entry_order_strategy_id is None else entry_order_strategy_id
    )
    close_order_strategy_id = (
        strategy_id if close_order_strategy_id is None else close_order_strategy_id
    )
    if entry_order_status is None:
        entry_order_status = "filled" if reservation_state == "FILLED" else "partially_filled"
    if entry_order_quantity is None:
        entry_order_quantity = quantity
    if entry_order_limit_price is None:
        entry_order_limit_price = entry_price
    if oto_expected_max_quantity is None:
        oto_expected_max_quantity = entry_order_quantity
    if oto_expected_stop_price is None:
        oto_expected_stop_price = stop_price
    if oto_expected_time_in_force is None:
        oto_expected_time_in_force = close_order_time_in_force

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
    entry_client_order_id = f"eo-{symbol.lower()}-{suffix}"
    resolved_entry_order_broker_order_id = (
        f"broker-{entry_client_order_id}"
        if entry_order_broker_order_id == "__default__"
        else entry_order_broker_order_id
    )
    resolved_entry_order_canonical_identity = (
        _canonical_identity(entry_order_strategy_id, reservation_symbol, "buy")
        if entry_order_canonical_identity is None
        else entry_order_canonical_identity
    )
    if not skip_entry_reservation:
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, limit_price, broker_order_id, "
            "filled_quantity, created_at) "
            "VALUES (?, ?, ?, ?, 'buy', ?, ?, 'day', ?, ?, ?, ?, ?)",
            (
                entry_client_order_id,
                resolved_entry_order_canonical_identity,
                entry_order_strategy_id,
                reservation_symbol,
                float(entry_order_quantity),
                entry_order_type,
                entry_order_status,
                float(entry_order_limit_price),
                resolved_entry_order_broker_order_id,
                float(entry_filled_quantity),
                _NOW,
            ),
        )
        entry_reservation_remaining_quantity = quantity - entry_filled_quantity
        conn.execute(
            "INSERT INTO entry_reservations "
            "(entry_reservation_id, trigger_key, position_episode_id, strategy_id, symbol, "
            "quantity_scale, price_scale, money_scale, original_quantity, filled_quantity, "
            "remaining_quantity, released_quantity, max_limit_price, original_notional, "
            "original_risk_amount, state, claimed_client_order_id, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?)",
            (
                entry_reservation_id,
                trigger_key,
                reservation_episode_id_value,
                entry_reservation_strategy_id,
                reservation_symbol,
                quantity_scale,
                price_scale,
                price_scale,
                _scaled(quantity, quantity_scale),
                _scaled(entry_filled_quantity, quantity_scale),
                _scaled(entry_reservation_remaining_quantity, quantity_scale),
                _scaled(entry_price, price_scale),
                _scaled(quantity * entry_price, price_scale),
                _scaled(quantity * (entry_price - stop_price), price_scale),
                reservation_state,
                entry_client_order_id,
                _NOW,
                _NOW,
            ),
        )

    resolved_claimed_client_order_id = (
        f"co-{symbol.lower()}-{suffix}"
        if claimed_client_order_id == "__default__"
        else claimed_client_order_id
    )
    resolved_close_order_broker_order_id = (
        f"broker-{resolved_claimed_client_order_id}"
        if close_order_broker_order_id == "__default__"
        else close_order_broker_order_id
    )
    resolved_close_order_canonical_identity = (
        _canonical_identity(close_order_strategy_id, symbol, "sell")
        if close_order_canonical_identity is None
        else close_order_canonical_identity
    )
    if resolved_claimed_client_order_id is not None:
        # close_reservations.claimed_client_order_id carries a FOREIGN KEY
        # against the journal's own `orders` table -- a matching row must
        # exist first. Broker-order *confirmation* still comes only from
        # the caller-supplied `broker_open_orders` evidence passed to
        # `resolve()`; this local row is the separate, independently-
        # verified journal record the resolver now also proves (8th
        # round, Finding 1).
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, stop_price, broker_order_id, "
            "filled_quantity, created_at) "
            "VALUES (?, ?, ?, ?, 'sell', ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                resolved_claimed_client_order_id,
                resolved_close_order_canonical_identity,
                close_order_strategy_id,
                symbol,
                float(close_granted_quantity),
                close_order_order_type,
                close_order_time_in_force,
                close_order_status,
                float(stop_price),
                resolved_close_order_broker_order_id,
                float(close_filled_quantity),
                _NOW,
            ),
        )

    close_reservation_id = f"cr-{symbol.lower()}-{suffix}"
    resolved_close_parent_entry_reservation_id = (
        entry_reservation_id
        if close_reservation_parent_entry_reservation_id == "__default__"
        else close_reservation_parent_entry_reservation_id
    )
    close_remaining_quantity = (
        close_granted_quantity - close_filled_quantity - close_released_quantity
    )
    conn.execute(
        "INSERT INTO close_reservations "
        "(close_reservation_id, trigger_key, position_episode_id, parent_entry_reservation_id, "
        "reservation_kind, strategy_id, symbol, quantity_scale, price_scale, "
        "requested_quantity, granted_quantity, filled_quantity, remaining_quantity, "
        "released_quantity, state, claimed_client_order_id, created_at, expires_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            close_reservation_id,
            trigger_key,
            (
                position_episode_id
                if close_reservation_episode_id is None
                else close_reservation_episode_id
            ),
            resolved_close_parent_entry_reservation_id,
            close_reservation_kind,
            close_reservation_strategy_id,
            close_reservation_symbol,
            quantity_scale,
            price_scale,
            _scaled(close_granted_quantity, quantity_scale),
            _scaled(close_granted_quantity, quantity_scale),
            _scaled(close_filled_quantity, quantity_scale),
            _scaled(close_remaining_quantity, quantity_scale),
            _scaled(close_released_quantity, quantity_scale),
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

    if include_oto_chain and not skip_entry_reservation:
        contingent_authorization_id = f"cpa-{symbol.lower()}-{suffix}"
        resolved_cpa_entry_reservation_id = (
            entry_reservation_id
            if cpa_entry_reservation_id == "__default__"
            else cpa_entry_reservation_id
        )
        resolved_cpa_parent_client_order_id = (
            entry_client_order_id
            if cpa_parent_client_order_id == "__default__"
            else cpa_parent_client_order_id
        )
        conn.execute(
            "INSERT INTO contingent_protective_authorizations "
            "(contingent_authorization_id, entry_reservation_id, position_episode_id, "
            "parent_client_order_id, symbol, strategy_id, quantity_scale, "
            "authorized_quantity, activated_quantity, released_quantity, converted_quantity, "
            "state, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)",
            (
                contingent_authorization_id,
                resolved_cpa_entry_reservation_id,
                position_episode_id,
                resolved_cpa_parent_client_order_id,
                symbol,
                strategy_id,
                quantity_scale,
                _scaled(quantity, quantity_scale),
                _scaled(quantity, quantity_scale),
                _scaled(quantity, quantity_scale),
                cpa_state,
                _NOW,
                _NOW,
            ),
        )
        expected_child_spec_id = f"ecs-{symbol.lower()}-{suffix}"
        conn.execute(
            "INSERT INTO oto_expected_children "
            "(expected_child_spec_id, parent_client_order_id, contingent_authorization_id, "
            "symbol, side, max_quantity, quantity_scale, stop_price, price_scale, "
            "order_type, time_in_force, created_at) "
            "VALUES (?, ?, ?, ?, 'sell', ?, ?, ?, ?, ?, ?, ?)",
            (
                expected_child_spec_id,
                entry_client_order_id,
                contingent_authorization_id,
                symbol,
                _scaled(oto_expected_max_quantity, quantity_scale),
                quantity_scale,
                _scaled(oto_expected_stop_price, price_scale),
                price_scale,
                oto_expected_order_type,
                oto_expected_time_in_force,
                _NOW,
            ),
        )
        resolved_oto_child_client_order_id = (
            resolved_claimed_client_order_id
            if oto_child_client_order_id == "__default__"
            else oto_child_client_order_id
        )
        if resolved_oto_child_client_order_id is not None:
            conn.execute(
                "INSERT INTO oto_children "
                "(expected_child_spec_id, child_client_order_id, resolved_at) "
                "VALUES (?, ?, ?)",
                (expected_child_spec_id, resolved_oto_child_client_order_id, _NOW),
            )

    conn.commit()
    return {
        "position_episode_id": position_episode_id,
        "entry_reservation_id": entry_reservation_id,
        "close_reservation_id": close_reservation_id,
        "protective_stop_id": protective_stop_id,
        "trigger_key": trigger_key,
        "claimed_client_order_id": resolved_claimed_client_order_id,
        "entry_client_order_id": entry_client_order_id,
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
    broker_order_id: str | None = "__default__",
) -> Order:
    resolved_broker_order_id = (
        f"broker-{client_order_id}" if broker_order_id == "__default__" else broker_order_id
    )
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
        broker_order_id=resolved_broker_order_id,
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
            quantity=Decimal("13"),
            covered_quantity=Decimal("10"),
            reservation_state="PARTIALLY_FILLED",
            close_reservation_state="PARTIALLY_FILLED",
            close_granted_quantity=Decimal("13"),
            close_filled_quantity=Decimal("3"),
            close_order_status="partially_filled",
        )
        # The entry order/reservation's own quantity was 13; 3 shares have
        # already been sold at the stop, 10 remain resting -- exactly the
        # broker-reported remaining position (13 entry-filled - 3
        # protective-exit-filled = 10 covered/broker).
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


# --- Independent-review remediation, 9th round, Finding 1: a broker-
# reported non-positive (short or flat/zero) Position.quantity must never
# be accepted -- PROJECT.md's current strategies are explicitly long-only,
# and this resolver must fail closed rather than build any speculative
# short-position path. ---


class TestNonPositiveBrokerQuantityBlocks:
    def test_negative_broker_quantity_blocks(self, tmp_path):
        """The exact 9th-round exploit: a broker-reported short
        (quantity=-10) against a local chain protecting a 10-share long
        was previously ACCEPTED via Decimal(...).copy_abs() -- SELL
        increases a short rather than protecting it. Must be rejected,
        never resolved via absolute value."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", quantity=Decimal("10"))
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="not strictly positive",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", -10.0), (order,))

    def test_zero_quantity_position_is_structurally_impossible(self, tmp_path):
        """`core.models.Position` itself already forbids quantity=0 at
        construction (`_validate`'s own `quantity == 0` check) -- "a flat
        position is the absence of a Position, not a zero-quantity one".
        Documents (rather than re-tests as new behavior) that a zero
        broker quantity can never reach this resolver in the first place;
        writing a test asserting resolver-level rejection would pass
        without any resolver change, which is not a genuine regression."""
        with pytest.raises(ValidationError, match="must not be zero"):
            _position("SPY", 0.0)

    def test_noncanonical_negative_quantity_bypass_blocks(self, tmp_path):
        """A `model_construct` bypass can smuggle a `Position` whose
        `quantity` never passed the model's own validator at all -- still
        must be rejected as non-positive once reconstructed, exactly like
        an ordinarily-constructed negative quantity."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", quantity=Decimal("10"))
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        bypassed = Position.model_construct(
            symbol="SPY", quantity=-10.0, avg_entry_price=450.0, current_price=451.0
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="not strictly positive",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(bypassed, (order,))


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
            match="unclaimed RESERVED, released, cancellation-pending, or already-FILLED",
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


# --- Independent-review remediation, 8th round, Finding 1: the complete
# local protection chain -- OTO chain rows, local order broker_order_id,
# strategy identity, entry filled_quantity, and close reservation
# quantity/state semantics -- must all be proven, not merely the
# broker-order match alone. Each test below is one of the reviewer's five
# named broken links, reproduced individually against an otherwise fully
# valid chain (real broker Position + a live matching SELL stop order). ---


class TestFullChainProofClosesEighthRoundFinding1:
    def test_missing_oto_chain_blocks(self, tmp_path):
        """The exact repro: protection_mode='oto_stop_attached' but zero
        oto_expected_children/oto_children rows -- a claimed OTO
        attachment with no materialized OTO expectation/resolution."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", include_oto_chain=False)
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no oto_expected_children row",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_oto_child_naming_a_different_order_than_the_claimed_close_blocks(self, tmp_path):
        """The OTO chain exists, but its resolved child names a different
        order than the close reservation's own claimed_client_order_id --
        two disagreeing sources of the same supposed identity."""
        conn = _connect(tmp_path)
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, stop_price, created_at) "
            "VALUES ('co-spy-different-child', 'identity-co-spy-different-child', 'momentum', "
            "'SPY', 'sell', 10, 'stop', 'gtc', 'submitted', 440.0, ?)",
            (_NOW,),
        )
        seeded = _seed_protected_position(
            conn, symbol="SPY", oto_child_client_order_id="co-spy-different-child"
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="resolved OTO child order",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_order_local_row_broker_order_id_null_blocks(self, tmp_path):
        """The exact repro: a real, live, matching broker SELL stop order
        exists, but the local `orders` row the close reservation claims
        has broker_order_id=NULL -- never actually confirmed submitted,
        only journal intent."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", close_order_broker_order_id=None)
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="has no broker_order_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_order_local_row_broker_order_id_null_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", entry_order_broker_order_id=None)
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* has no broker_order_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_reservation_strategy_id_changed_to_different_strategy_blocks(self, tmp_path):
        """The exact repro: entry_reservations.strategy_id substituted
        for a different strategy than the one its own position_episode
        actually belongs to."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            strategy_id="momentum",
            entry_reservation_strategy_id="mean_reversion",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="parent entry_reservations row strategy_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_reservation_strategy_id_changed_to_different_strategy_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            strategy_id="momentum",
            close_reservation_strategy_id="mean_reversion",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="close_reservations row strategy_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_reservation_parent_entry_reservation_id_substituted_blocks(self, tmp_path):
        """cr.parent_entry_reservation_id substituted for a different,
        real entry reservation than the one the protective stop itself
        names as its own parent -- two disagreeing sources of the same
        supposed identity."""
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="QQQ", suffix="unrelated")
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            close_reservation_parent_entry_reservation_id="er-qqq-unrelated",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="close_reservations row parent_entry_reservation_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_reservation_filled_quantity_shrunk_while_broker_and_stop_unchanged_blocks(
        self, tmp_path
    ):
        """The exact repro: a FILLED entry reservation's own
        filled_quantity quietly reduced from 10 to 1 (original_quantity/
        the entry order's own quantity stay 10), while the broker
        position and its protective stop's covered_quantity both stayed
        at 10 -- the reservation's own record of what was actually filled
        no longer explains the currently protected quantity (entry
        filled_quantity minus close filled_quantity must equal
        covered_quantity)."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("10"),
            entry_filled_quantity=Decimal("1"),
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="minus close filled_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_reservation_filled_state_while_broker_position_still_open_blocks(self, tmp_path):
        """The exact repro: the close reservation's state forged to
        FILLED with filled_quantity=granted_quantity and remaining_
        quantity=0, while the broker still reports the full open position
        and a fresh SUBMITTED full protective stop -- FILLED must never
        be treated as still-active coverage."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("10"),
            close_reservation_state="FILLED",
            close_filled_quantity=Decimal("10"),
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="close_reservations row is in state 'FILLED'",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_reservation_remaining_quantity_disagrees_with_covered_quantity_blocks(
        self, tmp_path
    ):
        """A CLAIMED close reservation whose own remaining_quantity no
        longer agrees with its protective stop's covered_quantity -- a
        partial fill/release the protective stop's own covered_quantity
        was never updated to reflect."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("10"),
            close_granted_quantity=Decimal("10"),
            close_filled_quantity=Decimal("4"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("10"),
            filled_quantity=Decimal("4"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="close_reservations row remaining_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_order_local_row_quantity_disagrees_with_matched_broker_order_blocks(
        self, tmp_path
    ):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", close_order_status="partially_filled")
        # A broker order matching identity/stop-price/resting-quantity/
        # status, but whose *own* quantity/filled_quantity shape disagrees
        # with the local orders row's own recorded (quantity=10,
        # filled=0) shape -- proves the local-row-vs-broker-order
        # cross-check, not merely resting-quantity-vs-position agreement.
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("13"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="local orders row .* quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))


# --- Independent-review remediation, 9th round, Finding 3: the prior
# `entry_reservations.filled_quantity == protective_stops.covered_quantity`
# invariant falsely blocked a legitimate partial protective-fill lifecycle
# (entry fully filled, protective stop partially filled/resting, current
# broker position reduced accordingly) -- replaced with `entry
# filled_quantity - close filled_quantity == covered_quantity`, computed
# with exact context-independent arithmetic, alongside the preserved
# `close remaining_quantity == covered_quantity` check and new fail-closed
# bounds on impossible totals. ---


class TestPartialProtectiveFillLifecycleClosesNinthRoundFinding3:
    def test_partial_protective_fill_lifecycle_resolves(self, tmp_path):
        """The exact legitimate repro: entry fill 10; protective stop
        granted/total 10, PARTIALLY_FILLED by 3; local+broker protective
        order filled=3/resting=7; close remaining=7; ACTIVE stop
        covered=7; broker Position=7. Every quantity reconciles -- must
        resolve, not fail closed."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_reservation_state="PARTIALLY_FILLED",
            close_granted_quantity=Decimal("10"),
            close_filled_quantity=Decimal("3"),
            close_order_status="partially_filled",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("10"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 7.0), (order,)
        )
        assert evidence.quantity == Decimal("7")
        assert evidence.stop_distance == Decimal("10.00")

    def test_partial_entry_fill_with_no_protective_exit_yet_resolves(self, tmp_path):
        """A genuinely partial ENTRY fill (7 of an originally-reserved 10
        shares), with the protective stop covering exactly what was
        filled and nothing sold yet -- distinct from the above (a partial
        *exit*). Already correctly resolved under the prior invariant
        (7 == 7 trivially); reproduced here as an explicit regression
        guard so the new combined formula does not accidentally break the
        no-exit-yet case."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            reservation_state="PARTIALLY_FILLED",
            entry_filled_quantity=Decimal("7"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
        )
        order = _broker_stop_order(
            symbol="SPY", client_order_id=seeded["claimed_client_order_id"], quantity=Decimal("7")
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 7.0), (order,)
        )
        assert evidence.quantity == Decimal("7")

    def test_close_filled_quantity_exceeding_entry_filled_quantity_blocks(self, tmp_path):
        """Impossible total: the close (exit) reservation's own
        filled_quantity (8) exceeds the entry reservation's own
        filled_quantity (5) -- more shares sold at the stop than were
        ever bought. `_exact_difference` rejects the negative result."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("5"),
            covered_quantity=Decimal("1"),
            close_granted_quantity=Decimal("9"),
            close_filled_quantity=Decimal("8"),
            close_reservation_state="PARTIALLY_FILLED",
            close_order_status="partially_filled",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("9"),
            filled_quantity=Decimal("8"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="filled_quantity .* exceeds its parent entry_reservations",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 1.0), (order,))

    def test_close_granted_quantity_exceeding_entry_filled_quantity_blocks(self, tmp_path):
        """Impossible total: the close reservation was granted authority
        to sell 12 shares while the entry only ever filled 10 -- a close
        reservation can never be granted more than what was actually
        filled at entry, even though its filled/remaining/released shape
        stays internally self-consistent (3 filled, 7 remaining/covered,
        2 released)."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("12"),
            close_filled_quantity=Decimal("3"),
            close_released_quantity=Decimal("2"),
            close_reservation_state="PARTIALLY_FILLED",
            close_order_status="partially_filled",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("12"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="granted_quantity .* exceeds entry filled_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_covered_quantity_stale_relative_to_entry_and_close_fills_blocks(self, tmp_path):
        """A stale `covered_quantity`: it self-consistently agrees with
        both the close reservation's own remaining_quantity (5) and the
        broker-reported position (5), but that trio disagrees with what
        the entry/close fill totals actually compute to (10 filled at
        entry - 3 filled at the stop = 7) -- proving `covered_quantity`
        is independently cross-checked against the fill totals, not just
        against `remaining_quantity`/the broker position."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("5"),
            close_granted_quantity=Decimal("8"),
            close_filled_quantity=Decimal("3"),
            close_reservation_state="PARTIALLY_FILLED",
            close_order_status="partially_filled",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("8"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagreeing with covered_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 5.0), (order,))


# --- Independent-review remediation, 9th round, Finding 2: complete
# local/OTO identity binding -- the entry order's own strategy_id/
# order_type/quantity/filled_quantity/limit_price/canonical_identity, the
# close order's own strategy_id/order_type/canonical_identity, and the
# full oto_expected_children/contingent_protective_authorizations
# economic/identity chain were all previously either entirely absent from
# the SELECT or checked only by loose membership -- each mutation below
# was independently ACCEPTED before this round. ---


class TestLocalOtoIdentityBindingClosesNinthRoundFinding2:
    def test_entry_order_strategy_id_substituted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", entry_order_strategy_id="different")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* strategy_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_order_type_not_limit_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", entry_order_type="stop")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* order_type",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_order_quantity_substituted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", entry_order_quantity=Decimal("999"))
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_order_filled_quantity_disagrees_with_reservation_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        conn.execute(
            "UPDATE orders SET filled_quantity = 4 WHERE client_order_id = ?",
            (seeded["entry_client_order_id"],),
        )
        conn.commit()
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* filled_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_order_limit_price_disagrees_with_reservation_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", entry_order_limit_price=Decimal("451.00")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* limit_price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_order_canonical_identity_names_a_different_strategy_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", entry_order_canonical_identity="different|SPY|buy|" + _NOW
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* canonical_identity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_contingent_authorization_entry_reservation_id_substituted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="QQQ", suffix="unrelated", include_oto_chain=False)
        seeded = _seed_protected_position(
            conn, symbol="SPY", cpa_entry_reservation_id="er-qqq-unrelated"
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="contingent_protective_authorizations .* entry_reservation_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_contingent_authorization_state_not_converted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", cpa_state="FULLY_ACTIVE")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="contingent_protective_authorizations .* state",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_oto_expected_max_quantity_shrunk_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", oto_expected_max_quantity=Decimal("1")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="oto_expected_children .* max_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_oto_expected_stop_price_shifted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", oto_expected_stop_price=Decimal("430.00")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="oto_expected_children .* stop_price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_oto_expected_order_type_stop_limit_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", oto_expected_order_type="stop_limit")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="oto_expected_children .* order_type",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_oto_expected_time_in_force_disagrees_with_close_order_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", oto_expected_time_in_force="ioc")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="oto_expected_children .* time_in_force",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_order_strategy_id_substituted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", close_order_strategy_id="different")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="local orders row .* strategy_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_order_type_disagrees_with_canonical_broker_order_blocks(self, tmp_path):
        """The exact 9th-round exploit: the local close order's own
        order_type changed from `stop` to `stop_limit` (still a member of
        the loosely-checked protective-type set) while the canonical
        broker open order this resolver matched stays `stop` -- must be
        rejected as a broker/local order_type disagreement, not merely
        checked for set membership independently on each side."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", close_order_order_type="stop_limit")
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            order_type=OrderType.STOP,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="order_type .* disagrees with the matched broker order",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_order_canonical_identity_names_a_different_strategy_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", close_order_canonical_identity="different|SPY|sell|" + _NOW
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="local orders row .* canonical_identity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))
