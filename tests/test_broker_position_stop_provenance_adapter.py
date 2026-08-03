"""Tests for tradebot.execution.broker_position_stop_provenance_adapter
(independent-review remediation, 6th round, Finding 3): real SQLite, the
real admission schema, no broker/paper/live action."""

from __future__ import annotations

from decimal import Decimal

import pytest

from tradebot.core.models import Position
from tradebot.core.scaled_decimal import RoundingDirection, to_scaled_int
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.broker_position_stop_provenance_adapter import (
    BrokerPositionStopProvenanceAdapter,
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
    reservation_symbol: str | None = None,
    reservation_episode_id: str | None = None,
    suffix: str = "1",
    skip_entry_reservation: bool = False,
) -> dict[str, str]:
    if covered_quantity is None:
        covered_quantity = quantity
    reservation_symbol = symbol if reservation_symbol is None else reservation_symbol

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
    if not skip_entry_reservation:
        reservation_episode_id_value = (
            position_episode_id if reservation_episode_id is None else reservation_episode_id
        )
        conn.execute(
            "INSERT INTO entry_reservations "
            "(entry_reservation_id, trigger_key, position_episode_id, strategy_id, symbol, "
            "quantity_scale, price_scale, money_scale, original_quantity, filled_quantity, "
            "remaining_quantity, released_quantity, max_limit_price, original_notional, "
            "original_risk_amount, state, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?, ?, 'FILLED', ?, ?)",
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
                _NOW,
                _NOW,
            ),
        )

    close_reservation_id = f"cr-{symbol.lower()}-{suffix}"
    conn.execute(
        "INSERT INTO close_reservations "
        "(close_reservation_id, trigger_key, position_episode_id, parent_entry_reservation_id, "
        "reservation_kind, strategy_id, symbol, quantity_scale, price_scale, "
        "requested_quantity, granted_quantity, filled_quantity, remaining_quantity, "
        "released_quantity, state, created_at, expires_at) "
        "VALUES (?, ?, ?, ?, 'protective_stop', ?, ?, ?, ?, ?, ?, 0, ?, 0, 'RESERVED', ?, ?)",
        (
            close_reservation_id,
            trigger_key,
            position_episode_id,
            entry_reservation_id,
            strategy_id,
            symbol,
            quantity_scale,
            price_scale,
            _scaled(quantity, quantity_scale),
            _scaled(quantity, quantity_scale),
            _scaled(quantity, quantity_scale),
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
        "VALUES (?, ?, ?, ?, 'oto_stop_attached', ?, ?, ?, ?, ?, ?)",
        (
            protective_stop_id,
            position_episode_id,
            entry_reservation_id,
            close_reservation_id,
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
    }


def _position(symbol: str = "SPY", quantity: float = 10.0) -> Position:
    return Position(symbol=symbol, quantity=quantity, avg_entry_price=450.0, current_price=451.0)


def _connect(tmp_path):
    db_path = tmp_path / "j.sqlite3"
    conn = open_connection(db_path)
    init_schema(conn)
    conn.commit()
    return conn


class TestValidProvenanceResolves:
    def test_resolves_spy_only_valid_provenance(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY")
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0))
        assert evidence.symbol == "SPY"
        assert evidence.quantity == Decimal("10")
        assert evidence.stop_distance == Decimal("10.00")
        assert evidence.open_risk_amount == Decimal("100.00")

    def test_resolves_qqq_only_valid_provenance(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn, symbol="QQQ", entry_price=Decimal("380.00"), stop_price=Decimal("370.00")
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(_position("QQQ", 10.0))
        assert evidence.symbol == "QQQ"
        assert evidence.stop_distance == Decimal("10.00")

    def test_resolves_a_negative_broker_quantity_short_via_absolute_value(self, tmp_path):
        """Broker-reported quantity may be negative for a short; the
        resolver compares against the absolute covered quantity."""
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", quantity=Decimal("10"))
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", -10.0))
        assert evidence.quantity == Decimal("10")


class TestMissingOrAmbiguousProvenanceBlocks:
    def test_no_position_episode_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="no OPEN position_episode"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0))

    def test_closed_episode_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", episode_state="CLOSED")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="no OPEN position_episode"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0))

    def test_no_active_protective_stop_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", stop_state="PENDING")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="no currently ACTIVE"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0))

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
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0))

    def test_duplicate_open_episodes_for_same_symbol_blocks(self, tmp_path):
        """Two different strategies both holding an OPEN episode for the
        same symbol is a genuine architecture ambiguity (§20 leaves no
        single-episode-per-symbol invariant) -- fail closed rather than
        silently pick one."""
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", strategy_id="momentum", suffix="1")
        _seed_protected_position(conn, symbol="SPY", strategy_id="mean_reversion", suffix="2")
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="ambiguous"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0))

    def test_duplicate_active_protective_stops_for_same_episode_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        ids = _seed_protected_position(conn, symbol="SPY", suffix="1")
        # A second, independently-minted ACTIVE protective stop for the
        # *same* episode -- two conflicting sources of truth.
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
            "filled_quantity, remaining_quantity, released_quantity, state, created_at, "
            "expires_at) "
            "VALUES ('cr-spy-dup', 'trigger-spy-1', ?, 'er-spy-dup', 'protective_stop', "
            "'momentum', 'SPY', 0, 2, 10, 10, 0, 10, 0, 'RESERVED', ?, ?)",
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
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0))


class TestIdentityMismatchBlocks:
    def test_mismatched_reservation_symbol_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", reservation_symbol="QQQ")
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="disagrees"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0))

    def test_mismatched_reservation_episode_id_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        # A second, unrelated OPEN episode for QQQ so the mismatched
        # episode id genuinely resolves to a real (but wrong) row.
        _seed_protected_position(conn, symbol="QQQ", suffix="unrelated")
        _seed_protected_position(conn, symbol="SPY", reservation_episode_id="pe-qqq-unrelated")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="episode/order identity"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0))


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
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0))

    def test_broker_local_divergence_larger_broker_quantity_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn, symbol="SPY", quantity=Decimal("10"), covered_quantity=Decimal("10")
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="quantity-incomplete"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 15.0))

    def test_non_positive_stop_distance_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn, symbol="SPY", entry_price=Decimal("450.00"), stop_price=Decimal("460.00")
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="non-positive"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0))
