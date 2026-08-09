"""Task 5C2 — atomic protective-exit handoff preparation.

Tests for `protective_exit_handoff_store.ProtectiveExitHandoffStore`, the
production `prepare()`/`get()` implementation binding the real Phase 7C
strategy-exit reservation/order to the still-live protective target in one
durable v4 `PREPARED` `protective_exit_handoffs` transaction.

Real, fully migrated SQLite (init_schema + Phase 7B v1-v6 + Phase 7D v1-v7 +
Phase 7E v1-v3 + Phase 8 execution v1-v4) and a fake in-memory
`BrokerInterface` — no broker/network endpoint, no handler invocation.
"""

from __future__ import annotations

import inspect
from datetime import UTC, datetime, timedelta
from pathlib import Path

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
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission import phase7d_schema, phase7e_admission_verdict_schema
from tradebot.execution.admission.phase7b_close_reservation_store import (
    Phase7BCloseReservationStore,
)
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema, new_id
from tradebot.execution.admission.phase8_execution_schema import (
    migrate_phase8_execution_schema,
    migrate_phase8_execution_schema_v2,
    migrate_phase8_execution_schema_v3,
    migrate_phase8_execution_schema_v4,
)
from tradebot.execution.admission.protective_exit_handoff_models import (
    PreparedProtectiveExitHandoff,
    ProtectiveExitHandoffIncoherentBrokerEvidenceError,
    ProtectiveExitHandoffNotFoundError,
    ProtectiveExitHandoffRecord,
    ProtectiveExitHandoffReplayConflictError,
    ProtectiveExitHandoffStateError,
    ProtectiveExitHandoffTargetEvidenceMismatchError,
    ProtectiveExitHandoffValidationError,
)
from tradebot.execution.admission.protective_exit_handoff_store import ProtectiveExitHandoffStore
from tradebot.execution.admission.schema import init_schema

DECISION_TIME_ISO = "2026-08-09T15:00:00+00:00"
ECONOMIC_EXPIRY_ISO = "2026-08-10T15:00:00+00:00"
EVALUATED_AT = datetime(2026, 8, 9, 15, 1, 0, tzinfo=UTC)
EXPIRES_AT = datetime(2026, 8, 10, 14, 0, 0, tzinfo=UTC)


# ---------------------------------------------------------------------------
# Connection setup: real, fully migrated SQLite through Phase 8 execution v4.
# ---------------------------------------------------------------------------


def _fully_migrated_connection(tmp_path: Path, name: str = "handoff.sqlite3"):
    conn = open_connection(tmp_path / name)
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    phase7d_schema.migrate_phase7d_schema(conn)
    phase7d_schema.migrate_phase7d_schema_v2(conn)
    phase7d_schema.migrate_phase7d_schema_v3(conn)
    phase7d_schema.migrate_phase7d_schema_v4(conn)
    phase7d_schema.migrate_phase7d_schema_v5(conn)
    phase7d_schema.migrate_phase7d_schema_v6(conn)
    phase7d_schema.migrate_phase7d_schema_v7(conn)
    migrate_phase7b_schema(conn)
    phase7e_admission_verdict_schema.migrate_phase7e_schema(conn)
    phase7e_admission_verdict_schema.migrate_phase7e_schema_v2(conn)
    phase7e_admission_verdict_schema.migrate_phase7e_schema_v3(conn)
    migrate_phase8_execution_schema(conn, now=datetime(2026, 8, 9, tzinfo=UTC))
    migrate_phase8_execution_schema_v2(conn)
    migrate_phase8_execution_schema_v3(conn)
    migrate_phase8_execution_schema_v4(conn)
    return conn


# ---------------------------------------------------------------------------
# Fake broker (mirrors tests/test_phase7b_close_reservation_admission.py's
# own _FakeBroker convention exactly).
# ---------------------------------------------------------------------------


class _FakeBroker(BrokerInterface):
    def __init__(
        self,
        *,
        account: AccountInfo | None = None,
        positions: tuple[Position, ...] = (),
        open_orders: tuple[Order, ...] = (),
    ) -> None:
        self.account = account if account is not None else _account_info()
        self.positions = positions
        self.open_orders = open_orders

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise NotImplementedError

    def get_account(self) -> AccountInfo:
        return self.account

    def get_positions(self) -> list[Position]:
        return list(self.positions)

    def submit_order(self, order: Order) -> Order:
        raise AssertionError("ProtectiveExitHandoffStore must never submit orders itself")

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError("ProtectiveExitHandoffStore must never cancel orders itself")

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def list_open_orders(self) -> list[Order]:
        return list(self.open_orders)

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError


def _account_info(**overrides) -> AccountInfo:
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


# ---------------------------------------------------------------------------
# Baseline evidence fixture: seeds the exact pre-existing Phase 7 rows a
# PREPARE binds to (OPEN episode, FILLED entry reservation/BUY order,
# CONVERTED OTO authorization/child, ACTIVE protective stop, SUBMITTED
# protective close reservation, broker-submitted zero-fill target order) —
# never the strategy-exit reservation/replacement order, which prepare()
# itself must create. Triggers on the four Phase 7 tables this bypasses are
# dropped only for the duration of this raw fabrication and then restored
# verbatim (same captured SQL), so schema-authority fingerprints and every
# ordinary insert-shape/claim-gate trigger prepare() itself depends on are
# unaffected afterward.
# ---------------------------------------------------------------------------


def _seed_baseline(
    conn,
    *,
    suffix: str,
    strategy_id: str = "spy_mean_reversion",
    symbol: str = "SPY",
    quantity: int = 100,
    quantity_scale: int = 0,
    price_scale: int = 2,
    stop_price_scaled: int = 2000,
    limit_price_scaled: int | None = None,
    target_order_type: str = "stop",
    target_time_in_force: str = "day",
    decision_time_iso: str = DECISION_TIME_ISO,
    economic_expiry_iso: str = ECONOMIC_EXPIRY_ISO,
    protective_close_state: str = "SUBMITTED",
) -> dict[str, object]:
    tables = ("position_episodes", "entry_reservations", "close_reservations", "protective_stops")
    placeholders = ",".join("?" * len(tables))
    trigger_rows = conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND tbl_name IN "
        f"({placeholders})",
        tables,
    ).fetchall()
    to_restore = [
        (row["name"], row["sql"])
        for row in trigger_rows
        if row["name"] != "trg_close_reservation_state_transition"
    ]
    for name, _ in to_restore:
        conn.execute(f'DROP TRIGGER "{name}"')

    episode_id = f"pe-{suffix}"
    entry_reservation_id = f"er-{suffix}"
    entry_client_order_id = f"tb-entry-{suffix}"
    protective_close_id = f"cr-stop-{suffix}"
    protective_stop_id = f"ps-{suffix}"
    target_client_order_id = f"tb-target-{suffix}"
    target_broker_order_id = f"broker-target-{suffix}"
    entry_trigger_key = f"trg-entry-{suffix}"
    stop_trigger_key = f"trg-stop-{suffix}"
    exit_trigger_key = f"trg-exit-{suffix}"
    contingent_authorization_id = f"cpa-{suffix}"
    expected_child_spec_id = f"oec-{suffix}"
    quantity_units = quantity / (10**quantity_scale)
    now_iso = decision_time_iso

    try:
        conn.execute("PRAGMA ignore_check_constraints = ON")

        for trigger_key in (entry_trigger_key, stop_trigger_key, exit_trigger_key):
            conn.execute(
                "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
                "VALUES (?, ?, 'strategy_signal', ?)",
                (f"trgid-{trigger_key}", trigger_key, now_iso),
            )

        policy_hash = new_id("pol")
        conn.execute(
            "INSERT INTO risk_policy_snapshots (policy_hash, schema_version, "
            "canonical_policy_json, evaluator_version, first_recorded_at) "
            "VALUES (?, 1, '{}', 1, ?)",
            (policy_hash, now_iso),
        )
        conn.execute(
            "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
            "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
            "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
            "VALUES (?, 1, ?, ?, 'exit_long', ?, '15Min', 'bar-1', '{}', 'hash', ?, ?, ?)",
            (
                exit_trigger_key,
                strategy_id,
                symbol,
                decision_time_iso,
                policy_hash,
                economic_expiry_iso,
                now_iso,
            ),
        )

        conn.execute(
            "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, "
            "opened_at, state, quantity_scale) VALUES (?, ?, ?, ?, 'OPEN', ?)",
            (episode_id, symbol, strategy_id, now_iso, quantity_scale),
        )
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, limit_price, filled_quantity, "
            "filled_avg_price, created_at) VALUES (?, ?, ?, ?, 'buy', ?, 'limit', 'day', "
            "'filled', 25.0, ?, 25.0, ?)",
            (
                entry_client_order_id,
                f"{strategy_id}|{symbol}|buy|{now_iso}",
                strategy_id,
                symbol,
                quantity_units,
                quantity_units,
                now_iso,
            ),
        )
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, stop_price, limit_price, "
            "broker_order_id, filled_quantity, filled_avg_price, created_at) "
            "VALUES (?, ?, ?, ?, 'sell', ?, ?, ?, 'submitted', ?, ?, ?, 0, NULL, ?)",
            (
                target_client_order_id,
                f"{strategy_id}|{symbol}|sell|{now_iso}",
                strategy_id,
                symbol,
                quantity_units,
                target_order_type,
                target_time_in_force,
                stop_price_scaled / (10**price_scale),
                None if limit_price_scaled is None else limit_price_scaled / (10**price_scale),
                target_broker_order_id,
                now_iso,
            ),
        )
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, "
            "position_episode_id, strategy_id, symbol, quantity_scale, price_scale, "
            "money_scale, original_quantity, filled_quantity, remaining_quantity, "
            "released_quantity, max_limit_price, original_notional, original_risk_amount, "
            "state, claimed_client_order_id, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, 4, ?, ?, 0, 0, 2500, 250000, 20000, 'FILLED', ?, ?, "
            "'2026-08-11T00:00:00+00:00')",
            (
                entry_reservation_id,
                entry_trigger_key,
                episode_id,
                strategy_id,
                symbol,
                quantity_scale,
                price_scale,
                quantity,
                quantity,
                entry_client_order_id,
                now_iso,
            ),
        )
        conn.execute(
            "INSERT INTO contingent_protective_authorizations (contingent_authorization_id, "
            "entry_reservation_id, position_episode_id, parent_client_order_id, symbol, "
            "strategy_id, quantity_scale, authorized_quantity, activated_quantity, "
            "released_quantity, converted_quantity, state, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 'CONVERTED', ?, ?)",
            (
                contingent_authorization_id,
                entry_reservation_id,
                episode_id,
                entry_client_order_id,
                symbol,
                strategy_id,
                quantity_scale,
                quantity,
                quantity,
                quantity,
                now_iso,
                now_iso,
            ),
        )
        conn.execute(
            "INSERT INTO oto_expected_children (expected_child_spec_id, "
            "parent_client_order_id, contingent_authorization_id, symbol, side, "
            "max_quantity, quantity_scale, stop_price, price_scale, order_type, "
            "time_in_force, created_at) VALUES (?, ?, ?, ?, 'sell', ?, ?, ?, ?, ?, ?, ?)",
            (
                expected_child_spec_id,
                entry_client_order_id,
                contingent_authorization_id,
                symbol,
                quantity,
                quantity_scale,
                stop_price_scaled,
                price_scale,
                target_order_type,
                target_time_in_force,
                now_iso,
            ),
        )
        conn.execute(
            "INSERT INTO oto_children (expected_child_spec_id, child_client_order_id, "
            "resolved_at) VALUES (?, ?, ?)",
            (expected_child_spec_id, target_client_order_id, now_iso),
        )
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, parent_entry_reservation_id, "
            "originating_contingent_authorization_id, reservation_kind, strategy_id, symbol, "
            "quantity_scale, price_scale, requested_quantity, granted_quantity, "
            "remaining_quantity, state, claimed_client_order_id, claimed_at, "
            "expected_client_order_id, client_order_id_scheme, client_order_id_scheme_version, "
            "identity_source_type, identity_source_id, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, 'protective_stop', ?, ?, ?, ?, ?, ?, ?, 'CLAIMED', ?, ?, ?, "
            "'oto_child_v1', 1, 'oto_expected_child', ?, ?, '2026-08-11T00:00:00+00:00')",
            (
                protective_close_id,
                stop_trigger_key,
                episode_id,
                entry_reservation_id,
                contingent_authorization_id,
                strategy_id,
                symbol,
                quantity_scale,
                price_scale,
                quantity,
                quantity,
                quantity,
                target_client_order_id,
                _epoch_us(datetime.fromisoformat(now_iso)),
                target_client_order_id,
                expected_child_spec_id,
                now_iso,
            ),
        )
        if protective_close_state == "SUBMITTED":
            conn.execute(
                "UPDATE close_reservations SET state = 'SUBMITTED' WHERE close_reservation_id = ?",
                (protective_close_id,),
            )
        elif protective_close_state != "CLAIMED":
            raise ValueError(f"unsupported protective_close_state {protective_close_state!r}")
        conn.execute(
            "INSERT INTO protective_stops (protective_stop_id, position_episode_id, "
            "parent_entry_reservation_id, close_reservation_id, protection_mode, state, "
            "stop_price, limit_price, price_scale, covered_quantity, quantity_scale, "
            "updated_at) VALUES (?, ?, ?, ?, 'oto_stop_attached', 'ACTIVE', ?, ?, ?, ?, ?, ?)",
            (
                protective_stop_id,
                episode_id,
                entry_reservation_id,
                protective_close_id,
                stop_price_scaled,
                limit_price_scaled,
                price_scale,
                quantity,
                quantity_scale,
                now_iso,
            ),
        )
    finally:
        conn.execute("PRAGMA ignore_check_constraints = OFF")
        for name, sql in to_restore:
            conn.execute(sql)
    conn.commit()

    return {
        "position_episode_id": episode_id,
        "entry_reservation_id": entry_reservation_id,
        "parent_entry_client_order_id": entry_client_order_id,
        "protective_close_reservation_id": protective_close_id,
        "protective_stop_id": protective_stop_id,
        "target_client_order_id": target_client_order_id,
        "target_broker_order_id": target_broker_order_id,
        "exit_trigger_key": exit_trigger_key,
        "strategy_id": strategy_id,
        "symbol": symbol,
        "quantity": quantity,
        "quantity_scale": quantity_scale,
        "price_scale": price_scale,
        "quantity_units": quantity_units,
        "stop_price_scaled": stop_price_scaled,
        "limit_price_scaled": limit_price_scaled,
        "target_order_type": target_order_type,
        "target_time_in_force": target_time_in_force,
    }


def _epoch_us(value: datetime) -> int:
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _target_order(evidence: dict, *, status: OrderStatus = OrderStatus.SUBMITTED) -> Order:
    order_type = OrderType(evidence["target_order_type"])
    limit_price_scaled = evidence["limit_price_scaled"]
    price_scale = evidence["price_scale"]
    return Order(
        client_order_id=evidence["target_client_order_id"],
        symbol=evidence["symbol"],
        side=OrderSide.SELL,
        quantity=evidence["quantity_units"],
        order_type=order_type,
        time_in_force=TimeInForce(evidence["target_time_in_force"]),
        status=status,
        stop_price=evidence["stop_price_scaled"] / (10**price_scale),
        limit_price=None if limit_price_scaled is None else limit_price_scaled / (10**price_scale),
        broker_order_id=evidence["target_broker_order_id"],
        filled_quantity=0.0,
        filled_avg_price=None,
    )


def _long_position(evidence: dict, *, quantity: float | None = None) -> Position:
    return Position(
        symbol=evidence["symbol"],
        quantity=evidence["quantity_units"] if quantity is None else quantity,
        avg_entry_price=25.0,
        current_price=25.0,
    )


def _broker_for(evidence: dict, *, extra_positions: tuple[Position, ...] = ()) -> _FakeBroker:
    return _FakeBroker(
        positions=(_long_position(evidence), *extra_positions),
        open_orders=(_target_order(evidence),),
    )


def _store(
    conn, broker: _FakeBroker | None = None, evidence: dict | None = None
) -> ProtectiveExitHandoffStore:
    if broker is None:
        broker = _broker_for(evidence) if evidence is not None else _FakeBroker()
    return ProtectiveExitHandoffStore(conn, broker)


# ---------------------------------------------------------------------------
# RED 1: import/frozen/extra-forbid models and missing-row get().
# ---------------------------------------------------------------------------


class TestModels:
    def test_record_is_frozen_and_extra_forbid(self):
        kwargs = dict(
            handoff_id="peh-cr-1",
            strategy_exit_close_reservation_id="cr-1",
            superseded_close_reservation_id="cr-2",
            protective_stop_id="ps-1",
            position_episode_id="pe-1",
            parent_entry_reservation_id="er-1",
            strategy_id="s",
            symbol="SPY",
            quantity_scale=0,
            price_scale=2,
            replacement_quantity_scaled=100,
            target_client_order_id="tb-target",
            target_broker_order_id="broker-target",
            replacement_client_order_id="tb-replacement",
            target_order_type="stop",
            target_time_in_force="day",
            target_stop_price_scaled=2000,
            target_limit_price_scaled=None,
            state="PREPARED",
            prepared_at=datetime(2026, 8, 9, tzinfo=UTC),
            resolved_at=None,
            ambiguity_reconciled_at=None,
            canonical_reconciliation_json=None,
            canonical_json="{}",
            content_hash="0" * 64,
        )
        record = ProtectiveExitHandoffRecord(**kwargs)
        with pytest.raises(ValidationError):
            record.state = "CONFIRMED"
        with pytest.raises(ValidationError):
            ProtectiveExitHandoffRecord(**{**kwargs, "unexpected_field": 1})

    def test_get_returns_none_for_missing_handoff(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            store = _store(conn)
            assert store.get("peh-does-not-exist") is None
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# RED 2/3: exact PREPARED positive paths (SPY DAY STOP, BTC/USD GTC
# STOP_LIMIT).
# ---------------------------------------------------------------------------


class TestPreparePositive:
    def test_spy_day_stop_prepares_atomically(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="spy1")
            store = _store(conn, evidence=evidence)

            prepared = store.prepare(
                trigger_key=evidence["exit_trigger_key"],
                protective_close_reservation_id=evidence["protective_close_reservation_id"],
                target=_target_order(evidence),
                evaluated_at=EVALUATED_AT,
                expires_at=EXPIRES_AT,
            )

            assert isinstance(prepared, PreparedProtectiveExitHandoff)
            record = prepared.record
            assert record.state == "PREPARED"
            assert record.superseded_close_reservation_id == (
                evidence["protective_close_reservation_id"]
            )
            assert record.target_time_in_force == "day"
            assert record.target_order_type == "stop"
            assert record.parent_entry_reservation_id == evidence["entry_reservation_id"]

            # The real Phase 7C strategy-exit reservation exists, CLAIMED,
            # naming the protective close as its supersession target.
            close_store = Phase7BCloseReservationStore(conn, _broker_for(evidence))
            new_reservation = close_store.get_close_reservation(
                record.strategy_exit_close_reservation_id
            )
            assert new_reservation is not None
            assert new_reservation.state == "CLAIMED"
            assert new_reservation.supersedes_close_reservation_id == (
                evidence["protective_close_reservation_id"]
            )
            assert new_reservation.claimed_client_order_id == record.replacement_client_order_id

            replacement_order = conn.execute(
                "SELECT * FROM orders WHERE client_order_id = ?",
                (record.replacement_client_order_id,),
            ).fetchone()
            assert replacement_order["status"] == "pending_submit"
            assert replacement_order["side"] == "sell"
            assert replacement_order["order_type"] == "market"
            assert replacement_order["broker_order_id"] is None

            # The old protective obligation is untouched: still SUBMITTED,
            # still ACTIVE, target order still exactly as observed.
            protective_row = conn.execute(
                "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert protective_row["state"] == "SUBMITTED"
            stop_row = conn.execute(
                "SELECT * FROM protective_stops WHERE protective_stop_id = ?",
                (evidence["protective_stop_id"],),
            ).fetchone()
            assert stop_row["state"] == "ACTIVE"
            target_row = conn.execute(
                "SELECT * FROM orders WHERE client_order_id = ?",
                (evidence["target_client_order_id"],),
            ).fetchone()
            assert target_row["status"] == "submitted"
            assert target_row["filled_quantity"] == 0

            # The v4 row is real and self-consistent.
            v4_row = conn.execute(
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?",
                (record.handoff_id,),
            ).fetchone()
            assert v4_row is not None
            assert v4_row["state"] == "PREPARED"

            replacement = prepared.replacement
            assert replacement.instruction_id == record.replacement_client_order_id
            assert replacement.parent_instruction_id is None
            assert replacement.side == OrderSide.SELL
            assert replacement.order_type == OrderType.MARKET
            assert replacement.time_in_force == TimeInForce.DAY
            assert replacement.quantity == pytest.approx(evidence["quantity_units"])
            assert replacement.limit_price is None
            assert replacement.stop_price is None
            assert replacement.source_bar_end == datetime.fromisoformat(DECISION_TIME_ISO)

            fetched = store.get(record.handoff_id)
            assert fetched == record
        finally:
            conn.close()

    def test_btc_usd_gtc_stop_limit_prepares(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="btc1",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                limit_price_scaled=1950,
            )
            store = _store(conn, evidence=evidence)

            prepared = store.prepare(
                trigger_key=evidence["exit_trigger_key"],
                protective_close_reservation_id=evidence["protective_close_reservation_id"],
                target=_target_order(evidence),
                evaluated_at=EVALUATED_AT,
                expires_at=EXPIRES_AT,
            )
            assert prepared.record.target_time_in_force == "gtc"
            assert prepared.record.target_order_type == "stop_limit"
            assert prepared.record.target_limit_price_scaled == 1950
            assert prepared.replacement.time_in_force == TimeInForce.GTC
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# RED 4: replay is zero-DML and returns the original persisted evidence.
# ---------------------------------------------------------------------------


class TestReplay:
    def test_second_prepare_is_zero_dml_and_returns_identical_record(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="replay1")
            store = _store(conn, evidence=evidence)

            first = store.prepare(
                trigger_key=evidence["exit_trigger_key"],
                protective_close_reservation_id=evidence["protective_close_reservation_id"],
                target=_target_order(evidence),
                evaluated_at=EVALUATED_AT,
                expires_at=EXPIRES_AT,
            )

            before = conn.total_changes
            second = store.prepare(
                trigger_key=evidence["exit_trigger_key"],
                protective_close_reservation_id=evidence["protective_close_reservation_id"],
                target=_target_order(evidence),
                evaluated_at=EVALUATED_AT,
                expires_at=EXPIRES_AT,
            )
            after = conn.total_changes

            assert after == before
            assert second == first
        finally:
            conn.close()

    def test_replay_with_changed_evaluated_at_conflicts(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="replay2")
            store = _store(conn, evidence=evidence)
            store.prepare(
                trigger_key=evidence["exit_trigger_key"],
                protective_close_reservation_id=evidence["protective_close_reservation_id"],
                target=_target_order(evidence),
                evaluated_at=EVALUATED_AT,
                expires_at=EXPIRES_AT,
            )
            with pytest.raises(ProtectiveExitHandoffReplayConflictError):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=_target_order(evidence),
                    evaluated_at=EVALUATED_AT + timedelta(minutes=5),
                    expires_at=EXPIRES_AT,
                )
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# RED 5: failures roll back every new row and leave protection unchanged.
# ---------------------------------------------------------------------------


class TestRollback:
    def test_insufficient_broker_quantity_rolls_back_everything(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="rollback1")
            # No broker long holding at all -- fails deep inside admission,
            # after the strategy-exit reservation row has already been
            # created inside the same transaction.
            broker = _FakeBroker(positions=(), open_orders=(_target_order(evidence),))
            store = _store(conn, broker=broker)

            with pytest.raises(Exception):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=_target_order(evidence),
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                )

            assert (
                conn.execute(
                    "SELECT COUNT(*) FROM close_reservations WHERE trigger_key = ?",
                    (evidence["exit_trigger_key"],),
                ).fetchone()[0]
                == 0
            )
            assert conn.execute("SELECT COUNT(*) FROM protective_exit_handoffs").fetchone()[0] == 0
            protective_row = conn.execute(
                "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert protective_row["state"] == "SUBMITTED"
            stop_row = conn.execute(
                "SELECT * FROM protective_stops WHERE protective_stop_id = ?",
                (evidence["protective_stop_id"],),
            ).fetchone()
            assert stop_row["state"] == "ACTIVE"
        finally:
            conn.close()

    def test_target_evidence_mismatch_never_opens_a_transaction(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="rollback2")
            store = _store(conn, evidence=evidence)
            bad_target = _target_order(evidence).model_copy(update={"filled_quantity": 1.0})

            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=bad_target,
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                )
            assert (
                conn.execute(
                    "SELECT COUNT(*) FROM close_reservations WHERE trigger_key = ?",
                    (evidence["exit_trigger_key"],),
                ).fetchone()[0]
                == 0
            )
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# RED 6: mismatch matrix (representative subset).
# ---------------------------------------------------------------------------


class TestMismatchMatrix:
    def test_missing_protective_close_reservation(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss1")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffNotFoundError):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id="cr-does-not-exist",
                    target=_target_order(evidence),
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                )
        finally:
            conn.close()

    def test_non_submitted_protective_close_reservation_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss2", protective_close_state="CLAIMED")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=_target_order(evidence),
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                )
        finally:
            conn.close()

    def test_inactive_protective_stop_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss3")
            conn.execute(
                "UPDATE protective_stops SET state = 'SUPERSEDED' WHERE protective_stop_id = ?",
                (evidence["protective_stop_id"],),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=_target_order(evidence),
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                )
        finally:
            conn.close()

    def test_closed_episode_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss4")
            conn.execute(
                "UPDATE position_episodes SET state = 'CLOSED' WHERE position_episode_id = ?",
                (evidence["position_episode_id"],),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=_target_order(evidence),
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                )
        finally:
            conn.close()

    def test_stale_expiry_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss5")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=_target_order(evidence),
                    evaluated_at=EVALUATED_AT,
                    expires_at=EVALUATED_AT,
                )
        finally:
            conn.close()

    def test_wrong_action_envelope_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss6")
            conn.execute(
                "UPDATE trigger_signal_envelopes SET action = 'enter_long' WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(Exception):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=_target_order(evidence),
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                )
        finally:
            conn.close()

    def test_caller_mutated_target_quantity_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss7")
            store = _store(conn, evidence=evidence)
            bad_target = _target_order(evidence).model_copy(
                update={"quantity": evidence["quantity_units"] + 1}
            )
            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=bad_target,
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                )
        finally:
            conn.close()

    def test_target_missing_from_broker_open_orders_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss8")
            broker = _FakeBroker(positions=(_long_position(evidence),), open_orders=())
            store = _store(conn, broker=broker)
            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=_target_order(evidence),
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                )
        finally:
            conn.close()

    def test_flat_broker_position_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss9")
            broker = _FakeBroker(positions=(), open_orders=(_target_order(evidence),))
            store = _store(conn, broker=broker)
            with pytest.raises(Exception):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=_target_order(evidence),
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                )
        finally:
            conn.close()

    def test_incoherent_broker_evidence_rejected_before_transaction(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss10")

            class _AlternatingBroker(BrokerInterface):
                def __init__(self) -> None:
                    self._toggle = False

                def health_check(self) -> HealthCheckResult:  # pragma: no cover
                    raise NotImplementedError

                def get_account(self) -> AccountInfo:
                    return _account_info()

                def get_positions(self) -> list[Position]:
                    self._toggle = not self._toggle
                    return [_long_position(evidence)] if self._toggle else []

                def submit_order(self, order: Order) -> Order:
                    raise AssertionError

                def cancel_order(self, client_order_id: str) -> Order:
                    raise AssertionError

                def get_order(self, client_order_id: str):  # pragma: no cover
                    raise NotImplementedError

                def list_open_orders(self) -> list[Order]:
                    return [_target_order(evidence)]

                def get_nested_order(self, broker_order_id: str):  # pragma: no cover
                    raise NotImplementedError

                def query_order_history(self, query):  # pragma: no cover
                    raise NotImplementedError

            store = ProtectiveExitHandoffStore(conn, _AlternatingBroker())
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffIncoherentBrokerEvidenceError):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=_target_order(evidence),
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_wrong_runtime_type_for_target_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss11")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target="not-an-order",  # type: ignore[arg-type]
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                )
        finally:
            conn.close()

    def test_naive_evaluated_at_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss12")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.prepare(
                    trigger_key=evidence["exit_trigger_key"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    target=_target_order(evidence),
                    evaluated_at=datetime(2026, 8, 9, 15, 1, 0),
                    expires_at=EXPIRES_AT,
                )
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# RED 7: architecture — no handler invocation, no general exclusion API, no
# cancel/submit composition, unchanged public Phase 7C method signatures.
# ---------------------------------------------------------------------------


class TestArchitecture:
    def test_store_never_imports_broker_submission_surface(self):
        import tradebot.execution.admission.protective_exit_handoff_store as mod

        source = inspect.getsource(mod)
        assert "submit_order" not in source
        assert "cancel_order" not in source

    def test_public_phase7c_signatures_unchanged(self):
        create_sig = inspect.signature(
            Phase7BCloseReservationStore.create_strategy_exit_reservation
        )
        admit_sig = inspect.signature(Phase7BCloseReservationStore.admit_ordinary_close_reservation)
        assert list(create_sig.parameters) == [
            "self",
            "trigger_key",
            "position_episode_id",
            "strategy_id",
            "symbol",
            "quantity_scale",
            "granted_quantity",
            "requested_quantity",
            "price_scale",
            "expires_at",
            "parent_entry_reservation_id",
        ]
        assert list(admit_sig.parameters) == ["self", "close_reservation_id", "evaluated_at"]
        assert "exclude_close_reservation_id" not in create_sig.parameters
        assert "exclude_close_reservation_id" not in admit_sig.parameters

    def test_no_public_exclusion_bypass_on_close_reservation_store(self):
        public_methods = [
            name
            for name, _ in inspect.getmembers(
                Phase7BCloseReservationStore, predicate=inspect.isfunction
            )
            if not name.startswith("_")
        ]
        for name in public_methods:
            sig = inspect.signature(getattr(Phase7BCloseReservationStore, name))
            for param_name in sig.parameters:
                assert "exclude" not in param_name.lower()
                assert "bypass" not in param_name.lower()
