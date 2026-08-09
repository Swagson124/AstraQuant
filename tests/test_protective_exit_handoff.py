"""Task 5C2 rebuild — atomic protective-exit handoff preparation, RED-first.

Tests-only stage (task-5c2-red-tests-brief.md): the production
`protective_exit_handoff_models`/`protective_exit_handoff_store` modules, the
neutral `tradebot.execution.instruction_models.AdmittedOrderInstruction`, and
the underscore-private `_prepare_protective_exit_supersession_on_connection`
Phase 7C composition seam do not yet exist. Every test below is expected to
fail (import error or assertion failure) until a later implementation stage
satisfies task-5c2-prepare-brief.md, task-5c2-rebuild-brief.md, and every
finding in task-5c2-review-report.md.

Real, fully migrated SQLite (init_schema + Phase 7B v1-v6 + Phase 7D v1-v7 +
Phase 7E v1-v3 + Phase 8 execution v1-v4) and a fake in-memory
`BrokerInterface` — no broker/network endpoint, no handler invocation, no
paper/live wiring.
"""

from __future__ import annotations

import ast
import inspect
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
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
from tradebot.execution.admission.phase7b_close_reservation_models import (
    CloseReservationExpiredError,
    CloseReservationSignalActionMismatchError,
    EnvelopeEconomicallyExpiredError,
    InsufficientClosableQuantityError,
    NoBrokerLongHoldingForCloseError,
    ProtectiveSupersessionEvidenceError,
)
from tradebot.execution.admission.phase7b_close_reservation_store import (
    Phase7BCloseReservationStore,
)
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema, new_id
from tradebot.execution.admission.phase8_execution_schema import (
    Phase8ExecutionSchemaDriftError,
    migrate_phase8_execution_schema,
    migrate_phase8_execution_schema_v2,
    migrate_phase8_execution_schema_v3,
    migrate_phase8_execution_schema_v4,
)
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.broker_evidence_adapter import BrokerEvidenceAdapter

# --- Not-yet-implemented production surface (Task 5C2 rebuild RED stage) --
#
# Every symbol below is imported defensively rather than as a bare
# top-level import: a missing module/name must fail each *dependent test*
# individually at run time (pytest exit code 1: real per-test failures)
# rather than aborting collection of this entire file (exit code 2:
# "interrupted"). `None` is intentionally not a valid callable/type/base
# exception, so any test that actually exercises one of these still fails
# loudly and informatively the moment it does -- this is the required RED
# for this packet, not a workaround that hides it.
try:
    from tradebot.execution.admission.protective_exit_handoff_models import (
        PreparedProtectiveExitHandoff,
        ProtectiveExitHandoffError,
        ProtectiveExitHandoffIncoherentBrokerEvidenceError,
        ProtectiveExitHandoffNotFoundError,
        ProtectiveExitHandoffRecord,
        ProtectiveExitHandoffRelationshipMismatchError,
        ProtectiveExitHandoffReplayConflictError,
        ProtectiveExitHandoffStateError,
        ProtectiveExitHandoffTargetEvidenceMismatchError,
        ProtectiveExitHandoffValidationError,
    )
except ImportError:
    PreparedProtectiveExitHandoff = None
    ProtectiveExitHandoffError = None
    ProtectiveExitHandoffIncoherentBrokerEvidenceError = None
    ProtectiveExitHandoffNotFoundError = None
    ProtectiveExitHandoffRecord = None
    ProtectiveExitHandoffRelationshipMismatchError = None
    ProtectiveExitHandoffReplayConflictError = None
    ProtectiveExitHandoffStateError = None
    ProtectiveExitHandoffTargetEvidenceMismatchError = None
    ProtectiveExitHandoffValidationError = None

try:
    from tradebot.execution.admission.protective_exit_handoff_store import (
        ProtectiveExitHandoffStore,
    )
except ImportError:
    ProtectiveExitHandoffStore = None

try:
    from tradebot.execution.admission.phase7b_close_reservation_store import (
        _prepare_protective_exit_supersession_on_connection,
    )
except ImportError:
    _prepare_protective_exit_supersession_on_connection = None

try:
    from tradebot.execution.instruction_models import AdmittedOrderInstruction
except ImportError:
    AdmittedOrderInstruction = None

DECISION_TIME_ISO = "2026-08-09T15:00:00+00:00"
ECONOMIC_EXPIRY_ISO = "2026-08-10T15:00:00+00:00"
EVALUATED_AT = datetime(2026, 8, 9, 15, 1, 0, tzinfo=UTC)
EXPIRES_AT = datetime(2026, 8, 10, 14, 0, 0, tzinfo=UTC)


# ---------------------------------------------------------------------------
# Connection setup: real, fully migrated SQLite through Phase 8 execution v4.
# ---------------------------------------------------------------------------


def _fully_migrated_connection(tmp_path: Path, name: str = "handoff.sqlite3") -> sqlite3.Connection:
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


class _AlternatingBroker(BrokerInterface):
    """Toggles between flat and a real long holding on successive
    get_positions() reads -- BrokerEvidenceAdapter's double-read/retry must
    never observe two consecutive identical reads, so acquisition never
    stabilizes."""

    def __init__(self, evidence: dict) -> None:
        self._evidence = evidence
        self._toggle = False

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise NotImplementedError

    def get_account(self) -> AccountInfo:
        return _account_info()

    def get_positions(self) -> list[Position]:
        self._toggle = not self._toggle
        return [_long_position(self._evidence)] if self._toggle else []

    def submit_order(self, order: Order) -> Order:
        raise AssertionError

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def list_open_orders(self) -> list[Order]:
        return [_target_order(self._evidence)]

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError


class _HostileOrder(Order):
    """A subclass of Order -- the exact-runtime-type rule (`type(x) is
    Order`, never `isinstance(x, Order)`) must reject this everywhere
    caller-supplied or broker-open Order evidence is authenticated."""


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


_UNSET_PARENT_ENTRY_BROKER_ORDER_ID = object()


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
    oto_authorization_state: str = "CONVERTED",
    protective_stop_state: str = "ACTIVE",
    position_episode_state: str = "OPEN",
    envelope_action: str = "exit_long",
    target_status: str = "submitted",
    target_filled_quantity: float = 0.0,
    parent_entry_time_in_force: str = "day",
    # Task 5C2 authority corrections: a real FILLED parent entry order always
    # carries its own non-null, canonical broker_order_id (Phase 7 v5
    # reality) -- broker_order_id is historical provenance, never a handoff
    # recovery selector/economic input. The sentinel default (rather than a
    # literal `None`) lets negative tests still explicitly seed a genuinely
    # null/empty/whitespace/noncanonical value to prove those are rejected.
    parent_entry_broker_order_id: object = _UNSET_PARENT_ENTRY_BROKER_ORDER_ID,
    parent_entry_filled_avg_price: float | None = None,
    parent_entry_decision_time_iso: str | None = None,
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
    parent_entry_identity_time = (
        now_iso if parent_entry_decision_time_iso is None else parent_entry_decision_time_iso
    )
    parent_entry_filled_avg = (
        25.0 if parent_entry_filled_avg_price is None else parent_entry_filled_avg_price
    )
    resolved_parent_entry_broker_order_id = (
        f"broker-parent-{suffix}"
        if parent_entry_broker_order_id is _UNSET_PARENT_ENTRY_BROKER_ORDER_ID
        else parent_entry_broker_order_id
    )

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
            "VALUES (?, 1, ?, ?, ?, ?, '15Min', 'bar-1', '{}', 'hash', ?, ?, ?)",
            (
                exit_trigger_key,
                strategy_id,
                symbol,
                envelope_action,
                decision_time_iso,
                policy_hash,
                economic_expiry_iso,
                now_iso,
            ),
        )
        # The real BUY-side envelope backing the parent entry reservation's
        # own trigger_key -- the sole durable, authoritative source for the
        # parent entry order's canonical-identity decision time (never its
        # own created_at, and never reconstructible from it alone).
        conn.execute(
            "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
            "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
            "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
            "VALUES (?, 1, ?, ?, 'enter_long', ?, '15Min', 'bar-0', '{}', 'hash', ?, ?, ?)",
            (
                entry_trigger_key,
                strategy_id,
                symbol,
                parent_entry_identity_time,
                policy_hash,
                economic_expiry_iso,
                now_iso,
            ),
        )

        conn.execute(
            "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, "
            "opened_at, state, quantity_scale) VALUES (?, ?, ?, ?, ?, ?)",
            (episode_id, symbol, strategy_id, now_iso, position_episode_state, quantity_scale),
        )
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, limit_price, filled_quantity, "
            "filled_avg_price, broker_order_id, created_at) VALUES (?, ?, ?, ?, 'buy', ?, "
            "'limit', ?, 'filled', 25.0, ?, ?, ?, ?)",
            (
                entry_client_order_id,
                f"{strategy_id}|{symbol}|buy|{parent_entry_identity_time}",
                strategy_id,
                symbol,
                quantity_units,
                parent_entry_time_in_force,
                quantity_units,
                parent_entry_filled_avg,
                resolved_parent_entry_broker_order_id,
                now_iso,
            ),
        )
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, stop_price, limit_price, "
            "broker_order_id, filled_quantity, filled_avg_price, created_at) "
            "VALUES (?, ?, ?, ?, 'sell', ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)",
            (
                target_client_order_id,
                f"{strategy_id}|{symbol}|sell|{now_iso}",
                strategy_id,
                symbol,
                quantity_units,
                target_order_type,
                target_time_in_force,
                target_status,
                stop_price_scaled / (10**price_scale),
                None if limit_price_scaled is None else limit_price_scaled / (10**price_scale),
                target_broker_order_id,
                target_filled_quantity,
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
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)",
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
                quantity if oto_authorization_state == "CONVERTED" else 0,
                oto_authorization_state,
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
            "updated_at) VALUES (?, ?, ?, ?, 'oto_stop_attached', ?, ?, ?, ?, ?, ?, ?)",
            (
                protective_stop_id,
                episode_id,
                entry_reservation_id,
                protective_close_id,
                protective_stop_state,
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
        "contingent_authorization_id": contingent_authorization_id,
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


def _broker_open_target_order(evidence: dict, **overrides) -> Order:
    """The independently-acquired broker-open target -- built from
    _target_order() but overridable field-by-field, so tests can prove the
    store authenticates broker-open evidence's own order_type/
    time_in_force/filled_avg_price rather than merely trusting the local
    journal row it is supposed to describe (task-5c2-review-report.md
    Important 2)."""
    return _target_order(evidence).model_copy(update=overrides)


def _long_position(evidence: dict, *, quantity: float | None = None) -> Position:
    return Position(
        symbol=evidence["symbol"],
        quantity=evidence["quantity_units"] if quantity is None else quantity,
        avg_entry_price=25.0,
        current_price=25.0,
    )


def _broker_for(
    evidence: dict,
    *,
    extra_positions: tuple[Position, ...] = (),
    open_orders: tuple[Order, ...] | None = None,
) -> _FakeBroker:
    return _FakeBroker(
        positions=(_long_position(evidence), *extra_positions),
        open_orders=(_target_order(evidence),) if open_orders is None else open_orders,
    )


def _store(
    conn, broker: _FakeBroker | None = None, evidence: dict | None = None
) -> ProtectiveExitHandoffStore:
    if broker is None:
        broker = _broker_for(evidence) if evidence is not None else _FakeBroker()
    return ProtectiveExitHandoffStore(conn, broker)


def _prepare_kwargs(evidence: dict, **overrides) -> dict:
    defaults = dict(
        trigger_key=evidence["exit_trigger_key"],
        protective_close_reservation_id=evidence["protective_close_reservation_id"],
        target=_target_order(evidence),
        evaluated_at=EVALUATED_AT,
        expires_at=EXPIRES_AT,
    )
    defaults.update(overrides)
    return defaults


def _row_dict(conn, sql: str, params: tuple) -> dict:
    row = conn.execute(sql, params).fetchone()
    return dict(row) if row is not None else {}


def _snapshot_protection(conn, evidence: dict) -> dict[str, dict]:
    return {
        "protective_row": _row_dict(
            conn,
            "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
            (evidence["protective_close_reservation_id"],),
        ),
        "stop_row": _row_dict(
            conn,
            "SELECT * FROM protective_stops WHERE protective_stop_id = ?",
            (evidence["protective_stop_id"],),
        ),
        "target_row": _row_dict(
            conn,
            "SELECT * FROM orders WHERE client_order_id = ?",
            (evidence["target_client_order_id"],),
        ),
    }


def _assert_zero_new_mutation(conn, evidence: dict, before: dict[str, dict]) -> None:
    exit_count = conn.execute(
        "SELECT COUNT(*) FROM close_reservations WHERE trigger_key = ?",
        (evidence["exit_trigger_key"],),
    ).fetchone()[0]
    assert exit_count == 0, "a strategy-exit close reservation leaked out of a rolled-back call"
    handoff_count = conn.execute(
        "SELECT COUNT(*) FROM protective_exit_handoffs WHERE superseded_close_reservation_id = ?",
        (evidence["protective_close_reservation_id"],),
    ).fetchone()[0]
    assert handoff_count == 0, "a protective_exit_handoffs row leaked out of a rolled-back call"
    replacement_orders = conn.execute(
        "SELECT COUNT(*) FROM orders WHERE symbol = ? AND side = 'sell' AND order_type = 'market'",
        (evidence["symbol"],),
    ).fetchone()[0]
    assert (
        replacement_orders == 0
    ), "a replacement MARKET SELL order leaked out of a rolled-back call"
    after = _snapshot_protection(conn, evidence)
    assert after == before, "the old protective obligation was not left byte-for-byte unchanged"


# ---------------------------------------------------------------------------
# Positive-path symbol/order-shape matrix: all five committed
# config/settings.yaml symbols. Equities are DAY/STOP; BTC/USD is the sole
# GTC/STOP_LIMIT crypto case (Alpaca crypto has no plain STOP).
# ---------------------------------------------------------------------------

POSITIVE_CASES = [
    pytest.param("SPY", "spy_mean_reversion", "stop", "day", None, id="SPY-day-stop"),
    pytest.param("QQQ", "qqq_mean_reversion", "stop", "day", None, id="QQQ-day-stop"),
    pytest.param("GLD", "gld_mean_reversion", "stop", "day", None, id="GLD-day-stop"),
    pytest.param("USO", "uso_mean_reversion", "stop", "day", None, id="USO-day-stop"),
    pytest.param(
        "BTC/USD", "btc_mean_reversion", "stop_limit", "gtc", 1950, id="BTCUSD-gtc-stop-limit"
    ),
]


def _suffix_for(symbol: str, tag: str) -> str:
    return f"{tag}-{symbol.replace('/', '')}"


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

    def test_prepared_protective_exit_handoff_is_frozen_and_extra_forbid(self):
        record = ProtectiveExitHandoffRecord(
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
        replacement = AdmittedOrderInstruction(
            instruction_id="tb-replacement",
            parent_instruction_id=None,
            strategy_id="s",
            symbol="SPY",
            side=OrderSide.SELL,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.DAY,
            quantity=100.0,
            limit_price=None,
            stop_price=None,
            source_bar_end=datetime(2026, 8, 9, tzinfo=UTC),
        )
        prepared = PreparedProtectiveExitHandoff(record=record, replacement=replacement)
        assert type(prepared.replacement) is AdmittedOrderInstruction
        with pytest.raises(ValidationError):
            prepared.record = record
        with pytest.raises(ValidationError):
            PreparedProtectiveExitHandoff(
                record=record, replacement=replacement, unexpected_field=1
            )

    def test_get_returns_none_for_missing_handoff(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            store = _store(conn)
            assert store.get("peh-does-not-exist") is None
        finally:
            conn.close()

    def test_protective_exit_handoff_models_defines_no_local_instruction_dto(self):
        """task-5c2-review-report.md Important 1: the exact candidate
        introduced a second, field-equivalent `ReplacementOrderInstruction`
        class here instead of returning the real neutral
        AdmittedOrderInstruction. That class -- or any other
        instruction-shaped local DTO -- must never reappear."""
        import tradebot.execution.admission.protective_exit_handoff_models as mod

        source = inspect.getsource(mod)
        tree = ast.parse(source)
        class_names = {node.name for node in ast.walk(tree) if isinstance(node, ast.ClassDef)}
        instruction_like = {name for name in class_names if "Instruction" in name}
        assert instruction_like == set(), (
            f"unexpected local instruction-shaped DTO(s) in protective_exit_handoff_models: "
            f"{instruction_like}"
        )
        assert "AdmittedOrderInstruction" in source


# ---------------------------------------------------------------------------
# RED 2/3: exact PREPARED positive paths, all five committed symbols.
# ---------------------------------------------------------------------------


class TestPreparePositive:
    @pytest.mark.parametrize(
        ("symbol", "strategy_id", "order_type", "time_in_force", "limit_price_scaled"),
        POSITIVE_CASES,
    )
    def test_prepares_atomically_for_committed_symbol(
        self, tmp_path, symbol, strategy_id, order_type, time_in_force, limit_price_scaled
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix=_suffix_for(symbol, "pos"),
                strategy_id=strategy_id,
                symbol=symbol,
                target_order_type=order_type,
                target_time_in_force=time_in_force,
                limit_price_scaled=limit_price_scaled,
                parent_entry_time_in_force=time_in_force,
            )
            store = _store(conn, evidence=evidence)

            prepared = store.prepare(**_prepare_kwargs(evidence))

            assert isinstance(prepared, PreparedProtectiveExitHandoff)
            record = prepared.record
            assert record.state == "PREPARED"
            assert record.superseded_close_reservation_id == (
                evidence["protective_close_reservation_id"]
            )
            assert record.target_time_in_force == time_in_force
            assert record.target_order_type == order_type
            assert record.parent_entry_reservation_id == evidence["entry_reservation_id"]
            assert record.strategy_id == strategy_id
            assert record.symbol == symbol
            if limit_price_scaled is None:
                assert record.target_limit_price_scaled is None
            else:
                assert record.target_limit_price_scaled == limit_price_scaled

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
            assert replacement_order["filled_quantity"] == 0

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

            # The returned replacement is the exact neutral instruction type
            # -- never a local lookalike (Important 1).
            replacement = prepared.replacement
            assert type(replacement) is AdmittedOrderInstruction
            assert replacement.instruction_id == record.replacement_client_order_id
            assert replacement.parent_instruction_id is None
            assert replacement.side == OrderSide.SELL
            assert replacement.order_type == OrderType.MARKET
            assert replacement.time_in_force == TimeInForce(time_in_force)
            assert replacement.quantity == pytest.approx(evidence["quantity_units"])
            assert replacement.limit_price is None
            assert replacement.stop_price is None
            assert replacement.source_bar_end == datetime.fromisoformat(DECISION_TIME_ISO)

            fetched = store.get(record.handoff_id)
            assert fetched == record
        finally:
            conn.close()

    def test_replacement_instruction_is_accepted_by_the_real_handler_type_guard(self, tmp_path):
        """The neutral AdmittedOrderInstruction prepare() returns must pass
        SimulatedExecutionHandler.replace_protection()'s own exact-type
        guard (backtest/execution.py) -- proving Important 1 is actually
        fixed at the capital-sensitive admission/handler boundary, not just
        renamed. No OTO wiring is set up, so a downstream, unrelated
        ValueError is expected -- the point is that it is *not* the type
        guard's own "must be an AdmittedOrderInstruction" rejection."""
        from decimal import Decimal

        from tradebot.backtest.config import BacktestConfig
        from tradebot.backtest.costs import CommissionSchedule, CompositeCostModel
        from tradebot.backtest.execution import SimulatedExecutionHandler
        from tradebot.backtest.portfolio import PortfolioLedger

        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="handler-accept")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))

            ledger = PortfolioLedger(BacktestConfig(starting_cash=Decimal("1000000")))
            cost_model = CompositeCostModel(
                cost_models=(),
                commission_schedule=CommissionSchedule(
                    per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("0")
                ),
            )
            handler = SimulatedExecutionHandler(
                ledger,
                cost_model,
                lambda client_order_id: evidence["strategy_id"],
                {evidence["symbol"]: evidence["quantity_scale"]},
                {evidence["symbol"]: evidence["price_scale"]},
            )
            with pytest.raises(ValueError) as excinfo:
                handler.replace_protection(
                    target_client_order_id=evidence["target_client_order_id"],
                    replacement=prepared.replacement,
                )
            assert "must be an AdmittedOrderInstruction" not in str(excinfo.value)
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

            first = store.prepare(**_prepare_kwargs(evidence))

            before = conn.total_changes
            second = store.prepare(**_prepare_kwargs(evidence))
            after = conn.total_changes

            assert after == before
            assert second == first
            assert second.record.prepared_at == first.record.prepared_at
            assert second.record.content_hash == first.record.content_hash
        finally:
            conn.close()

    @pytest.mark.skipif(
        not hasattr(sqlite3.Connection, "set_update_hook"),
        reason="this Python's sqlite3 build has no Connection.set_update_hook",
    )
    def test_replay_is_select_only_under_update_hook(self, tmp_path):
        """Zero-DML is proven independently of conn.total_changes via
        sqlite3's own update hook -- a second, structurally different
        signal that no INSERT/UPDATE/DELETE occurs on replay."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="replay-hook")
            store = _store(conn, evidence=evidence)
            store.prepare(**_prepare_kwargs(evidence))

            observed_writes: list[tuple[int, str, str, int]] = []
            conn.set_update_hook(
                lambda op, db, table, rowid: observed_writes.append((op, db, table, rowid))
            )
            try:
                store.prepare(**_prepare_kwargs(evidence))
            finally:
                conn.set_update_hook(None)
            assert observed_writes == []
        finally:
            conn.close()

    def test_replay_with_changed_evaluated_at_conflicts(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="replay2")
            store = _store(conn, evidence=evidence)
            store.prepare(**_prepare_kwargs(evidence))
            with pytest.raises(ProtectiveExitHandoffReplayConflictError):
                store.prepare(
                    **_prepare_kwargs(evidence, evaluated_at=EVALUATED_AT + timedelta(minutes=5))
                )
        finally:
            conn.close()

    def test_replay_with_changed_expires_at_conflicts(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="replay3")
            store = _store(conn, evidence=evidence)
            store.prepare(**_prepare_kwargs(evidence))
            with pytest.raises(ProtectiveExitHandoffReplayConflictError):
                store.prepare(
                    **_prepare_kwargs(evidence, expires_at=EXPIRES_AT + timedelta(days=1))
                )
        finally:
            conn.close()

    def test_replay_does_not_depend_on_wall_clock(self, tmp_path, monkeypatch):
        """A replay must reproduce the originally persisted prepared_at
        exactly, even if "now" (however the implementation might read it)
        has moved on -- prepared_at is bound to evaluated_at, never a fresh
        wall-clock read, on both the first call and every replay."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="replay-clock")
            store = _store(conn, evidence=evidence)
            first = store.prepare(**_prepare_kwargs(evidence))

            monkeypatch.setattr(
                "tradebot.execution.admission.protective_exit_handoff_store.datetime",
                type(
                    "_FrozenDatetime",
                    (),
                    {"now": classmethod(lambda cls, tz=None: EVALUATED_AT + timedelta(days=365))},
                ),
                raising=False,
            )
            second = store.prepare(**_prepare_kwargs(evidence))
            assert second.record.prepared_at == first.record.prepared_at == EVALUATED_AT
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# RED 5: injected failures roll back every new row, at each of the four
# named points, leaving the old protection byte-for-byte unchanged.
# ---------------------------------------------------------------------------


@contextmanager
def _temp_trigger(conn: sqlite3.Connection, name: str, ddl_body: str) -> Iterator[None]:
    conn.execute(f"CREATE TEMP TRIGGER {name} {ddl_body}")
    try:
        yield
    finally:
        conn.execute(f"DROP TRIGGER IF EXISTS {name}")


def _seed_competing_close_reservation(
    conn: sqlite3.Connection, evidence: dict, *, suffix: str, quantity: int = 1
) -> None:
    """Fabricates one unrelated, already-CLAIMED strategy_exit close
    reservation (backed by a real pending_submit SELL order) against the
    same episode/symbol -- an ordinary competing SELL obligation the
    protective-exit supersession seam must never itself exclude, unlike the
    exact protective target it is proven to supersede. Uses the same
    trigger-suspend/restore raw-fabrication technique as _seed_baseline()."""
    trigger_rows = conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND tbl_name = "
        "'close_reservations'"
    ).fetchall()
    to_restore = [
        (row["name"], row["sql"])
        for row in trigger_rows
        if row["name"] != "trg_close_reservation_state_transition"
    ]
    for name, _ in to_restore:
        conn.execute(f'DROP TRIGGER "{name}"')
    other_trigger_key = f"trg-other-{suffix}"
    other_client_order_id = f"tb-other-{suffix}"
    other_reservation_id = f"cr-other-{suffix}"
    try:
        conn.execute("PRAGMA ignore_check_constraints = ON")
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES (?, ?, 'strategy_signal', ?)",
            (f"trgid-{other_trigger_key}", other_trigger_key, DECISION_TIME_ISO),
        )
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, filled_quantity, created_at) "
            "VALUES (?, ?, ?, ?, 'sell', ?, 'market', 'day', 'pending_submit', 0, ?)",
            (
                other_client_order_id,
                f"{evidence['strategy_id']}|{evidence['symbol']}|sell|{suffix}",
                evidence["strategy_id"],
                evidence["symbol"],
                quantity,
                DECISION_TIME_ISO,
            ),
        )
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, parent_entry_reservation_id, reservation_kind, "
            "strategy_id, symbol, quantity_scale, price_scale, requested_quantity, "
            "granted_quantity, remaining_quantity, state, claimed_client_order_id, "
            "claimed_at, created_at, expires_at) VALUES (?, ?, ?, ?, 'strategy_exit', ?, ?, "
            "?, ?, ?, ?, ?, 'CLAIMED', ?, ?, ?, '2026-08-11T00:00:00+00:00')",
            (
                other_reservation_id,
                other_trigger_key,
                evidence["position_episode_id"],
                evidence["entry_reservation_id"],
                evidence["strategy_id"],
                evidence["symbol"],
                evidence["quantity_scale"],
                evidence["price_scale"],
                quantity,
                quantity,
                quantity,
                other_client_order_id,
                _epoch_us(datetime.fromisoformat(DECISION_TIME_ISO)),
                DECISION_TIME_ISO,
            ),
        )
    finally:
        conn.execute("PRAGMA ignore_check_constraints = OFF")
        for name, sql in to_restore:
            conn.execute(sql)
    conn.commit()


def _mutate_immutable_field(
    conn: sqlite3.Connection,
    *,
    table: str,
    set_clause: str,
    where_clause: str,
    params: tuple,
    bypass_check_constraints: bool = False,
) -> None:
    """Corrupts an otherwise schema-immutable column -- the same
    drop-triggers/mutate/restore-verbatim fabrication technique
    _seed_baseline() itself uses -- so mismatch tests can fabricate a
    corrupt *relationship* between two rows without needing to reconstruct
    an entire seeded fixture from raw INSERTs by hand. `bypass_check_constraints`
    additionally suspends SQLite's own CHECK-constraint enforcement for the
    duration of the mutation -- the same PRAGMA ignore_check_constraints
    technique _seed_baseline() already uses for its own raw fabrication --
    for the narrow set of corruptions that would otherwise be rejected by
    the schema itself rather than reaching production code at all."""
    trigger_rows = conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND tbl_name = ?",
        (table,),
    ).fetchall()
    to_restore = [(row["name"], row["sql"]) for row in trigger_rows]
    for name, _ in to_restore:
        conn.execute(f'DROP TRIGGER "{name}"')
    original_foreign_keys = conn.execute("PRAGMA foreign_keys").fetchone()[0]
    conn.execute("PRAGMA foreign_keys = OFF")
    if bypass_check_constraints:
        conn.execute("PRAGMA ignore_check_constraints = ON")
    try:
        conn.execute(f"UPDATE {table} SET {set_clause} WHERE {where_clause}", params)
    finally:
        if bypass_check_constraints:
            conn.execute("PRAGMA ignore_check_constraints = OFF")
        conn.execute(f"PRAGMA foreign_keys = {'ON' if original_foreign_keys else 'OFF'}")
        for name, sql in to_restore:
            conn.execute(sql)
    conn.commit()


_FAIL_AFTER_RESERVATION_DDL = """
AFTER INSERT ON close_reservations
WHEN NEW.reservation_kind = 'strategy_exit'
BEGIN
    SELECT RAISE(ABORT, 'injected: failure after strategy-exit reservation creation');
END
"""

_FAIL_AFTER_ORDER_CLAIM_DDL = """
AFTER INSERT ON orders
WHEN NEW.side = 'sell' AND NEW.order_type = 'market' AND NEW.status = 'pending_submit'
BEGIN
    SELECT RAISE(ABORT, 'injected: failure after replacement order creation/claim');
END
"""

_FAIL_BEFORE_HANDOFF_INSERT_DDL = """
BEFORE INSERT ON protective_exit_handoffs
BEGIN
    SELECT RAISE(ABORT, 'injected: failure immediately before handoff insert');
END
"""

_FAIL_AFTER_HANDOFF_INSERT_DDL = """
AFTER INSERT ON protective_exit_handoffs
BEGIN
    SELECT RAISE(ABORT, 'injected: failure immediately after handoff insert attempted');
END
"""


class TestRollbackInjection:
    def test_insufficient_broker_quantity_never_opens_a_transaction_or_leaves_rows(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="rollback-flat")
            before = _snapshot_protection(conn, evidence)
            broker = _FakeBroker(positions=(), open_orders=(_target_order(evidence),))
            store = _store(conn, broker=broker)

            with pytest.raises(NoBrokerLongHoldingForCloseError):
                store.prepare(**_prepare_kwargs(evidence))

            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_target_evidence_mismatch_never_opens_a_transaction(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="rollback-target-mismatch")
            before = _snapshot_protection(conn, evidence)
            store = _store(conn, evidence=evidence)
            bad_target = _target_order(evidence).model_copy(update={"filled_quantity": 1.0})

            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.prepare(**_prepare_kwargs(evidence, target=bad_target))
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_failure_after_reservation_creation_rolls_back_everything(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="rollback-after-reservation")
            before = _snapshot_protection(conn, evidence)
            store = _store(conn, evidence=evidence)

            with _temp_trigger(conn, "trg_fail_after_reservation", _FAIL_AFTER_RESERVATION_DDL):
                with pytest.raises(sqlite3.DatabaseError):
                    store.prepare(**_prepare_kwargs(evidence))

            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_failure_after_order_creation_and_claim_rolls_back_everything(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="rollback-after-order")
            before = _snapshot_protection(conn, evidence)
            store = _store(conn, evidence=evidence)

            with _temp_trigger(conn, "trg_fail_after_order", _FAIL_AFTER_ORDER_CLAIM_DDL):
                with pytest.raises(sqlite3.DatabaseError):
                    store.prepare(**_prepare_kwargs(evidence))

            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_failure_immediately_before_handoff_insert_rolls_back_everything(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="rollback-before-handoff")
            before = _snapshot_protection(conn, evidence)
            store = _store(conn, evidence=evidence)

            with _temp_trigger(conn, "trg_fail_before_handoff", _FAIL_BEFORE_HANDOFF_INSERT_DDL):
                with pytest.raises(sqlite3.DatabaseError):
                    store.prepare(**_prepare_kwargs(evidence))

            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_failure_after_attempted_handoff_insert_rolls_back_everything(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="rollback-after-handoff")
            before = _snapshot_protection(conn, evidence)
            store = _store(conn, evidence=evidence)

            with _temp_trigger(conn, "trg_fail_after_handoff", _FAIL_AFTER_HANDOFF_INSERT_DDL):
                with pytest.raises(sqlite3.DatabaseError):
                    store.prepare(**_prepare_kwargs(evidence))

            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# task-5c2-review-report.md Important 2: broker-open target evidence must
# itself be authenticated (order_type, time_in_force, filled_avg_price at
# zero fill, duplicate, wrong-runtime-type) -- never merely trusted because
# a local journal row or handler-observed target agrees.
# ---------------------------------------------------------------------------


class TestBrokerTargetEvidenceAuthentication:
    def test_broker_order_type_contradicts_local_and_handler_target(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="broker-type-mismatch")
            before = _snapshot_protection(conn, evidence)
            broker_target = _broker_open_target_order(
                evidence, order_type=OrderType.MARKET, stop_price=None
            )
            store = _store(conn, broker=_broker_for(evidence, open_orders=(broker_target,)))

            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_broker_time_in_force_contradicts_local_and_handler_target(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="broker-tif-mismatch")
            before = _snapshot_protection(conn, evidence)
            broker_target = _broker_open_target_order(evidence, time_in_force=TimeInForce.GTC)
            store = _store(conn, broker=_broker_for(evidence, open_orders=(broker_target,)))

            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_broker_filled_avg_price_nonnull_at_zero_fill_contradicts(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="broker-avg-price-mismatch")
            before = _snapshot_protection(conn, evidence)
            broker_target = _broker_open_target_order(evidence, filled_avg_price=123.0)
            store = _store(conn, broker=_broker_for(evidence, open_orders=(broker_target,)))

            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_broker_target_missing_from_open_orders_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="broker-missing")
            before = _snapshot_protection(conn, evidence)
            store = _store(conn, broker=_broker_for(evidence, open_orders=()))

            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_broker_target_duplicated_in_open_orders_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="broker-duplicate")
            before = _snapshot_protection(conn, evidence)
            duplicate_orders = (_target_order(evidence), _target_order(evidence))
            store = _store(conn, broker=_broker_for(evidence, open_orders=duplicate_orders))

            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_broker_target_wrong_runtime_type_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="broker-hostile-subclass")
            before = _snapshot_protection(conn, evidence)
            hostile = _HostileOrder(**_target_order(evidence).model_dump())
            store = _store(conn, broker=_broker_for(evidence, open_orders=(hostile,)))

            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_caller_supplied_target_wrong_runtime_type_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="caller-hostile-subclass")
            before = _snapshot_protection(conn, evidence)
            store = _store(conn, evidence=evidence)
            hostile = _HostileOrder(**_target_order(evidence).model_dump())

            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.prepare(**_prepare_kwargs(evidence, target=hostile))
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_incoherent_broker_evidence_rejected_before_transaction(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="broker-incoherent")
            before = _snapshot_protection(conn, evidence)
            store = ProtectiveExitHandoffStore(conn, _AlternatingBroker(evidence))
            before_changes = conn.total_changes

            with pytest.raises(ProtectiveExitHandoffIncoherentBrokerEvidenceError):
                store.prepare(**_prepare_kwargs(evidence))

            assert conn.total_changes == before_changes
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# task-5c2-review-report.md Important 3: the underscore-private Phase 7C
# supersession seam must independently prove the exact SUBMITTED
# reservation, ACTIVE stop, CONVERTED OTO authorization/child, OPEN
# episode, parent, local target, and stabilized broker-live target itself
# -- never rely on ProtectiveExitHandoffStore's own prelude having already
# checked. A hostile direct call missing any proof must refuse and create
# nothing.
# ---------------------------------------------------------------------------


class TestDirectSeamAuthority:
    def _broker_evidence(self, evidence: dict, broker: _FakeBroker | None = None):
        broker = broker if broker is not None else _broker_for(evidence)
        return BrokerEvidenceAdapter(broker).acquire()

    def test_seam_refuses_when_protective_stop_is_not_active(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="seam-inactive-stop")
            conn.execute(
                "UPDATE protective_stops SET state = 'SUPERSEDED' WHERE protective_stop_id = ?",
                (evidence["protective_stop_id"],),
            )
            conn.commit()
            before = _snapshot_protection(conn, evidence)
            close_store = Phase7BCloseReservationStore(conn, _broker_for(evidence))
            broker_evidence = self._broker_evidence(evidence)

            with pytest.raises(Exception):
                _prepare_protective_exit_supersession_on_connection(
                    close_store,
                    conn,
                    trigger_key=evidence["exit_trigger_key"],
                    position_episode_id=evidence["position_episode_id"],
                    parent_entry_reservation_id=evidence["entry_reservation_id"],
                    strategy_id=evidence["strategy_id"],
                    symbol=evidence["symbol"],
                    quantity_scale=evidence["quantity_scale"],
                    price_scale=evidence["price_scale"],
                    granted_quantity=evidence["quantity"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                    broker_evidence=broker_evidence,
                )
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_seam_refuses_when_oto_authorization_is_not_converted(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn, suffix="seam-not-converted", oto_authorization_state="ACTIVE"
            )
            before = _snapshot_protection(conn, evidence)
            close_store = Phase7BCloseReservationStore(conn, _broker_for(evidence))
            broker_evidence = self._broker_evidence(evidence)

            with pytest.raises(Exception):
                _prepare_protective_exit_supersession_on_connection(
                    close_store,
                    conn,
                    trigger_key=evidence["exit_trigger_key"],
                    position_episode_id=evidence["position_episode_id"],
                    parent_entry_reservation_id=evidence["entry_reservation_id"],
                    strategy_id=evidence["strategy_id"],
                    symbol=evidence["symbol"],
                    quantity_scale=evidence["quantity_scale"],
                    price_scale=evidence["price_scale"],
                    granted_quantity=evidence["quantity"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                    broker_evidence=broker_evidence,
                )
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_seam_refuses_when_broker_open_target_is_absent(self, tmp_path):
        """The adversarial probe from task-5c2-review-report.md Important 3:
        coherent broker evidence carrying the full long position but *no*
        broker-open protective target. The old exact-candidate's seam
        returned a real CLAIMED reservation and pending order here
        (`DIRECT_SEAM_ACCEPTED`); the fixed seam must refuse and create
        nothing, exactly like ordinary symbol-wide closability would."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="seam-no-broker-target")
            before = _snapshot_protection(conn, evidence)
            broker = _broker_for(evidence, open_orders=())
            close_store = Phase7BCloseReservationStore(conn, broker)
            broker_evidence = self._broker_evidence(evidence, broker)

            with pytest.raises(Exception):
                _prepare_protective_exit_supersession_on_connection(
                    close_store,
                    conn,
                    trigger_key=evidence["exit_trigger_key"],
                    position_episode_id=evidence["position_episode_id"],
                    parent_entry_reservation_id=evidence["entry_reservation_id"],
                    strategy_id=evidence["strategy_id"],
                    symbol=evidence["symbol"],
                    quantity_scale=evidence["quantity_scale"],
                    price_scale=evidence["price_scale"],
                    granted_quantity=evidence["quantity"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                    broker_evidence=broker_evidence,
                )
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_seam_refuses_when_local_target_is_not_submitted_zero_fill(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="seam-local-filled",
                target_status="filled",
                target_filled_quantity=100.0,
            )
            before = _snapshot_protection(conn, evidence)
            close_store = Phase7BCloseReservationStore(conn, _broker_for(evidence))
            broker_evidence = self._broker_evidence(evidence)

            with pytest.raises(Exception):
                _prepare_protective_exit_supersession_on_connection(
                    close_store,
                    conn,
                    trigger_key=evidence["exit_trigger_key"],
                    position_episode_id=evidence["position_episode_id"],
                    parent_entry_reservation_id=evidence["entry_reservation_id"],
                    strategy_id=evidence["strategy_id"],
                    symbol=evidence["symbol"],
                    quantity_scale=evidence["quantity_scale"],
                    price_scale=evidence["price_scale"],
                    granted_quantity=evidence["quantity"],
                    protective_close_reservation_id=evidence["protective_close_reservation_id"],
                    evaluated_at=EVALUATED_AT,
                    expires_at=EXPIRES_AT,
                    broker_evidence=broker_evidence,
                )
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_seam_is_underscore_private(self):
        assert _prepare_protective_exit_supersession_on_connection.__name__.startswith("_")

    def test_seam_is_not_exported_from_admission_package(self):
        import tradebot.execution.admission as admission_pkg

        assert not hasattr(admission_pkg, "_prepare_protective_exit_supersession_on_connection")
        assert not hasattr(admission_pkg, "prepare_strategy_exit_supersession_on_connection")


# ---------------------------------------------------------------------------
# RED 6: exhaustive mismatch matrix.
# ---------------------------------------------------------------------------


class TestMismatchMatrix:
    # -- not-found / state ---------------------------------------------

    def test_missing_protective_close_reservation(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-notfound")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffNotFoundError):
                store.prepare(
                    **_prepare_kwargs(evidence, protective_close_reservation_id="cr-does-not-exist")
                )
        finally:
            conn.close()

    def test_non_submitted_protective_close_reservation_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-claimed", protective_close_state="CLAIMED")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_inactive_protective_stop_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-inactive-stop")
            conn.execute(
                "UPDATE protective_stops SET state = 'SUPERSEDED' WHERE protective_stop_id = ?",
                (evidence["protective_stop_id"],),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_non_converted_oto_authorization_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn, suffix="miss-oto-not-converted", oto_authorization_state="ACTIVE"
            )
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_closed_episode_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-closed-episode")
            conn.execute(
                "UPDATE position_episodes SET state = 'CLOSED' WHERE position_episode_id = ?",
                (evidence["position_episode_id"],),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_target_already_filled_locally_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="miss-target-filled",
                target_status="filled",
                target_filled_quantity=100.0,
            )
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.prepare(**_prepare_kwargs(evidence, target=_target_order(evidence)))
        finally:
            conn.close()

    def test_target_already_canceled_locally_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-target-canceled", target_status="canceled")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.prepare(**_prepare_kwargs(evidence, target=_target_order(evidence)))
        finally:
            conn.close()

    def test_target_partially_filled_locally_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="miss-target-partial",
                target_status="partially_filled",
                target_filled_quantity=1.0,
            )
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.prepare(**_prepare_kwargs(evidence, target=_target_order(evidence)))
        finally:
            conn.close()

    # -- expiry / envelope ------------------------------------------------

    def test_stale_expiry_argument_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-stale-expiry-arg")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.prepare(**_prepare_kwargs(evidence, expires_at=EVALUATED_AT))
        finally:
            conn.close()

    def test_evaluated_at_after_expires_at_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-evaluated-after-expires")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.prepare(
                    **_prepare_kwargs(
                        evidence,
                        evaluated_at=EXPIRES_AT,
                        expires_at=EXPIRES_AT - timedelta(hours=1),
                    )
                )
        finally:
            conn.close()

    def test_stale_protective_close_reservation_expiry_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-stale-reservation")
            conn.execute(
                "UPDATE close_reservations SET expires_at = ? WHERE close_reservation_id = ?",
                ("2026-08-09T15:00:30+00:00", evidence["protective_close_reservation_id"]),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(CloseReservationExpiredError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_stale_envelope_economic_expiry_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-stale-envelope")
            conn.execute(
                "UPDATE trigger_signal_envelopes SET economic_expiry_at = ? WHERE trigger_key = ?",
                ("2026-08-09T15:00:30+00:00", evidence["exit_trigger_key"]),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(EnvelopeEconomicallyExpiredError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_wrong_action_envelope_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn, suffix="miss-wrong-action", envelope_action="enter_long"
            )
            store = _store(conn, evidence=evidence)
            with pytest.raises(CloseReservationSignalActionMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    # -- relationship mismatches (durable row vs durable row) -------------

    def test_episode_strategy_mismatch_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-episode-strategy")
            _mutate_immutable_field(
                conn,
                table="position_episodes",
                set_clause="strategy_id = 'someone_else'",
                where_clause="position_episode_id = ?",
                params=(evidence["position_episode_id"],),
            )
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_episode_symbol_mismatch_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-episode-symbol")
            _mutate_immutable_field(
                conn,
                table="position_episodes",
                set_clause="symbol = 'QQQ'",
                where_clause="position_episode_id = ?",
                params=(evidence["position_episode_id"],),
            )
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_episode_quantity_scale_mismatch_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-episode-scale")
            conn.execute(
                "UPDATE position_episodes SET quantity_scale = 4 WHERE position_episode_id = ?",
                (evidence["position_episode_id"],),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_protective_stop_price_scale_mismatch_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-price-scale")
            conn.execute(
                "UPDATE protective_stops SET price_scale = 4 WHERE protective_stop_id = ?",
                (evidence["protective_stop_id"],),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_protective_stop_covered_quantity_under_target_quantity_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-qty-under")
            conn.execute(
                "UPDATE protective_stops SET covered_quantity = covered_quantity - 1 "
                "WHERE protective_stop_id = ?",
                (evidence["protective_stop_id"],),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_protective_stop_covered_quantity_over_target_quantity_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-qty-over")
            conn.execute(
                "UPDATE protective_stops SET covered_quantity = covered_quantity + 1 "
                "WHERE protective_stop_id = ?",
                (evidence["protective_stop_id"],),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_protective_stop_price_mismatch_against_target_order_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-stop-price")
            conn.execute(
                "UPDATE protective_stops SET stop_price = stop_price + 100 "
                "WHERE protective_stop_id = ?",
                (evidence["protective_stop_id"],),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_expected_child_order_type_mismatch_against_target_order_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="miss-order-type",
                symbol="BTC/USD",
                strategy_id="btc_mean_reversion",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                limit_price_scaled=1950,
            )
            conn.execute(
                "UPDATE oto_expected_children SET order_type = 'stop' "
                "WHERE expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                (evidence["protective_close_reservation_id"],),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_config_authenticated_time_in_force_mismatch_for_equity_rejected(self, tmp_path):
        """SPY is an equity (config/settings.yaml market_type=equity ->
        expected day); a target already persisted with gtc must be
        rejected even though every Phase 7 row otherwise agrees with
        itself."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-tif-equity", target_time_in_force="gtc")
            store = _store(conn, evidence=evidence)
            with pytest.raises(Exception):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_config_authenticated_time_in_force_mismatch_for_crypto_rejected(self, tmp_path):
        """BTC/USD is crypto (expected gtc); a target already persisted
        with day must be rejected."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="miss-tif-crypto",
                symbol="BTC/USD",
                strategy_id="btc_mean_reversion",
                target_time_in_force="day",
            )
            store = _store(conn, evidence=evidence)
            with pytest.raises(Exception):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_target_identity_mismatch_between_reservation_and_oto_child_rejected(self, tmp_path):
        """Breaks the OTO chain link itself (the resolved child no longer
        names the claimed target) rather than the reservation's own claimed
        identity -- close_reservations.claimed_client_order_id is schema-
        bound to equal expected_client_order_id (v528 CHECK), so the only
        way to fabricate a genuine target-identity disagreement is on the
        oto_children side of that same identity chain."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-target-identity")
            _mutate_immutable_field(
                conn,
                table="oto_children",
                set_clause="child_client_order_id = 'tb-wrong-id'",
                where_clause="child_client_order_id = ?",
                params=(evidence["target_client_order_id"],),
            )
            store = _store(conn, evidence=evidence)
            with pytest.raises(Exception):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    # -- caller-mutated handler-observed target ---------------------------

    @pytest.mark.parametrize(
        "overrides",
        [
            {"quantity": 101.0},
            {"symbol": "QQQ"},
            {"side": OrderSide.BUY},
            {"stop_price": 999.0},
            {"broker_order_id": "not-the-real-broker-order-id"},
            {"order_type": OrderType.MARKET, "stop_price": None},
            {"time_in_force": TimeInForce.GTC},
        ],
        ids=[
            "quantity",
            "symbol",
            "side",
            "stop_price",
            "broker_order_id",
            "order_type",
            "time_in_force",
        ],
    )
    def test_caller_mutated_target_field_rejected(self, tmp_path, overrides):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix=f"miss-mutated-{'-'.join(overrides)}")
            before = _snapshot_protection(conn, evidence)
            store = _store(conn, evidence=evidence)
            bad_target = _target_order(evidence).model_copy(update=overrides)

            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.prepare(**_prepare_kwargs(evidence, target=bad_target))
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_caller_supplied_target_with_unknown_client_order_id_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-unknown-target-id")
            before = _snapshot_protection(conn, evidence)
            store = _store(conn, evidence=evidence)
            bad_target = _target_order(evidence).model_copy(
                update={"client_order_id": "tb-does-not-exist"}
            )
            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.prepare(**_prepare_kwargs(evidence, target=bad_target))
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_wrong_runtime_type_for_target_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-target-type")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.prepare(**_prepare_kwargs(evidence, target="not-an-order"))
        finally:
            conn.close()

    def test_naive_evaluated_at_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-naive-evaluated")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.prepare(
                    **_prepare_kwargs(evidence, evaluated_at=datetime(2026, 8, 9, 15, 1, 0))
                )
        finally:
            conn.close()

    def test_naive_expires_at_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-naive-expires")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.prepare(
                    **_prepare_kwargs(evidence, expires_at=datetime(2026, 8, 10, 14, 0, 0))
                )
        finally:
            conn.close()

    def test_non_utc_evaluated_at_rejected(self, tmp_path):
        from datetime import timezone

        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-non-utc-evaluated")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.prepare(
                    **_prepare_kwargs(
                        evidence,
                        evaluated_at=datetime(
                            2026, 8, 9, 11, 1, 0, tzinfo=timezone(timedelta(hours=-4))
                        ),
                    )
                )
        finally:
            conn.close()

    def test_wrong_runtime_type_for_trigger_key_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-trigger-key-type")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.prepare(**_prepare_kwargs(evidence, trigger_key=12345))
        finally:
            conn.close()

    def test_wrong_runtime_type_for_protective_close_reservation_id_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-close-id-type")
            store = _store(conn, evidence=evidence)
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.prepare(**_prepare_kwargs(evidence, protective_close_reservation_id=12345))
        finally:
            conn.close()

    # -- broker portfolio evidence ------------------------------------------

    def test_flat_broker_position_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-flat-position")
            broker = _FakeBroker(positions=(), open_orders=(_target_order(evidence),))
            store = _store(conn, broker=broker)
            with pytest.raises(NoBrokerLongHoldingForCloseError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_short_broker_position_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-short-position")
            broker = _FakeBroker(
                positions=(_long_position(evidence, quantity=-50.0),),
                open_orders=(_target_order(evidence),),
            )
            store = _store(conn, broker=broker)
            with pytest.raises(NoBrokerLongHoldingForCloseError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()

    def test_overcommitted_broker_position_rejected(self, tmp_path):
        """A second, unrelated competing SELL obligation against the same
        episode/symbol, sized so that -- once the protective target's own
        exposure is legitimately excluded by the authenticated seam -- the
        broker's long quantity still cannot support both obligations."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-overcommitted")
            _seed_competing_close_reservation(conn, evidence, suffix="overcommitted", quantity=1)

            store = _store(conn, evidence=evidence)
            with pytest.raises(InsufficientClosableQuantityError):
                store.prepare(**_prepare_kwargs(evidence))
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# RED 7: architecture — no handler invocation, no cancel/submit composition,
# no public/general exclusion API, unchanged public Phase 7C method
# signatures.
# ---------------------------------------------------------------------------


class TestArchitecture:
    def test_store_never_imports_broker_submission_surface(self):
        import tradebot.execution.admission.protective_exit_handoff_store as mod

        source = inspect.getsource(mod)
        assert "submit_order" not in source
        assert "cancel_order" not in source

    def test_store_never_references_execution_handler_surface(self):
        import tradebot.execution.admission.protective_exit_handoff_store as mod

        modules = set()
        tree = ast.parse(inspect.getsource(mod))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                modules.add(node.module)
        assert "tradebot.execution.handler" not in modules
        assert "tradebot.backtest" not in modules
        assert not any(m.startswith("tradebot.backtest.") for m in modules)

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

    def test_no_public_exclusion_bypass_on_protective_exit_handoff_store(self):
        import tradebot.execution.admission.protective_exit_handoff_store as mod

        public_methods = [
            name
            for name, _ in inspect.getmembers(
                mod.ProtectiveExitHandoffStore, predicate=inspect.isfunction
            )
            if not name.startswith("_")
        ]
        for name in public_methods:
            sig = inspect.signature(getattr(mod.ProtectiveExitHandoffStore, name))
            for param_name in sig.parameters:
                assert "exclude" not in param_name.lower()
                assert "bypass" not in param_name.lower()
                assert "callback" not in param_name.lower()

    def test_store_composes_the_private_seam_rather_than_reimplementing_it(self):
        """ProtectiveExitHandoffStore must delegate to the one narrow,
        underscore-private seam phase7b_close_reservation_store.py owns --
        never re-derive its own parallel supersession-exclusion logic."""
        import tradebot.execution.admission.protective_exit_handoff_store as mod

        source = inspect.getsource(mod)
        assert "_prepare_protective_exit_supersession_on_connection" in source
        assert "extra_exclude_client_order_ids" not in source

    def test_no_cancel_then_submit_composition_anywhere_in_protective_exit_handoff_store(self):
        import tradebot.execution.admission.protective_exit_handoff_store as mod

        source = inspect.getsource(mod)
        assert "cancel" not in source.lower()


# ---------------------------------------------------------------------------
# task-5c2-review-report.md Important 1 (final RED stage): the private
# `_prepare_protective_exit_supersession_on_connection` seam's own broker
# authentication (`_authenticate_protective_supersession_evidence`) must
# independently prove exact broker-open target *economics* -- quantity,
# order_type, time_in_force, stop_price, limit_price, filled_avg_price --
# not merely symbol/side/status/zero-fill/broker id. A direct hostile call
# supplying otherwise-coherent broker evidence that disagrees with the
# durable local target row on any one of these fields must refuse before
# any INSERT/UPDATE/DELETE, exactly like the coarse mismatches this class's
# sibling `TestDirectSeamAuthority` already covers.
# ---------------------------------------------------------------------------


class TestSeamExactBrokerEconomicsAuthority:
    def _invoke_seam(self, close_store, conn, evidence, broker_evidence):
        return _prepare_protective_exit_supersession_on_connection(
            close_store,
            conn,
            trigger_key=evidence["exit_trigger_key"],
            position_episode_id=evidence["position_episode_id"],
            parent_entry_reservation_id=evidence["entry_reservation_id"],
            strategy_id=evidence["strategy_id"],
            symbol=evidence["symbol"],
            quantity_scale=evidence["quantity_scale"],
            price_scale=evidence["price_scale"],
            granted_quantity=evidence["quantity"],
            protective_close_reservation_id=evidence["protective_close_reservation_id"],
            evaluated_at=EVALUATED_AT,
            expires_at=EXPIRES_AT,
            broker_evidence=broker_evidence,
        )

    def test_seam_rejects_broker_quantity_mismatch(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="seam-econ-quantity")
            before = _snapshot_protection(conn, evidence)
            broker_target = _broker_open_target_order(evidence, quantity=1.0)
            broker = _broker_for(evidence, open_orders=(broker_target,))
            close_store = Phase7BCloseReservationStore(conn, broker)
            broker_evidence = BrokerEvidenceAdapter(broker).acquire()

            with pytest.raises(ProtectiveSupersessionEvidenceError):
                self._invoke_seam(close_store, conn, evidence, broker_evidence)
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_seam_rejects_broker_order_type_mismatch(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="seam-econ-order-type")
            before = _snapshot_protection(conn, evidence)
            broker_target = _broker_open_target_order(
                evidence, order_type=OrderType.MARKET, stop_price=None
            )
            broker = _broker_for(evidence, open_orders=(broker_target,))
            close_store = Phase7BCloseReservationStore(conn, broker)
            broker_evidence = BrokerEvidenceAdapter(broker).acquire()

            with pytest.raises(ProtectiveSupersessionEvidenceError):
                self._invoke_seam(close_store, conn, evidence, broker_evidence)
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_seam_rejects_broker_time_in_force_mismatch(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="seam-econ-tif")
            before = _snapshot_protection(conn, evidence)
            broker_target = _broker_open_target_order(evidence, time_in_force=TimeInForce.GTC)
            broker = _broker_for(evidence, open_orders=(broker_target,))
            close_store = Phase7BCloseReservationStore(conn, broker)
            broker_evidence = BrokerEvidenceAdapter(broker).acquire()

            with pytest.raises(ProtectiveSupersessionEvidenceError):
                self._invoke_seam(close_store, conn, evidence, broker_evidence)
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_seam_rejects_broker_stop_price_mismatch(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="seam-econ-stop-price")
            before = _snapshot_protection(conn, evidence)
            broker_target = _broker_open_target_order(evidence, stop_price=21.00)
            broker = _broker_for(evidence, open_orders=(broker_target,))
            close_store = Phase7BCloseReservationStore(conn, broker)
            broker_evidence = BrokerEvidenceAdapter(broker).acquire()

            with pytest.raises(ProtectiveSupersessionEvidenceError):
                self._invoke_seam(close_store, conn, evidence, broker_evidence)
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_seam_rejects_broker_limit_price_mismatch(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="seam-econ-limit-price",
                target_order_type="stop_limit",
                limit_price_scaled=1950,
            )
            before = _snapshot_protection(conn, evidence)
            broker_target = _broker_open_target_order(evidence, limit_price=18.00)
            broker = _broker_for(evidence, open_orders=(broker_target,))
            close_store = Phase7BCloseReservationStore(conn, broker)
            broker_evidence = BrokerEvidenceAdapter(broker).acquire()

            with pytest.raises(ProtectiveSupersessionEvidenceError):
                self._invoke_seam(close_store, conn, evidence, broker_evidence)
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_seam_rejects_broker_filled_avg_price_mismatch(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="seam-econ-filled-avg-price")
            before = _snapshot_protection(conn, evidence)
            broker_target = _broker_open_target_order(evidence, filled_avg_price=123.0)
            broker = _broker_for(evidence, open_orders=(broker_target,))
            close_store = Phase7BCloseReservationStore(conn, broker)
            broker_evidence = BrokerEvidenceAdapter(broker).acquire()

            with pytest.raises(ProtectiveSupersessionEvidenceError):
                self._invoke_seam(close_store, conn, evidence, broker_evidence)
            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# task-5c2-review-report.md Important 2 (final RED stage): `prepare()` must
# verify the approved v4 schema authority chain (`verify_v4_schema_
# authority`) before any row change, and `get()` must recompute the
# canonical JSON/hash and verify the complete referenced relationship graph
# rather than trusting the persisted `canonical_json`/`content_hash`/
# projection columns or an unauthenticated relationship row.
# ---------------------------------------------------------------------------


class TestV4SchemaAndCanonicalAuthority:
    def test_prepare_rejects_when_a_sealed_v4_owned_trigger_is_dropped(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="v4-authority-trigger-dropped")
            before = _snapshot_protection(conn, evidence)
            conn.execute("DROP TRIGGER trg_protective_exit_handoffs_outcome_transition")
            conn.commit()
            store = _store(conn, evidence=evidence)

            with pytest.raises(Phase8ExecutionSchemaDriftError):
                store.prepare(**_prepare_kwargs(evidence))

            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_prepare_rejects_when_a_sealed_v4_owned_trigger_has_drifted(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="v4-authority-trigger-drifted")
            before = _snapshot_protection(conn, evidence)
            conn.execute("DROP TRIGGER trg_protective_exit_handoffs_immutable_delete")
            conn.execute(
                "CREATE TRIGGER trg_protective_exit_handoffs_immutable_delete "
                "BEFORE DELETE ON protective_exit_handoffs "
                "BEGIN SELECT RAISE(ABORT, 'drifted trigger body'); END"
            )
            conn.commit()
            store = _store(conn, evidence=evidence)

            with pytest.raises(Phase8ExecutionSchemaDriftError):
                store.prepare(**_prepare_kwargs(evidence))

            _assert_zero_new_mutation(conn, evidence, before)
        finally:
            conn.close()

    def test_get_rejects_forged_canonical_json_and_content_hash(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="v4-get-forged-canonical")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            handoff_id = prepared.record.handoff_id

            _mutate_immutable_field(
                conn,
                table="protective_exit_handoffs",
                set_clause="canonical_json = '{}', content_hash = ?",
                where_clause="handoff_id = ?",
                params=("0" * 64, handoff_id),
            )

            with pytest.raises(ProtectiveExitHandoffError):
                store.get(handoff_id)
        finally:
            conn.close()

    def test_get_rejects_forged_content_hash_alone(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="v4-get-forged-hash-only")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            handoff_id = prepared.record.handoff_id

            _mutate_immutable_field(
                conn,
                table="protective_exit_handoffs",
                set_clause="content_hash = ?",
                where_clause="handoff_id = ?",
                params=("0" * 64, handoff_id),
            )

            with pytest.raises(ProtectiveExitHandoffError):
                store.get(handoff_id)
        finally:
            conn.close()

    def test_get_rejects_forged_projection_field_with_stale_canonical_hash(self, tmp_path):
        """A tampered `target_stop_price_scaled` projection column, with the
        row's own `canonical_json`/`content_hash` left at their original
        (now stale) values -- proves `get()` must recompute the canonical
        payload from the row's live projected fields, never merely trust
        that a stored `canonical_json`/`content_hash` pair is internally
        self-consistent."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="v4-get-forged-projection")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            handoff_id = prepared.record.handoff_id

            _mutate_immutable_field(
                conn,
                table="protective_exit_handoffs",
                set_clause="target_stop_price_scaled = target_stop_price_scaled + 100",
                where_clause="handoff_id = ?",
                params=(handoff_id,),
            )

            with pytest.raises(ProtectiveExitHandoffError):
                store.get(handoff_id)
        finally:
            conn.close()

    def test_get_rejects_when_referenced_protective_stop_row_has_drifted(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="v4-get-drifted-relationship")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            handoff_id = prepared.record.handoff_id

            _mutate_immutable_field(
                conn,
                table="protective_stops",
                set_clause="stop_price = stop_price + 100",
                where_clause="protective_stop_id = ?",
                params=(evidence["protective_stop_id"],),
            )

            with pytest.raises(ProtectiveExitHandoffError):
                store.get(handoff_id)
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# RED 5: get() must authenticate the *complete* durable relationship graph
# it read at prepare() time -- not merely the referenced protective stop's
# price/scale and its own canonical self-consistency
# (task-5c2-review-report.md Important, task-5c2-get-graph-red-brief.md).
# Every scenario below independently mutates one referenced row/field --
# using the same drop-triggers/mutate/restore-verbatim technique
# `_mutate_immutable_field` already uses elsewhere -- *after* a real
# `prepare()` has durably persisted the handoff, then proves `get()` still
# returns the now-untrustworthy record instead of raising.
# ---------------------------------------------------------------------------

_GRAPH_DRIFT_SCENARIOS = [
    # -- target order (orders, via target_client_order_id) ----------------
    (
        "target-quantity",
        "orders",
        "client_order_id",
        "target_client_order_id",
        "quantity = quantity + 1",
    ),
    (
        "target-order-type",
        "orders",
        "client_order_id",
        "target_client_order_id",
        "order_type = 'stop_limit', limit_price = 1.0",
    ),
    (
        "target-time-in-force",
        "orders",
        "client_order_id",
        "target_client_order_id",
        "time_in_force = 'gtc'",
    ),
    (
        "target-stop-price",
        "orders",
        "client_order_id",
        "target_client_order_id",
        "stop_price = stop_price + 1",
    ),
    ("target-status", "orders", "client_order_id", "target_client_order_id", "status = 'filled'"),
    (
        "target-filled-quantity",
        "orders",
        "client_order_id",
        "target_client_order_id",
        "filled_quantity = 1.0",
    ),
    (
        "target-filled-avg-price",
        "orders",
        "client_order_id",
        "target_client_order_id",
        "filled_avg_price = 25.5",
    ),
    (
        "target-broker-order-id",
        "orders",
        "client_order_id",
        "target_client_order_id",
        "broker_order_id = 'broker-forged'",
    ),
    (
        "target-strategy",
        "orders",
        "client_order_id",
        "target_client_order_id",
        "strategy_id = 'someone_else'",
    ),
    ("target-symbol", "orders", "client_order_id", "target_client_order_id", "symbol = 'QQQ'"),
    ("target-side", "orders", "client_order_id", "target_client_order_id", "side = 'buy'"),
    # -- replacement order (orders, via replacement_client_order_id) ------
    (
        "replacement-quantity",
        "orders",
        "client_order_id",
        "replacement_client_order_id",
        "quantity = 1.0",
    ),
    (
        "replacement-strategy",
        "orders",
        "client_order_id",
        "replacement_client_order_id",
        "strategy_id = 'someone_else'",
    ),
    (
        "replacement-symbol",
        "orders",
        "client_order_id",
        "replacement_client_order_id",
        "symbol = 'QQQ'",
    ),
    (
        "replacement-side",
        "orders",
        "client_order_id",
        "replacement_client_order_id",
        "side = 'buy'",
    ),
    (
        "replacement-order-type",
        "orders",
        "client_order_id",
        "replacement_client_order_id",
        "order_type = 'limit'",
    ),
    (
        "replacement-time-in-force",
        "orders",
        "client_order_id",
        "replacement_client_order_id",
        "time_in_force = 'gtc'",
    ),
    (
        "replacement-status",
        "orders",
        "client_order_id",
        "replacement_client_order_id",
        "status = 'filled'",
    ),
    (
        "replacement-broker-order-id",
        "orders",
        "client_order_id",
        "replacement_client_order_id",
        "broker_order_id = 'broker-forged'",
    ),
    # -- strategy-exit close reservation ----------------------------------
    (
        "exit-strategy",
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "strategy_id = 'someone_else'",
    ),
    (
        "exit-symbol",
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "symbol = 'QQQ'",
    ),
    (
        "exit-kind",
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "reservation_kind = 'daily_loss_liquidation'",
    ),
    (
        "exit-episode",
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "position_episode_id = 'pe-forged'",
    ),
    (
        "exit-parent",
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "parent_entry_reservation_id = 'er-forged'",
    ),
    (
        "exit-supersedes",
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "supersedes_close_reservation_id = 'cr-forged'",
    ),
    (
        "exit-quantity-scale",
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "quantity_scale = 4",
    ),
    (
        "exit-price-scale",
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "price_scale = 4",
    ),
    (
        "exit-claimed-client-order-id",
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "claimed_client_order_id = 'tb-replacement-forged', "
        "expected_client_order_id = 'tb-replacement-forged'",
    ),
    (
        "exit-state",
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "state = 'RELEASED'",
    ),
    # -- superseded protective close reservation --------------------------
    (
        "superseded-strategy",
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "strategy_id = 'someone_else'",
    ),
    (
        "superseded-symbol",
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "symbol = 'QQQ'",
    ),
    (
        "superseded-state",
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "state = 'RELEASED'",
    ),
    (
        "superseded-episode",
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "position_episode_id = 'pe-forged'",
    ),
    (
        "superseded-parent",
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "parent_entry_reservation_id = 'er-forged'",
    ),
    (
        "superseded-quantity-scale",
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "quantity_scale = 4",
    ),
    (
        "superseded-price-scale",
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "price_scale = 4",
    ),
    (
        "superseded-claimed-client-order-id",
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "claimed_client_order_id = 'tb-target-forged', "
        "expected_client_order_id = 'tb-target-forged'",
    ),
    # -- protective stop (beyond the existing stop_price coverage) --------
    (
        "stop-episode",
        "protective_stops",
        "protective_stop_id",
        "protective_stop_id",
        "position_episode_id = 'pe-forged'",
    ),
    (
        "stop-parent",
        "protective_stops",
        "protective_stop_id",
        "protective_stop_id",
        "parent_entry_reservation_id = 'er-forged'",
    ),
    (
        "stop-close-reservation",
        "protective_stops",
        "protective_stop_id",
        "protective_stop_id",
        "close_reservation_id = 'cr-forged'",
    ),
    (
        "stop-covered-quantity",
        "protective_stops",
        "protective_stop_id",
        "protective_stop_id",
        "covered_quantity = covered_quantity + 1",
    ),
    (
        "stop-state",
        "protective_stops",
        "protective_stop_id",
        "protective_stop_id",
        "state = 'SUPERSEDED'",
    ),
    # protective_stops.quantity_scale/price_scale/stop_price/limit_price are
    # already authenticated by _verify_handoff_row_integrity() against this
    # row's own immutable target-order snapshot -- not included here since
    # they are not part of the missing-coverage gap this suite proves.
    # -- OPEN episode -------------------------------------------------------
    (
        "episode-strategy",
        "position_episodes",
        "position_episode_id",
        "position_episode_id",
        "strategy_id = 'someone_else'",
    ),
    (
        "episode-symbol",
        "position_episodes",
        "position_episode_id",
        "position_episode_id",
        "symbol = 'QQQ'",
    ),
    (
        "episode-quantity-scale",
        "position_episodes",
        "position_episode_id",
        "position_episode_id",
        "quantity_scale = 4",
    ),
    (
        "episode-state",
        "position_episodes",
        "position_episode_id",
        "position_episode_id",
        "state = 'CLOSED'",
    ),
    # -- parent entry reservation -------------------------------------------
    (
        "parent-reservation-strategy",
        "entry_reservations",
        "entry_reservation_id",
        "entry_reservation_id",
        "strategy_id = 'someone_else'",
    ),
    (
        "parent-reservation-symbol",
        "entry_reservations",
        "entry_reservation_id",
        "entry_reservation_id",
        "symbol = 'QQQ'",
    ),
    (
        "parent-reservation-quantity-scale",
        "entry_reservations",
        "entry_reservation_id",
        "entry_reservation_id",
        "quantity_scale = 4",
    ),
    (
        "parent-reservation-state",
        "entry_reservations",
        "entry_reservation_id",
        "entry_reservation_id",
        "state = 'RESERVED', claimed_client_order_id = NULL, claimed_at = NULL",
    ),
    (
        "parent-reservation-price-scale",
        "entry_reservations",
        "entry_reservation_id",
        "entry_reservation_id",
        "price_scale = 4",
    ),
    (
        "parent-reservation-original-quantity",
        "entry_reservations",
        "entry_reservation_id",
        "entry_reservation_id",
        "original_quantity = original_quantity + 1, remaining_quantity = remaining_quantity + 1",
    ),
    (
        "parent-reservation-filled-quantity",
        "entry_reservations",
        "entry_reservation_id",
        "entry_reservation_id",
        "filled_quantity = filled_quantity - 1, remaining_quantity = remaining_quantity + 1",
    ),
    (
        "parent-reservation-released-quantity",
        "entry_reservations",
        "entry_reservation_id",
        "entry_reservation_id",
        "filled_quantity = filled_quantity - 1, released_quantity = released_quantity + 1",
    ),
    # -- parent entry order (orders, via parent_entry_client_order_id) ----
    (
        "parent-order-strategy",
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "strategy_id = 'someone_else'",
    ),
    (
        "parent-order-symbol",
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "symbol = 'QQQ'",
    ),
    (
        "parent-order-side",
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "side = 'sell'",
    ),
    (
        "parent-order-status",
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "status = 'canceled'",
    ),
    (
        "parent-order-quantity",
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "quantity = quantity + 1",
    ),
    (
        "parent-order-identity",
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "canonical_identity = 'forged-parent-identity'",
    ),
    (
        "parent-order-type",
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "order_type = 'market'",
    ),
    (
        "parent-order-time-in-force",
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "time_in_force = 'gtc'",
    ),
    (
        "parent-order-limit-price",
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "limit_price = limit_price + 100",
    ),
    (
        "parent-order-stop-price",
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "stop_price = 999",
    ),
    (
        "parent-order-filled-avg-price",
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "filled_avg_price = filled_avg_price + 5",
    ),
    # parent-order-broker-order-id is deliberately absent: Independent High
    # architecture ruling (task-5c2-authority-corrections-red-brief.md #1)
    # -- the parent entry order's broker_order_id is historical provenance,
    # never a handoff recovery selector/economic input, so one canonical
    # non-null value drifting to another canonical non-null value after
    # PREPARED must never itself be treated as a rejectable relationship
    # mismatch. See TestParentBrokerOrderIdAuthority for the real coverage
    # this replaces: a realistic canonical non-null parent broker_order_id
    # is accepted, and null/empty/whitespace/noncanonical values reject.
    # -- converted OTO authorization ----------------------------------------
    (
        "oto-authorization-state",
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "state = 'TERMINAL'",
    ),
    (
        "oto-authorization-strategy",
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "strategy_id = 'someone_else'",
    ),
    (
        "oto-authorization-symbol",
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "symbol = 'QQQ'",
    ),
    (
        "oto-authorization-quantity-scale",
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "quantity_scale = 4",
    ),
    (
        "oto-authorization-parent-order",
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "parent_client_order_id = 'tb-entry-forged'",
    ),
    (
        "oto-authorization-authorized-quantity",
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "authorized_quantity = authorized_quantity + 1",
    ),
    (
        "oto-authorization-activated-quantity",
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "activated_quantity = activated_quantity - 1, converted_quantity = converted_quantity - 1",
    ),
    (
        "oto-authorization-released-quantity",
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "activated_quantity = activated_quantity - 1, released_quantity = released_quantity + 1, "
        "converted_quantity = converted_quantity - 1",
    ),
    (
        "oto-authorization-converted-quantity",
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "converted_quantity = converted_quantity - 1",
    ),
]


class TestGetReferencedGraphAuthority:
    """`get()` replayed later against an already-durable `PREPARED` handoff
    must authenticate the entire referenced relationship graph it read at
    `prepare()` time, not just the protective stop's price/scale and its
    own canonical self-consistency -- because a caller can call `get()` at
    any later point, long after `prepare()`'s own referenced-row checks ran
    exactly once (task-5c2-review-report.md Important). Every scenario is
    an independent, real-SQLite, exact v4-schema-authority-preserving
    mutation of one referenced row/field made strictly *after* a real
    `prepare()` durably persisted the handoff -- proving `get()` currently
    still returns the now-untrustworthy record instead of raising."""

    @staticmethod
    def _seed_and_prepare(conn, suffix):
        evidence = _seed_baseline(conn, suffix=suffix)
        store = _store(conn, evidence=evidence)
        prepared = store.prepare(**_prepare_kwargs(evidence))
        return evidence, store, prepared

    @staticmethod
    def _ids(evidence, prepared):
        return {
            "target_client_order_id": evidence["target_client_order_id"],
            "replacement_client_order_id": prepared.record.replacement_client_order_id,
            "strategy_exit_close_reservation_id": (
                prepared.record.strategy_exit_close_reservation_id
            ),
            "protective_close_reservation_id": evidence["protective_close_reservation_id"],
            "protective_stop_id": evidence["protective_stop_id"],
            "position_episode_id": evidence["position_episode_id"],
            "entry_reservation_id": evidence["entry_reservation_id"],
            "parent_entry_client_order_id": evidence["parent_entry_client_order_id"],
            "contingent_authorization_id": evidence["contingent_authorization_id"],
        }

    @pytest.mark.parametrize(
        "case_id, table, pk_column, id_key, set_clause",
        _GRAPH_DRIFT_SCENARIOS,
        ids=[case[0] for case in _GRAPH_DRIFT_SCENARIOS],
    )
    def test_get_rejects_referenced_row_drift(
        self, tmp_path, case_id, table, pk_column, id_key, set_clause
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(conn, f"get-graph-{case_id}")
            ids = self._ids(evidence, prepared)
            _mutate_immutable_field(
                conn,
                table=table,
                set_clause=set_clause,
                where_clause=f"{pk_column} = ?",
                params=(ids[id_key],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    # -- converted OTO child (oto_expected_children / oto_children) -------

    def test_get_rejects_when_oto_child_identity_link_has_drifted(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(conn, "get-graph-oto-child-identity")
            _mutate_immutable_field(
                conn,
                table="oto_children",
                set_clause="child_client_order_id = 'tb-target-forged'",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_when_oto_expected_child_authorization_link_has_drifted(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, "get-graph-oto-expected-authorization"
            )
            _mutate_immutable_field(
                conn,
                table="oto_expected_children",
                set_clause="contingent_authorization_id = 'cpa-forged'",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_when_oto_expected_child_order_type_has_drifted(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, "get-graph-oto-expected-order-type"
            )
            _mutate_immutable_field(
                conn,
                table="oto_expected_children",
                set_clause="order_type = 'stop_limit'",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_when_oto_expected_child_parent_link_has_drifted(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, "get-graph-oto-expected-parent-link"
            )
            _mutate_immutable_field(
                conn,
                table="oto_expected_children",
                set_clause="parent_client_order_id = 'tb-entry-forged'",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_when_oto_expected_child_symbol_has_drifted(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, "get-graph-oto-expected-symbol"
            )
            _mutate_immutable_field(
                conn,
                table="oto_expected_children",
                set_clause="symbol = 'QQQ'",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_when_oto_expected_child_max_quantity_has_drifted(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, "get-graph-oto-expected-max-quantity"
            )
            _mutate_immutable_field(
                conn,
                table="oto_expected_children",
                set_clause="max_quantity = max_quantity + 1",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_when_oto_expected_child_quantity_scale_has_drifted(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, "get-graph-oto-expected-quantity-scale"
            )
            _mutate_immutable_field(
                conn,
                table="oto_expected_children",
                set_clause="quantity_scale = 4",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_when_oto_expected_child_stop_price_has_drifted(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, "get-graph-oto-expected-stop-price"
            )
            _mutate_immutable_field(
                conn,
                table="oto_expected_children",
                set_clause="stop_price = stop_price + 100",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_when_oto_expected_child_price_scale_has_drifted(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, "get-graph-oto-expected-price-scale"
            )
            _mutate_immutable_field(
                conn,
                table="oto_expected_children",
                set_clause="price_scale = 4",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    # -- task-5c2-inferable-graph-red-brief.md's four exact High
    # reproductions: each independently proves one currently-unauthenticated
    # inferable field, using the same real-SQLite drop-triggers/mutate/
    # restore-verbatim technique as every other scenario in this class, and
    # must raise a typed ProtectiveExitHandoffError with zero DML. ------

    def test_high_repro_forged_parent_reservation_episode(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, "high-repro-parent-reservation-episode"
            )
            _mutate_immutable_field(
                conn,
                table="entry_reservations",
                set_clause="position_episode_id = 'pe-forged'",
                where_clause="entry_reservation_id = ?",
                params=(evidence["entry_reservation_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_high_repro_parent_order_filled_quantity_one(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, "high-repro-parent-order-filled-quantity"
            )
            _mutate_immutable_field(
                conn,
                table="orders",
                set_clause="filled_quantity = 1",
                where_clause="client_order_id = ?",
                params=(evidence["parent_entry_client_order_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_high_repro_forged_authorization_episode(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, "high-repro-authorization-episode"
            )
            _mutate_immutable_field(
                conn,
                table="contingent_protective_authorizations",
                set_clause="position_episode_id = 'pe-forged'",
                where_clause="contingent_authorization_id = ?",
                params=(evidence["contingent_authorization_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_high_repro_oto_expected_child_time_in_force_gtc(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(conn, "high-repro-child-tif-gtc")
            _mutate_immutable_field(
                conn,
                table="oto_expected_children",
                set_clause="time_in_force = 'gtc'",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# task-5c2-real-evidence-red-brief.md finding 1: get() must accept realistic,
# internally consistent parent-entry evidence -- never hardcoded synthetic
# fixture assumptions about the *parent entry order*'s own broker_order_id,
# fill economics, canonical-identity decision time, or per-symbol
# time_in_force. Each positive control below is a real prepare()+get() round
# trip on the production path with exactly one such realistic deviation from
# the synthetic baseline fixture, and must succeed.
# ---------------------------------------------------------------------------


class TestGetRealisticParentEvidence:
    def test_accepts_non_null_parent_broker_order_id(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="realistic-parent-broker-order-id",
                parent_entry_broker_order_id="broker-parent-realistic-1",
            )
            store = _store(conn, evidence=evidence)

            prepared = store.prepare(**_prepare_kwargs(evidence))
            fetched = store.get(prepared.record.handoff_id)

            assert fetched == prepared.record
        finally:
            conn.close()

    def test_accepts_price_improvement_between_filled_avg_price_and_limit_price(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="realistic-parent-price-improvement",
                parent_entry_filled_avg_price=24.87,
            )
            store = _store(conn, evidence=evidence)

            prepared = store.prepare(**_prepare_kwargs(evidence))
            fetched = store.get(prepared.record.handoff_id)

            assert fetched == prepared.record
        finally:
            conn.close()

    def test_accepts_canonical_identity_decision_time_distinct_from_created_at(self, tmp_path):
        """A real parent entry order's own `created_at` (when the local
        journal row was written, e.g. after broker acknowledgement) need not
        equal the strategy decision time its `canonical_identity` durably
        encodes -- get() must never assume the two are reconstructible from
        one another."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="realistic-parent-decision-time",
                parent_entry_decision_time_iso="2026-08-09T14:57:12+00:00",
            )
            store = _store(conn, evidence=evidence)

            prepared = store.prepare(**_prepare_kwargs(evidence))
            fetched = store.get(prepared.record.handoff_id)

            assert fetched == prepared.record
        finally:
            conn.close()

    def test_accepts_btc_usd_gtc_parent(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="realistic-parent-btcusd-gtc",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                limit_price_scaled=1950,
                parent_entry_time_in_force="gtc",
            )
            store = _store(conn, evidence=evidence)

            prepared = store.prepare(**_prepare_kwargs(evidence))
            fetched = store.get(prepared.record.handoff_id)

            assert fetched == prepared.record
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# task-5c2-authority-corrections-red-brief.md #1: the parent entry order's
# own broker_order_id is historical provenance, not a handoff recovery
# selector/economic input -- but a real FILLED parent order still always
# carries its own non-null, canonical (printable, non-space ASCII)
# broker_order_id. This replaces the obsolete _GRAPH_DRIFT_SCENARIOS
# "parent-order-broker-order-id" case, which wrongly required one canonical
# non-null value drifting to another after PREPARED to be detected.
# ---------------------------------------------------------------------------


class TestParentBrokerOrderIdAuthority:
    @pytest.mark.parametrize(
        "invalid_parent_broker_order_id",
        [None, "", "   ", "broker parent 1"],
        ids=["null", "empty", "whitespace", "noncanonical-embedded-space"],
    )
    def test_rejects_invalid_parent_broker_order_id(self, tmp_path, invalid_parent_broker_order_id):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="parent-broker-id-invalid",
                parent_entry_broker_order_id=invalid_parent_broker_order_id,
            )
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# task-5c2-authority-corrections-red-brief.md #2: the parent entry order's
# own canonical_identity decision time must exactly equal the parent entry
# reservation's trigger_key -> trigger_signal_envelopes.decision_time -- the
# sole durable, authoritative source -- never merely a value self-consistent
# with the parent order's own created_at. An earlier-but-canonical
# coordinated forgery of both fields together must still reject.
# `parent_entry_broker_order_id=None` below isolates this attack from
# TestParentBrokerOrderIdAuthority's own separate coverage.
# ---------------------------------------------------------------------------


class TestParentCanonicalIdentityAuthority:
    def test_rejects_coordinated_earlier_but_canonical_identity_time(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="parent-identity-coordinated-earlier",
                parent_entry_broker_order_id=None,
            )
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))

            earlier_iso = "2026-08-09T14:45:00+00:00"
            forged_identity = f"{evidence['strategy_id']}|{evidence['symbol']}|buy|{earlier_iso}"
            _mutate_immutable_field(
                conn,
                table="orders",
                set_clause="created_at = ?, canonical_identity = ?",
                where_clause="client_order_id = ?",
                params=(earlier_iso, forged_identity, evidence["parent_entry_client_order_id"]),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# task-5c2-authority-corrections-red-brief.md #3: the parent entry order's
# own time_in_force must agree with the expected protective child's
# time_in_force, the handoff's own persisted target_time_in_force, and
# config/settings.yaml's resolved time_in_force for the symbol -- one single
# authoritative chain, never a hardcoded 'day' assumption. BTC/USD's
# config-resolved time_in_force is GTC; a BTC/USD parent must never be
# blessed at DAY. Both cases seed a canonical non-null parent broker order
# id so they fail on the DAY/GTC time-in-force chain specifically, never on
# TestParentBrokerOrderIdAuthority's own separate coverage.
# ---------------------------------------------------------------------------


class TestParentTimeInForceAuthority:
    def test_rejects_btc_usd_parent_day_time_in_force_inconsistent_with_gtc_chain(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="tif-btc-parent-day-blessed",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                limit_price_scaled=1950,
                parent_entry_broker_order_id="broker-parent-btcusd-day-blessed",
                # Deliberately left at the "day" default: target, expected
                # child, and config all genuinely resolve to GTC for
                # BTC/USD, but the parent stays DAY -- an inconsistent
                # chain that must never be blessed.
            )
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_rejects_post_prepare_corruption_of_btc_usd_parent_time_in_force_to_day(self, tmp_path):
        """A BTC/USD handoff genuinely PREPARED with a correct GTC parent,
        later corrupted so the parent's time_in_force reads DAY -- proving
        get() must authenticate the parent's time_in_force against the real
        config-resolved chain on every replay, not merely against a
        hardcoded 'day' literal that a DAY corruption would otherwise
        satisfy."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="tif-btc-parent-day-corrupted",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                limit_price_scaled=1950,
                parent_entry_time_in_force="gtc",
                parent_entry_broker_order_id="broker-parent-btcusd-day-corrupted",
            )
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))

            _mutate_immutable_field(
                conn,
                table="orders",
                set_clause="time_in_force = 'day'",
                where_clause="client_order_id = ?",
                params=(evidence["parent_entry_client_order_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# task-5c2-authority-corrections-red-brief.md #4: the parent entry order's
# own filled_avg_price must remain a real fill price -- positive, finite,
# and no greater than its own BUY limit_price (valid price improvement,
# already proven accepted by
# TestGetRealisticParentEvidence.test_accepts_price_improvement_between_
# filled_avg_price_and_limit_price). Zero, negative, NaN, and infinite
# values are never a real fill and must reject.
# ---------------------------------------------------------------------------


class TestParentFillPriceAuthority:
    @pytest.mark.parametrize(
        "invalid_filled_avg_price",
        [0.0, -1.0, float("nan"), float("inf"), float("-inf")],
        ids=["zero", "negative", "nan", "positive-infinity", "negative-infinity"],
    )
    def test_rejects_non_finite_or_non_positive_parent_fill_price(
        self, tmp_path, invalid_filled_avg_price
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="parent-fill-price-invalid",
                parent_entry_broker_order_id=None,
                parent_entry_filled_avg_price=invalid_filled_avg_price,
            )
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# task-5c2-real-evidence-red-brief.md finding 2: get() must reject collusive
# graph corruption that preserves each mutated row's own local arithmetic
# while contradicting the durably persisted handoff snapshot -- not merely
# each row's internal self-consistency (which the existing checks in
# _verify_referenced_graph_authority already enforce). Every scenario is a
# real prepare() followed by a real-SQLite mutation of durable rows *after*
# the handoff already exists, then proves get() still returns the
# now-untrustworthy record instead of raising, making zero DML.
# ---------------------------------------------------------------------------


class TestGetRejectsCollusiveGraphCorruption:
    def test_rejects_parent_reservation_quantity_reduced_together(self, tmp_path):
        """original_quantity and filled_quantity are both reduced by the
        same delta, so the reservation stays internally 'cleanly FILLED'
        (filled_quantity == original_quantity, remaining/released still 0)
        -- but now silently contradicts the quantity this handoff's own
        durable snapshot was actually granted against."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="collusion-parent-reservation-quantity")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))

            _mutate_immutable_field(
                conn,
                table="entry_reservations",
                set_clause="original_quantity = original_quantity - 1, "
                "filled_quantity = filled_quantity - 1",
                where_clause="entry_reservation_id = ?",
                params=(evidence["entry_reservation_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_rejects_oto_authorization_quantities_reduced_together(self, tmp_path):
        """authorized_quantity, activated_quantity, and converted_quantity
        are all reduced by the same delta, so the authorization stays
        internally 'cleanly CONVERTED' (authorized == activated + released,
        released == 0, activated == converted) -- but now silently
        contradicts the quantity this handoff's own durable snapshot was
        actually granted against."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="collusion-oto-authorization-quantity")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))

            _mutate_immutable_field(
                conn,
                table="contingent_protective_authorizations",
                set_clause="authorized_quantity = authorized_quantity - 1, "
                "activated_quantity = activated_quantity - 1, "
                "converted_quantity = converted_quantity - 1",
                where_clause="contingent_authorization_id = ?",
                params=(evidence["contingent_authorization_id"],),
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_rejects_expected_child_side_buy_under_check_bypass(self, tmp_path):
        """oto_expected_children.side carries its own schema CHECK (side =
        'sell') -- deliberately bypassed here (the same PRAGMA
        ignore_check_constraints technique _seed_baseline() itself uses) to
        prove get() authenticates the expected protective child's side on
        its own merits, never merely trusting that the schema would have
        already rejected the corruption."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="collusion-expected-child-side-buy")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))

            _mutate_immutable_field(
                conn,
                table="oto_expected_children",
                set_clause="side = 'buy'",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
                bypass_check_constraints=True,
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()
