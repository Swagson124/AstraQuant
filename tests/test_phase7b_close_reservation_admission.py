"""Phase 7C — Close-Reservation and Protective-Stop Lifecycle.

Tests for `phase7b_close_reservation_store.Phase7BCloseReservationStore`, the
production close-reservation creator/admitter/releaser for both the ordinary
strategy_exit path and the safety-authorized protective_stop path (PROJECT.md
§16, Phase 7C).

No production writer of `position_episodes`, `trigger_integrity_holds`,
`hold_safety_authorizations`, or `safety_consumption_evidence` exists yet
anywhere in this repository (position-episode opening is deferred, per Slice
3's own precedent; hold/authorization/evidence creation is future
risk-evaluation-attempt-lifecycle work, per this module's own docstring) — so
all four are seeded directly, exactly mirroring the schema shapes the
Phase 7B preflight suite (`tests/preflight/phase7b/test_phase7b_v528_full_
integration.py`) already proves are real and reachable. `triggers` and
`trigger_signal_envelopes` are also seeded directly (mirroring Slice 3's own
`_seed_envelope`), isolating close-reservation-lifecycle behavior from Slice
4's signal-intake canonicalization, which has its own dedicated suite.
"""

from __future__ import annotations

import decimal
import hashlib
import subprocess
import sys
import textwrap
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.models import (
    AccountInfo,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    SignalAction,
    TimeInForce,
)
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.phase7b_close_reservation_models import (
    AmbiguousEmergencyExitKindError,
    CloseReservationBasisMismatchError,
    CloseReservationBlockedByHoldError,
    CloseReservationExpiredError,
    CloseReservationKindMismatchError,
    CloseReservationNotFoundError,
    CloseReservationReleaseConflictError,
    CloseReservationSignalActionMismatchError,
    ConsumptionEvidenceNotEligibleError,
    ConsumptionEvidenceNotFoundError,
    EnvelopeEconomicallyExpiredError,
    EnvelopeMismatchError,
    EnvelopeNotFoundError,
    IdentityConflictError,
    IncoherentBrokerEvidenceError,
    InsufficientClosableQuantityError,
    InvalidCloseReservationStateError,
    InvalidReservationQuantityError,
    NoBrokerLongHoldingForCloseError,
    NoClosableQuantityForPendingEntryPartialCloseError,
    OrderSpecificationInvalidError,
    OrderSpecificationMismatchError,
    OrderSpecificationRequiredError,
    ParentEntryEnvelopeActionMismatchError,
    ParentEntryOrderNotFoundError,
    ParentEntryReservationEpisodeNotLinkedError,
    ParentEntryReservationMismatchError,
    ParentEntryReservationNotEligibleError,
    ParentEntryReservationNotFoundError,
    ParentFillFullyReservedError,
    ParentOrderEvidenceInvalidError,
    PositionEpisodeMismatchError,
    PositionEpisodeNotFoundError,
    PositionEpisodeNotOpenError,
    ReleaseReasonNotPermittedError,
    ReservationPersistenceInvariantError,
    SafetyAuthorizationExpiredAtEvaluationError,
    SafetyAuthorizationNotEligibleError,
    SafetyAuthorizationNotFoundError,
    SellOrderExposureEvidenceInvalidError,
    UnsupportedOrderTypeForMarketError,
    ZeroFillError,
)
from tradebot.execution.admission.phase7b_close_reservation_store import (
    Phase7BCloseReservationStore,
    _live_sell_order_exposure_scaled,
    _parent_fill_and_available_scaled,
)
from tradebot.execution.admission.phase7b_entry_reservation_store import (
    Phase7BEntryReservationStore,
)
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema, new_id, now_epoch_us
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.idempotency import generate_client_order_id

STRATEGY_ID = "spy_mean_reversion"
SYMBOL = "SPY"
DECISION_TIME = datetime(2026, 7, 20, 14, 30, 0, tzinfo=UTC)
EXPIRES_AT = datetime(2026, 7, 21, 14, 30, 0, tzinfo=UTC)
EVALUATED_AT = DECISION_TIME + timedelta(minutes=1)

SAFETY_EXPIRES_AT = datetime.now(UTC) + timedelta(days=1)


def _safety_evaluated_at() -> datetime:
    """The safety-authorized fixture's consumption evidence is always
    seeded anchored to the real wall-clock now_epoch_us() at the moment
    each test seeds it (mirroring how a real safety_consumption_evidence
    row would be computed shortly before use) — never at module-import
    time, which could otherwise be arbitrarily earlier than a fixture's own
    seed time and spuriously fail the computed_at freshness check. Callers
    invoke this immediately before admitting, after seeding evidence."""
    return datetime.now(UTC)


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


def _long_position(symbol: str = SYMBOL, quantity: float = 1_000.0) -> Position:
    return Position(symbol=symbol, quantity=quantity, avg_entry_price=100.0, current_price=100.0)


def _sell_order(
    client_order_id: str,
    *,
    symbol: str = SYMBOL,
    quantity: float = 100.0,
    filled_quantity: float = 0.0,
    status: OrderStatus = OrderStatus.SUBMITTED,
) -> Order:
    return Order(
        client_order_id=client_order_id,
        symbol=symbol,
        side=OrderSide.SELL,
        quantity=quantity,
        filled_quantity=filled_quantity,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        status=status,
        broker_order_id=f"broker-{client_order_id}",
    )


class _FakeBroker(BrokerInterface):
    """CRITICAL 1's mandatory `BrokerInterface` dependency, faked for
    tests: every read (both within one `BrokerEvidenceAdapter.acquire()`
    call and across separate calls) returns whatever `self.account`/
    `self.positions`/`self.open_orders` currently hold, so a test can mutate
    those attributes directly between store calls to simulate a changed
    broker read. Because both reads inside one `acquire()` always observe
    identical current state, `BrokerEvidenceAdapter` always stabilizes on
    its first attempt (`is_coherent=True`, `retry_count=1`) -- this fixture
    is not exercising `BrokerEvidenceAdapter`'s own retry algorithm, which
    `tests/test_broker_evidence_adapter.py` already covers directly."""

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
        raise AssertionError("Phase7BCloseReservationStore must never submit orders itself")

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError("Phase7BCloseReservationStore must never cancel orders itself")

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def list_open_orders(self) -> list[Order]:
        return list(self.open_orders)

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError


class _SpyBroker(_FakeBroker):
    """Records every `BrokerInterface` call it receives, in order, onto a
    caller-supplied shared `events` list -- used together with
    `conn.set_trace_callback` (which records every SQL statement the
    caller-owned connection actually executes, in order, onto the same
    list) to prove CRITICAL 1's own acquisition-ordering contract: the
    broker read must complete before the caller-owned SQLite transaction
    (`BEGIN IMMEDIATE`) ever opens."""

    def __init__(self, events: list[str], **kwargs) -> None:
        super().__init__(**kwargs)
        self._events = events

    def get_account(self) -> AccountInfo:
        self._events.append("broker:get_account")
        return super().get_account()

    def get_positions(self) -> list[Position]:
        self._events.append("broker:get_positions")
        return super().get_positions()

    def list_open_orders(self) -> list[Order]:
        self._events.append("broker:list_open_orders")
        return super().list_open_orders()


class _AlternatingBroker(BrokerInterface):
    """A broker whose position reads never stabilize: each successive
    `get_positions()` call returns the next entry from a caller-supplied
    sequence. Mirrors `tests/test_broker_evidence_adapter.py`'s own
    `_FakeBroker` readings convention (one logical reading consumed per
    `get_account()` call, `get_positions()`/`list_open_orders()` read the
    same current entry) so `BrokerEvidenceAdapter.acquire()`'s real bounded
    double-read/retry algorithm runs unmodified against it -- this is not a
    shortcut around that algorithm, it is a deliberately unstable input to
    it, proving the *caller* (`Phase7BCloseReservationStore`) fails closed
    on the genuine `is_coherent=False` result the adapter already produces
    correctly."""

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

    def submit_order(self, order: Order) -> Order:
        raise AssertionError("Phase7BCloseReservationStore must never submit orders itself")

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError("Phase7BCloseReservationStore must never cancel orders itself")

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def list_open_orders(self) -> list[Order]:
        return list(self._current[2])

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError


def _flat_then_long_alternating_broker(symbol: str = SYMBOL) -> _AlternatingBroker:
    """Six readings for `DEFAULT_MAX_SNAPSHOT_RETRIES=3` attempts x 2 reads
    each, alternating flat/100-share on every single read so every attempt
    is unstable and retries are exhausted -- `is_coherent=False`, ending on
    the final (6th) reading's own 100-share holding, the exact "ending at
    100" probe shape."""
    account = _account_info()
    flat = (account, (), ())
    long_100 = (account, (_long_position(symbol, quantity=100.0),), ())
    return _AlternatingBroker([flat, long_100, flat, long_100, flat, long_100])


def _broker(*, positions: tuple = (), open_orders: tuple = ()) -> _FakeBroker:
    return _FakeBroker(positions=positions, open_orders=open_orders)


def _ample_broker(symbol: str = SYMBOL) -> _FakeBroker:
    """100_000_000 scaled at quantity_scale=6 is 100.0 shares — the fixed
    granted_quantity every fixture in this module uses — so a 1_000-share
    long position is always comfortably sufficient."""
    return _broker(positions=(_long_position(symbol),))


def _store(
    conn, broker: _FakeBroker | None = None, *, config_dir: Path | None = None
) -> Phase7BCloseReservationStore:
    kwargs = {} if config_dir is None else {"config_dir": config_dir}
    return Phase7BCloseReservationStore(
        conn, broker if broker is not None else _ample_broker(), **kwargs
    )


def _migrated_db(tmp_path: Path, name: str = "journal.sqlite3") -> Path:
    db_path = tmp_path / name
    conn = open_connection(db_path)
    try:
        init_schema(conn)
        migrate_phase7b_schema(conn)
    finally:
        conn.close()
    return db_path


def _seed_envelope(
    db_path: Path,
    *,
    trigger_key: str,
    strategy_id: str = STRATEGY_ID,
    symbol: str = SYMBOL,
    decision_time_text: str | None = None,
    action: str = SignalAction.EXIT_LONG.value,
) -> None:
    if decision_time_text is None:
        decision_time_text = DECISION_TIME.isoformat()
    conn = open_connection(db_path)
    try:
        now = datetime.now(UTC).isoformat()
        conn.execute(
            "INSERT OR IGNORE INTO triggers "
            "(trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES (?, ?, 'strategy_signal', ?)",
            (f"trg-id-{trigger_key}", trigger_key, now),
        )
        policy_hash = new_id("pol")
        conn.execute(
            "INSERT INTO risk_policy_snapshots "
            "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
            "first_recorded_at) VALUES (?, 1, '{}', 1, ?)",
            (policy_hash, now),
        )
        conn.execute(
            "INSERT INTO trigger_signal_envelopes "
            "(trigger_key, schema_version, strategy_id, symbol, action, decision_time, "
            "timeframe, source_bar_identity, payload_json, payload_hash, policy_hash, "
            "economic_expiry_at, recorded_at) "
            "VALUES (?, 1, ?, ?, ?, ?, '15Min', 'bar-1', '{}', 'hash', ?, ?, ?) "
            "ON CONFLICT(trigger_key) DO UPDATE SET "
            "strategy_id = excluded.strategy_id, symbol = excluded.symbol, "
            "action = excluded.action, decision_time = excluded.decision_time, "
            "policy_hash = excluded.policy_hash, recorded_at = excluded.recorded_at",
            (
                trigger_key,
                strategy_id,
                symbol,
                action,
                decision_time_text,
                policy_hash,
                (datetime.now(UTC) + timedelta(days=1)).isoformat(),
                now,
            ),
        )
        conn.commit()
    finally:
        conn.close()


def _create_position_episode(
    db_path: Path,
    *,
    position_episode_id: str,
    strategy_id: str = STRATEGY_ID,
    symbol: str = SYMBOL,
    state: str = "OPEN",
    opened_at: datetime = datetime(2026, 7, 1, tzinfo=UTC),
) -> None:
    conn = open_connection(db_path)
    conn.execute(
        "INSERT INTO position_episodes "
        "(position_episode_id, symbol, strategy_id, opened_at, state, quantity_scale) "
        "VALUES (?, ?, ?, ?, ?, 6)",
        (position_episode_id, symbol, strategy_id, opened_at.isoformat(), state),
    )
    conn.commit()
    conn.close()


def _seed_journal_order(
    db_path: Path,
    *,
    client_order_id: str,
    symbol: str = SYMBOL,
    strategy_id: str = STRATEGY_ID,
    side: str = "sell",
    quantity: float = 100.0,
    filled_quantity: float = 0.0,
    order_type: str = "market",
    time_in_force: str = "day",
    status: str = "submitted",
) -> None:
    """Inserts directly into the shared `orders` table (journal.py's own
    DDL, reused by the admission schema — see `execution.admission.schema.
    init_schema`'s docstring) through the same physical SQLite file
    `list_orders_using_connection` reads. Simulates a journal-only order
    (never passed to the fake broker's own `open_orders`) or one half of a
    mirrored broker+journal pair (same `client_order_id` also given to
    `_broker(open_orders=...)`)."""
    conn = open_connection(db_path)
    now = datetime.now(UTC).isoformat()
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, "
        "quantity, order_type, time_in_force, status, limit_price, stop_price, broker_order_id, "
        "filled_quantity, filled_avg_price, submitted_at, updated_at, created_at) "
        "VALUES (?, 'test-seeded', ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?, NULL, NULL, ?, ?)",
        (
            client_order_id,
            strategy_id,
            symbol,
            side,
            quantity,
            order_type,
            time_in_force,
            status,
            filled_quantity,
            now,
            now,
        ),
    )
    conn.commit()
    conn.close()


@contextmanager
def _hostile_decimal_context():
    """A caller-side ambient Decimal context deliberately hostile to any
    context-consulting arithmetic: precision 1 (a single significant
    digit) with every trap SQLite/Python's `decimal` module defines
    enabled. `_live_sell_order_exposure_scaled` must compute the exact
    aggregate SELL exposure regardless of this ambient state -- proving the
    fix converts each order field independently via `to_scaled_int` (which
    reads a Decimal's own `(sign, digits, exponent)` tuple directly, never
    through context-consulting arithmetic) rather than ever performing a
    Decimal `+`/`-` on a raw field under whatever context happens to be
    active during the call."""
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        for trap in decimal.Context().traps:
            ctx.traps[trap] = True
        yield


def _seed_hold_and_authorization(
    db_path: Path,
    *,
    trigger_key: str,
    position_episode_id: str,
    strategy_id: str = STRATEGY_ID,
    symbol: str = SYMBOL,
    purpose: str = "protective_stop_restoration",
    order_type: str = "stop",
    quantity_scale: int = 6,
    quantity_increment_scaled: int = 1_000_000,
    max_authorized_quantity: int = 100_000_000,
    hold_state: str = "ACTIVE",
    auth_state: str = "AUTHORIZED",
    authorized_at_us: int | None = None,
    authorization_expires_at_us: int | None = None,
) -> dict:
    conn = open_connection(db_path)
    now_us = authorized_at_us if authorized_at_us is not None else now_epoch_us()
    conn.execute(
        "INSERT OR IGNORE INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'protective_stop_breach', ?)",
        (f"trg-id-{trigger_key}", trigger_key, datetime.now(UTC).isoformat()),
    )
    hold_id = new_id("hold")
    # trg_safety_authorization_creation_relationships requires the parent
    # hold to be ACTIVE at hsa-insertion time regardless of the caller's
    # requested final hold_state — so this always inserts ACTIVE first, and
    # (for hold_state == "RESOLVED") resolves it via a real UPDATE *after*
    # the hsa row exists, exactly like a real parent-hold resolution would,
    # letting trg_hold_resolution_expires_orphaned_safety_authorizations
    # fire for real rather than hand-constructing an unreachable shape.
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, trigger_key, observing_attempt_id, "
        "observed_terminal_evaluation_id, reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', ?, NULL, NULL, "
        "'trigger_relationship_unresolvable', '{}', ?, 'ACTIVE')",
        (hold_id, trigger_key, now_us),
    )
    auth_id = new_id("hsa")
    expected_client_order_id = f"tbsafe-{hashlib.sha256(auth_id.encode()).hexdigest()[:32]}"
    conn.execute(
        "INSERT INTO hold_safety_authorizations "
        "(safety_authorization_id, hold_id, trigger_key, position_episode_id, strategy_id, "
        "symbol, side, order_type, purpose, quantity_scale, quantity_increment_scaled, "
        "instrument_policy_hash, initial_unprotected_quantity, max_authorized_quantity, "
        "creation_evidence_json, creation_evidence_hash, expected_client_order_id, "
        "client_order_id_scheme, client_order_id_scheme_version, authorized_at, expires_at, "
        "state) "
        "VALUES (?, ?, ?, ?, ?, ?, 'sell', ?, ?, ?, ?, 'instr-hash-1', ?, ?, '{}', "
        "'ev-hash', ?, 'safety_authorization_v1', 1, ?, ?, 'AUTHORIZED')",
        (
            auth_id,
            hold_id,
            trigger_key,
            position_episode_id,
            strategy_id,
            symbol,
            order_type,
            purpose,
            quantity_scale,
            quantity_increment_scaled,
            max_authorized_quantity,
            max_authorized_quantity,
            expected_client_order_id,
            now_us,
            authorization_expires_at_us,
        ),
    )
    if auth_state != "AUTHORIZED":
        # trg_safety_authorization_insert_shape requires every fresh row to
        # be inserted AUTHORIZED — a non-AUTHORIZED test fixture state is
        # reached via the same real UPDATE transition production code would
        # use, never a direct insert bypass.
        conn.execute(
            "UPDATE hold_safety_authorizations SET state = ?, expired_at = ?, "
            "expiration_reason = 'test-fixture-expired' WHERE safety_authorization_id = ?",
            (auth_state, now_us, auth_id),
        )
    conn.commit()
    conn.close()
    if hold_state != "ACTIVE":
        conn = open_connection(db_path)
        conn.execute(
            "UPDATE trigger_integrity_holds SET state = ?, resolved_at = ?, "
            "resolved_by = 'test-fixture', resolution_detail_json = '{}' WHERE hold_id = ?",
            (hold_state, now_us, hold_id),
        )
        conn.commit()
        conn.close()
    return {
        "hold_id": hold_id,
        "safety_authorization_id": auth_id,
        "expected_client_order_id": expected_client_order_id,
        "quantity_scale": quantity_scale,
        "quantity_increment_scaled": quantity_increment_scaled,
        "max_authorized_quantity": max_authorized_quantity,
        "authorized_at_us": now_us,
    }


def _seed_consumption_evidence(
    db_path: Path,
    *,
    safety_authorization_id: str,
    close_reservation_id: str,
    quantity: int,
    quantity_scale: int,
    quantity_increment_scaled: int,
    verifier_status: str = "VERIFIED",
    valid_seconds: int = 300,
) -> str:
    conn = open_connection(db_path)
    ev_id = new_id("sce")
    now_us = now_epoch_us()
    final_quantized_quantity = quantity if verifier_status == "VERIFIED" else None
    conn.execute(
        "INSERT INTO safety_consumption_evidence "
        "(consumption_evidence_id, safety_authorization_id, linked_close_reservation_id, "
        "attempt_number, account_snapshot_identity, exposure_ledger_snapshot_identity, "
        "current_open_long_quantity, competing_obligations_json, protective_coverage_json, "
        "cancellation_ambiguity_json, instrument_policy_hash, authorization_maximum, "
        "computed_safely_closable_quantity, final_quantized_quantity, quantity_scale, "
        "quantity_increment_scaled, computed_at, valid_until_at, canonical_evidence_json, "
        "canonical_evidence_hash, verifier_version, verifier_status) "
        "VALUES (?, ?, ?, 1, 'acct-1', 'ledger-1', ?, '[]', '[]', '[]', 'instr-hash-1', ?, ?, ?, "
        "?, ?, ?, ?, '{}', 'ev-hash', 'v1', ?)",
        (
            ev_id,
            safety_authorization_id,
            close_reservation_id,
            quantity,
            quantity,
            quantity,
            final_quantized_quantity,
            quantity_scale,
            quantity_increment_scaled,
            now_us - 1_000_000,
            now_us + valid_seconds * 1_000_000,
            verifier_status,
        ),
    )
    conn.commit()
    conn.close()
    return ev_id


def _exit_client_order_id(strategy_id: str = STRATEGY_ID, symbol: str = SYMBOL) -> str:
    return generate_client_order_id(strategy_id, symbol, OrderSide.SELL, DECISION_TIME)


# --------------------------------------------------------------------------
# pending_entry_partial_close fixtures
#
# No production writer of order-fill tracking (entry_reservations.state
# advancing past SUBMITTED, orders.filled_quantity, or position_episodes
# opening on partial fill) exists yet anywhere in this repository -- exactly
# the carried-forward gap PHASE_7B_ARCHITECTURE.md's "Partial-fill episode
# opening" section and PROJECT.md's Slice-3-era entry-reservation-release
# note both already record. `_seed_partial_entry` below reaches a real,
# schema-legal PARTIALLY_FILLED parent with a real, reciprocally-linked OPEN
# episode using only real production writers (T1, `Phase7BEntryReservation
# Store.admit_entry_reservation`) plus real schema-legal UPDATE/INSERT
# statements exercising the actual triggers that govern each transition --
# never a hand-built row imitating a shape no writer produces.
# --------------------------------------------------------------------------

PARTIAL_ENTRY_DECISION_TIME = datetime(2026, 7, 19, 9, 30, 0, tzinfo=UTC)


def _seed_partial_entry(
    db_path: Path,
    *,
    entry_reservation_id: str = "er-parent-1",
    entry_trigger_key: str = "trg-entry-parent-1",
    position_episode_id: str = "ep-partial-1",
    strategy_id: str = STRATEGY_ID,
    symbol: str = SYMBOL,
    quantity_scale: int = 6,
    original_quantity: int = 100_000_000,
    filled_quantity: int = 60_000_000,
    decision_time: datetime = PARTIAL_ENTRY_DECISION_TIME,
) -> dict:
    _seed_envelope(
        db_path,
        trigger_key=entry_trigger_key,
        strategy_id=strategy_id,
        symbol=symbol,
        decision_time_text=decision_time.isoformat(),
        action=SignalAction.ENTER_LONG.value,
    )
    admission_store = AdmissionStore(db_path=db_path)
    admission_store.t1_decision_and_initial_reservation(
        trigger_key=entry_trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": entry_reservation_id,
            "position_episode_id": None,
            "strategy_id": strategy_id,
            "symbol": symbol,
            "quantity_scale": quantity_scale,
            "price_scale": 2,
            "money_scale": 2,
            "original_quantity": original_quantity,
            "max_limit_price": 10_000,
            "original_notional": 1_000_000,
            "original_risk_amount": 10_000,
            "expires_at": (datetime.now(UTC) + timedelta(days=1)).isoformat(),
        },
    )

    conn = open_connection(db_path)
    entry_store = Phase7BEntryReservationStore(conn)
    entry_record = entry_store.admit_entry_reservation(entry_reservation_id)
    conn.close()
    client_order_id = entry_record.claimed_client_order_id

    remaining = original_quantity - filled_quantity
    conn = open_connection(db_path)
    conn.execute(
        "UPDATE entry_reservations SET state = 'SUBMITTED' WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    )
    conn.execute(
        "UPDATE entry_reservations SET state = 'PARTIALLY_FILLED', filled_quantity = ?, "
        "remaining_quantity = ? WHERE entry_reservation_id = ?",
        (filled_quantity, remaining, entry_reservation_id),
    )
    fill_id = new_id("fill")
    now = datetime.now(UTC).isoformat()
    conn.execute(
        "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, filled_at) "
        "VALUES (?, ?, ?, 'buy', ?, 100.0, ?)",
        (
            fill_id,
            client_order_id,
            symbol,
            float(from_scaled_int(filled_quantity, quantity_scale)),
            now,
        ),
    )
    conn.execute(
        "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, opened_at, "
        "state, quantity_scale, opening_entry_reservation_id, opening_fill_id) "
        "VALUES (?, ?, ?, ?, 'OPEN', ?, ?, ?)",
        (
            position_episode_id,
            symbol,
            strategy_id,
            now,
            quantity_scale,
            entry_reservation_id,
            fill_id,
        ),
    )
    conn.commit()
    conn.close()

    return {
        "entry_reservation_id": entry_reservation_id,
        "entry_trigger_key": entry_trigger_key,
        "position_episode_id": position_episode_id,
        "strategy_id": strategy_id,
        "symbol": symbol,
        "quantity_scale": quantity_scale,
        "original_quantity": original_quantity,
        "filled_quantity": filled_quantity,
        "remaining_quantity": remaining,
        "client_order_id": client_order_id,
        "decision_time": decision_time,
    }


def _partial_fill_buy_order(
    client_order_id: str,
    *,
    symbol: str = SYMBOL,
    quantity: float = 100.0,
    filled_quantity: float = 60.0,
    status: OrderStatus = OrderStatus.PARTIALLY_FILLED,
) -> Order:
    return Order(
        client_order_id=client_order_id,
        symbol=symbol,
        side=OrderSide.BUY,
        quantity=quantity,
        filled_quantity=filled_quantity,
        order_type=OrderType.LIMIT,
        time_in_force=TimeInForce.DAY,
        status=status,
        limit_price=100.0,
        broker_order_id=f"broker-{client_order_id}",
    )


def _partial_broker(
    parent: dict,
    *,
    broker_long_quantity: float | None = None,
    order_status: OrderStatus = OrderStatus.PARTIALLY_FILLED,
) -> _FakeBroker:
    """A broker exactly reflecting `parent`'s own filled quantity: the BUY
    order itself (still nonterminal, `order_status`) plus a real Position of
    the same size -- unless `broker_long_quantity` overrides it (e.g. to
    simulate a shrunken/oversold holding)."""
    scale = parent["quantity_scale"]
    filled_shares = float(from_scaled_int(parent["filled_quantity"], scale))
    original_shares = float(from_scaled_int(parent["original_quantity"], scale))
    long_quantity = broker_long_quantity if broker_long_quantity is not None else filled_shares
    positions = (
        (_long_position(parent["symbol"], quantity=long_quantity),) if long_quantity > 0 else ()
    )
    return _FakeBroker(
        positions=positions,
        open_orders=(
            _partial_fill_buy_order(
                parent["client_order_id"],
                symbol=parent["symbol"],
                quantity=original_shares,
                filled_quantity=filled_shares,
                status=order_status,
            ),
        ),
    )


def _seed_bare_trigger(db_path: Path, *, trigger_key: str) -> None:
    """A close reservation's own trigger_key must satisfy `close_
    reservations`' FK to `triggers`, but (unlike `strategy_exit`)
    pending_entry_partial_close's identity is bound to the *parent* entry
    reservation's own envelope, never to this trigger_key's own envelope --
    so only a bare `triggers` row is seeded here, deliberately no
    `trigger_signal_envelopes` row."""
    conn = open_connection(db_path)
    conn.execute(
        "INSERT OR IGNORE INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'strategy_signal', ?)",
        (f"trg-id-{trigger_key}", trigger_key, datetime.now(UTC).isoformat()),
    )
    conn.commit()
    conn.close()


def _alternating_partial_broker(parent: dict) -> _AlternatingBroker:
    """Mirrors `_flat_then_long_alternating_broker`'s own precedent: the
    parent's own claimed BUY order stays part of every reading (broker
    open-order evidence, unrelated to the position-coherence probe), while
    the symbol's Position alternates flat/filled on every single read, so
    every attempt is unstable and `BrokerEvidenceAdapter.acquire()`'s
    bounded retry always exhausts with `is_coherent=False`."""
    scale = parent["quantity_scale"]
    filled_shares = float(from_scaled_int(parent["filled_quantity"], scale))
    original_shares = float(from_scaled_int(parent["original_quantity"], scale))
    order = (
        _partial_fill_buy_order(
            parent["client_order_id"],
            symbol=parent["symbol"],
            quantity=original_shares,
            filled_quantity=filled_shares,
        ),
    )
    account = _account_info()
    flat = (account, (), order)
    filled = (account, (_long_position(parent["symbol"], quantity=filled_shares),), order)
    return _AlternatingBroker([flat, filled, flat, filled, flat, filled])


def _create_pending_partial_close(
    conn,
    broker: _FakeBroker,
    parent: dict,
    *,
    db_path: Path,
    close_trigger_key: str = "trg-partial-close-1",
    expires_at: datetime = EXPIRES_AT,
    price_scale: int = 2,
):
    _seed_bare_trigger(db_path, trigger_key=close_trigger_key)
    store = Phase7BCloseReservationStore(conn, broker)
    return store.create_pending_entry_partial_close_reservation(
        trigger_key=close_trigger_key,
        parent_entry_reservation_id=parent["entry_reservation_id"],
        strategy_id=parent["strategy_id"],
        symbol=parent["symbol"],
        price_scale=price_scale,
        expires_at=expires_at,
    )


# --------------------------------------------------------------------------
# Ordinary (strategy_exit) creation
# --------------------------------------------------------------------------


def test_create_strategy_exit_reservation_success(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-exit-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    record = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    assert record.state == "RESERVED"
    assert record.reservation_kind == "strategy_exit"
    assert record.remaining_quantity == 100_000_000
    conn.close()


def test_create_strategy_exit_reservation_is_idempotent(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-exit-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    first = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    second = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    assert first.close_reservation_id == second.close_reservation_id
    conn.close()


def test_create_strategy_exit_reservation_basis_mismatch_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-exit-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    with pytest.raises(CloseReservationBasisMismatchError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_strategy_exit_missing_episode_raises_not_found(tmp_path):
    db_path = _migrated_db(tmp_path)
    trigger_key = "trg-exit-noep"
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(PositionEpisodeNotFoundError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id="does-not-exist",
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_strategy_exit_closed_episode_raises_not_open(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-closed"
    trigger_key = "trg-exit-closed"
    _create_position_episode(db_path, position_episode_id=episode_id, state="CLOSED")
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(PositionEpisodeNotOpenError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_strategy_exit_episode_mismatch_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-other"
    trigger_key = "trg-exit-mismatch"
    _create_position_episode(
        db_path, position_episode_id=episode_id, strategy_id="other_strategy", symbol="QQQ"
    )
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(PositionEpisodeMismatchError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_strategy_exit_missing_envelope_raises_not_found(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-no-envelope"
    _create_position_episode(db_path, position_episode_id=episode_id)

    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(EnvelopeNotFoundError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_strategy_exit_envelope_mismatch_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-env-mismatch"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key, strategy_id="qqq_mean_reversion")

    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(EnvelopeMismatchError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


@pytest.mark.parametrize(
    "action",
    [
        SignalAction.ENTER_LONG.value,
        SignalAction.ENTER_SHORT.value,
        SignalAction.EXIT_SHORT.value,
        "corrupt_action",
    ],
)
def test_create_strategy_exit_rejects_non_exit_long_envelope(tmp_path, action):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-action"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key, action=action)

    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(CloseReservationSignalActionMismatchError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


# --------------------------------------------------------------------------
# Ordinary (strategy_exit) admission
# --------------------------------------------------------------------------


@pytest.fixture
def reserved_exit(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-exit-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    record = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    conn.close()
    return {
        "db_path": db_path,
        "close_reservation_id": record.close_reservation_id,
        "trigger_key": trigger_key,
        "episode_id": episode_id,
    }


def test_admit_ordinary_close_reservation_success(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn)
    record = store.admit_ordinary_close_reservation(
        reserved_exit["close_reservation_id"],
        evaluated_at=EVALUATED_AT,
    )

    expected_client_order_id = _exit_client_order_id()
    assert record.state == "CLAIMED"
    assert record.claimed_client_order_id == expected_client_order_id
    assert record.client_order_id_scheme == "strategy_signal_v1"
    assert record.identity_source_type == "trigger_signal_envelope"
    assert record.identity_source_id == reserved_exit["trigger_key"]

    order_row = conn.execute(
        "SELECT * FROM orders WHERE client_order_id = ?", (expected_client_order_id,)
    ).fetchone()
    assert order_row is not None
    assert order_row["side"] == "sell"
    assert order_row["order_type"] == "market"
    assert order_row["time_in_force"] == "day"
    assert order_row["quantity"] == float(from_scaled_int(100_000_000, 6))
    assert order_row["limit_price"] is None
    assert order_row["stop_price"] is None
    conn.close()


def test_admit_ordinary_close_reservation_uses_explicit_divergent_config_snapshot(
    reserved_exit, tmp_path
):
    """Independent-review remediation (Finding 2, fourth pass): proves
    `Phase7BCloseReservationStore`'s own `config_dir` constructor parameter
    is genuinely threaded into its internal `_resolve_time_in_force` call
    site (`_admit_ordinary_close_reservation_on_connection`) rather than
    silently re-resolved against the committed default -- a config_dir
    remapping SYMBOL ("SPY") to crypto resolves a genuinely different
    time_in_force ("gtc" instead of the committed default's "day"), and the
    resulting order row reflects it end-to-end."""
    divergent_config_dir = tmp_path / "divergent_config"
    divergent_config_dir.mkdir()
    divergent_settings_yaml = (
        "environment: paper\n"
        "timezone: UTC\n"
        "symbols:\n"
        f"  - symbol: {SYMBOL}\n"
        "    market_type: crypto\n"
        "data:\n"
        "  provider: alpaca\n"
        "  feed_tier: iex\n"
        "logging:\n"
        "  level: INFO\n"
        "execution:\n"
        "  crypto_protective_stop_limit_buffer_bps: 50\n"
    )
    (divergent_config_dir / "settings.yaml").write_text(divergent_settings_yaml)

    conn = open_connection(reserved_exit["db_path"])
    divergent_store = _store(conn, config_dir=divergent_config_dir)
    record = divergent_store.admit_ordinary_close_reservation(
        reserved_exit["close_reservation_id"],
        evaluated_at=EVALUATED_AT,
    )
    order_row = conn.execute(
        "SELECT time_in_force FROM orders WHERE client_order_id = ?",
        (record.claimed_client_order_id,),
    ).fetchone()
    assert order_row["time_in_force"] == "gtc"
    conn.close()


def test_admit_ordinary_close_reservation_acquires_broker_evidence_before_transaction(
    reserved_exit,
):
    """CRITICAL 1's structural acquisition-ordering contract, proven
    directly rather than merely inferred from behavior: every configured
    `BrokerInterface` read this call makes (`get_account`/`get_positions`/
    `list_open_orders`, via `BrokerEvidenceAdapter.acquire()`) must be
    recorded strictly before the caller-owned SQLite transaction's own
    `BEGIN IMMEDIATE` -- interleaving a live SQL trace with a spying broker
    onto one shared, ordered event log."""
    events: list[str] = []
    conn = open_connection(reserved_exit["db_path"])
    conn.set_trace_callback(lambda sql: events.append(f"sql:{sql.strip().split()[0].upper()}"))
    broker = _SpyBroker(events, positions=(_long_position(),))
    store = _store(conn, broker)
    record = store.admit_ordinary_close_reservation(
        reserved_exit["close_reservation_id"],
        evaluated_at=EVALUATED_AT,
    )
    conn.set_trace_callback(None)
    assert record.state == "CLAIMED"

    broker_call_indices = [i for i, e in enumerate(events) if e.startswith("broker:")]
    begin_indices = [i for i, e in enumerate(events) if e == "sql:BEGIN"]
    assert broker_call_indices, "expected at least one recorded broker call"
    assert begin_indices, "expected at least one recorded BEGIN statement"
    assert {"broker:get_account", "broker:get_positions", "broker:list_open_orders"} <= set(events)
    assert max(broker_call_indices) < min(begin_indices), (
        "every broker read must be recorded before the caller-owned transaction's own "
        f"BEGIN: {events!r}"
    )
    conn.close()


def test_admit_ordinary_close_reservation_rejects_incoherent_broker_evidence(reserved_exit):
    """CRITICAL 1 (remaining): a broker whose position reads never
    stabilize (alternating flat/100 shares across every retry attempt,
    exhausting BrokerEvidenceAdapter's own bounded retries) must never back
    an admission decision, even though the *last* read shows a holding that
    would otherwise be sufficient -- IncoherentBrokerEvidenceError is
    raised immediately after acquisition, strictly before any SQLite
    transaction opens: no BEGIN, no order row, no reservation mutation."""
    events: list[str] = []
    conn = open_connection(reserved_exit["db_path"])
    conn.set_trace_callback(lambda sql: events.append(f"sql:{sql.strip().split()[0].upper()}"))
    broker = _flat_then_long_alternating_broker()
    store = _store(conn, broker)

    with pytest.raises(IncoherentBrokerEvidenceError):
        store.admit_ordinary_close_reservation(
            reserved_exit["close_reservation_id"],
            evaluated_at=EVALUATED_AT,
        )
    conn.set_trace_callback(None)

    assert not any(
        e == "sql:BEGIN" for e in events
    ), f"no transaction may ever open when broker evidence is incoherent: {events!r}"
    row = conn.execute(
        "SELECT state, expected_client_order_id FROM close_reservations "
        "WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()
    assert row["state"] == "RESERVED"
    assert row["expected_client_order_id"] is None
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


def test_admit_ordinary_close_reservation_replay_is_idempotent(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn)
    first = store.admit_ordinary_close_reservation(
        reserved_exit["close_reservation_id"],
        evaluated_at=EVALUATED_AT,
    )
    revision_before = conn.execute(
        "SELECT validation_revision FROM close_reservations WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()["validation_revision"]

    second = store.admit_ordinary_close_reservation(
        reserved_exit["close_reservation_id"],
        evaluated_at=EVALUATED_AT,
    )
    revision_after = conn.execute(
        "SELECT validation_revision FROM close_reservations WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()["validation_revision"]

    assert first.claimed_client_order_id == second.claimed_client_order_id
    assert revision_before == revision_after
    conn.close()


def test_admit_unknown_close_reservation_raises_not_found(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    with pytest.raises(CloseReservationNotFoundError):
        _store(conn).admit_ordinary_close_reservation(
            "does-not-exist",
            evaluated_at=EVALUATED_AT,
        )
    conn.close()


def test_admit_ordinary_on_safety_authorized_reservation_raises_kind_mismatch(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe"
    trigger_key = "trg-safe"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )

    conn = open_connection(db_path)
    store = _store(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    with pytest.raises(CloseReservationKindMismatchError):
        store.admit_ordinary_close_reservation(
            record.close_reservation_id,
            evaluated_at=EVALUATED_AT,
        )
    conn.close()


def test_active_hold_blocks_ordinary_claim_and_rolls_back(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    hold_id = new_id("hold")
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, trigger_key, observing_attempt_id, observed_terminal_evaluation_id, "
        "reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', ?, NULL, NULL, 'trigger_relationship_unresolvable', "
        "'{}', ?, 'ACTIVE')",
        (hold_id, reserved_exit["trigger_key"], now_epoch_us()),
    )
    conn.commit()

    store = _store(conn)
    with pytest.raises(CloseReservationBlockedByHoldError):
        store.admit_ordinary_close_reservation(
            reserved_exit["close_reservation_id"],
            evaluated_at=EVALUATED_AT,
        )

    row = conn.execute(
        "SELECT state, expected_client_order_id FROM close_reservations "
        "WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()
    assert row["state"] == "RESERVED"
    assert row["expected_client_order_id"] is None
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


# --------------------------------------------------------------------------
# CRITICAL 1: broker-grounded safely-closable quantity
# --------------------------------------------------------------------------


def test_admit_ordinary_zero_broker_holding_is_deterministic_no_op(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn, _broker(positions=()))
    with pytest.raises(NoBrokerLongHoldingForCloseError):
        store.admit_ordinary_close_reservation(
            reserved_exit["close_reservation_id"],
            evaluated_at=EVALUATED_AT,
        )
    row = conn.execute(
        "SELECT state, expected_client_order_id FROM close_reservations "
        "WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()
    assert row["state"] == "RESERVED"
    assert row["expected_client_order_id"] is None
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


def test_admit_ordinary_short_broker_position_is_deterministic_no_op(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn, _broker(positions=(_long_position(quantity=-50.0),)))
    with pytest.raises(NoBrokerLongHoldingForCloseError):
        store.admit_ordinary_close_reservation(
            reserved_exit["close_reservation_id"],
            evaluated_at=EVALUATED_AT,
        )
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


def test_admit_ordinary_insufficient_broker_quantity_raises_no_order(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn, _broker(positions=(_long_position(quantity=99.0),)))
    with pytest.raises(InsufficientClosableQuantityError):
        store.admit_ordinary_close_reservation(
            reserved_exit["close_reservation_id"],
            evaluated_at=EVALUATED_AT,
        )
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


def test_admit_ordinary_equal_broker_quantity_admits_exactly(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn, _broker(positions=(_long_position(quantity=100.0),)))
    record = store.admit_ordinary_close_reservation(
        reserved_exit["close_reservation_id"],
        evaluated_at=EVALUATED_AT,
    )
    assert record.state == "CLAIMED"
    conn.close()


def test_admit_ordinary_accounts_for_other_close_obligations_on_same_episode(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-shared"
    trigger_key_a = "trg-shared-a"
    trigger_key_b = "trg-shared-b"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key_a)

    conn = open_connection(db_path)
    store = _store(conn)
    first = store.create_strategy_exit_reservation(
        trigger_key=trigger_key_a,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=70_000_000,
        expires_at=EXPIRES_AT,
    )
    conn.close()

    # broker holds only 100 shares total. Admitting the first 70-share
    # reservation succeeds and claims 70 of them...
    conn = open_connection(db_path)
    store = _store(conn, _broker(positions=(_long_position(quantity=100.0),)))
    record = store.admit_ordinary_close_reservation(
        first.close_reservation_id,
        evaluated_at=EVALUATED_AT,
    )
    assert record.state == "CLAIMED"
    conn.close()

    # ...leaving only 30 available for a second, independently created
    # 70-share reservation against the same episode, which must be refused
    # outright, not partially admitted.
    _seed_envelope(db_path, trigger_key=trigger_key_b)
    conn = open_connection(db_path)
    store = _store(conn, _broker(positions=(_long_position(quantity=100.0),)))
    second = store.create_strategy_exit_reservation(
        trigger_key=trigger_key_b,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=70_000_000,
        expires_at=EXPIRES_AT,
    )
    with pytest.raises(InsufficientClosableQuantityError):
        store.admit_ordinary_close_reservation(
            second.close_reservation_id,
            evaluated_at=EVALUATED_AT,
        )
    assert conn.execute("SELECT COUNT(*) AS n FROM orders WHERE side = 'sell'").fetchone()["n"] == 1
    conn.close()


def test_admit_ordinary_close_reservation_has_no_portfolio_snapshot_parameter(reserved_exit):
    """CRITICAL 1 structural-removal regression: there is no public
    parameter through which a caller can substitute its own DTO for this
    module's own broker-evidence acquisition — a caller-fabricated
    (self-coherent, unsafely-constructed, or otherwise) `portfolio_snapshot`
    can no longer be admitted at all, because there is nowhere to pass it.
    Confirms the removal is structural (a `TypeError` from Python's own
    argument binding), not merely a runtime validation choice."""
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn)
    with pytest.raises(TypeError):
        store.admit_ordinary_close_reservation(
            reserved_exit["close_reservation_id"],
            portfolio_snapshot=object(),
            evaluated_at=EVALUATED_AT,
        )
    row = conn.execute(
        "SELECT state FROM close_reservations WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()
    assert row["state"] == "RESERVED"
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


# --------------------------------------------------------------------------
# CRITICAL 2: symbol-wide, de-duplicated closable-quantity authority
# --------------------------------------------------------------------------


def test_admit_ordinary_accounts_for_broker_only_working_sell_order(reserved_exit):
    """The exact reproduced probe: 100 SPY long plus a working 100-share
    broker SELL order (never journaled) must not admit another 100-share
    SELL close -- the working order's own full unfilled quantity is already
    committed against the same broker-grounded long holding."""
    conn = open_connection(reserved_exit["db_path"])
    broker = _broker(
        positions=(_long_position(quantity=100.0),),
        open_orders=(_sell_order("broker-working-1", quantity=100.0),),
    )
    store = _store(conn, broker)
    with pytest.raises(InsufficientClosableQuantityError):
        store.admit_ordinary_close_reservation(
            reserved_exit["close_reservation_id"],
            evaluated_at=EVALUATED_AT,
        )
    assert conn.execute("SELECT 1 FROM orders WHERE side = 'sell'").fetchone() is None
    conn.close()


def test_admit_ordinary_accounts_for_journal_only_nonterminal_sell_order(reserved_exit):
    """A SELL order journaled (nonterminal status) but not yet visible at
    the broker must still count as committed exposure -- the broker read
    being behind the journal is never treated as if the order did not
    exist."""
    conn = open_connection(reserved_exit["db_path"])
    _seed_journal_order(
        reserved_exit["db_path"],
        client_order_id="journal-only-1",
        quantity=100.0,
        status="submitted",
    )
    broker = _broker(positions=(_long_position(quantity=100.0),))
    store = _store(conn, broker)
    with pytest.raises(InsufficientClosableQuantityError):
        store.admit_ordinary_close_reservation(
            reserved_exit["close_reservation_id"],
            evaluated_at=EVALUATED_AT,
        )
    conn.close()


def test_admit_ordinary_mirrored_broker_and_journal_order_counts_once(reserved_exit):
    """The exact same client_order_id present at both the broker and the
    journal must count once, not twice: 200 long minus one genuinely
    mirrored 100-share SELL leaves exactly 100 available, which exactly
    covers the fixture's own 100-share reservation -- a double count would
    wrongly leave 0 available and reject it."""
    conn = open_connection(reserved_exit["db_path"])
    _seed_journal_order(
        reserved_exit["db_path"],
        client_order_id="mirrored-1",
        quantity=100.0,
        status="submitted",
    )
    broker = _broker(
        positions=(_long_position(quantity=200.0),),
        open_orders=(_sell_order("mirrored-1", quantity=100.0, status=OrderStatus.SUBMITTED),),
    )
    store = _store(conn, broker)
    record = store.admit_ordinary_close_reservation(
        reserved_exit["close_reservation_id"],
        evaluated_at=EVALUATED_AT,
    )
    assert record.state == "CLAIMED"
    conn.close()


def test_admit_ordinary_accounts_for_other_episode_reservation_for_same_symbol(tmp_path):
    """A close_reservations row for the *same symbol* but a *different*
    position_episode_id must still be counted -- the closable-quantity
    authority is symbol-wide, not merely same-episode (the exact aggregate-
    sell probe: two independent 100-share EXIT_LONG closes against one
    100-share broker long must never both admit). Mirrors the same-episode
    regression above, but the second reservation belongs to a distinct
    position_episode_id created only after the first is already CLAIMED --
    proving the accounting spans episodes, not merely creation order."""
    db_path = _migrated_db(tmp_path)
    episode_a = "ep-other-episode-a"
    trigger_a = "trg-other-episode-a"
    _create_position_episode(db_path, position_episode_id=episode_a)
    _seed_envelope(db_path, trigger_key=trigger_a)

    conn = open_connection(db_path)
    store = _store(conn)
    reservation_a = store.create_strategy_exit_reservation(
        trigger_key=trigger_a,
        position_episode_id=episode_a,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    conn.close()

    conn = open_connection(db_path)
    store = _store(conn, _broker(positions=(_long_position(quantity=100.0),)))
    admitted_a = store.admit_ordinary_close_reservation(
        reservation_a.close_reservation_id, evaluated_at=EVALUATED_AT
    )
    assert admitted_a.state == "CLAIMED"
    conn.close()

    episode_b = "ep-other-episode-b"
    trigger_b = "trg-other-episode-b"
    _create_position_episode(
        db_path, position_episode_id=episode_b, opened_at=datetime(2026, 7, 2, tzinfo=UTC)
    )
    _seed_envelope(db_path, trigger_key=trigger_b)
    conn = open_connection(db_path)
    store = _store(conn)
    reservation_b = store.create_strategy_exit_reservation(
        trigger_key=trigger_b,
        position_episode_id=episode_b,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    conn.close()

    conn = open_connection(db_path)
    store = _store(conn, _broker(positions=(_long_position(quantity=100.0),)))
    with pytest.raises(InsufficientClosableQuantityError):
        store.admit_ordinary_close_reservation(
            reservation_b.close_reservation_id, evaluated_at=EVALUATED_AT
        )
    assert conn.execute("SELECT COUNT(*) AS n FROM orders WHERE side = 'sell'").fetchone()["n"] == 1
    conn.close()


def test_admit_ordinary_accounts_for_cancellation_pending_broker_order(reserved_exit):
    """A broker order in `pending_cancel` (cancellation-ambiguous: the
    cancel may fail and the order may still fill) is non-terminal
    (`core.models.OrderStatus.is_terminal`) and must still be counted as
    live exposure, fail-closed, until it is genuinely terminal."""
    conn = open_connection(reserved_exit["db_path"])
    broker = _broker(
        positions=(_long_position(quantity=100.0),),
        open_orders=(
            _sell_order("pending-cancel-1", quantity=100.0, status=OrderStatus.PENDING_CANCEL),
        ),
    )
    store = _store(conn, broker)
    with pytest.raises(InsufficientClosableQuantityError):
        store.admit_ordinary_close_reservation(
            reserved_exit["close_reservation_id"],
            evaluated_at=EVALUATED_AT,
        )
    conn.close()


def test_admit_ordinary_rejects_symbol_wide_quantity_scale_disagreement_as_corrupt(tmp_path):
    """A second close_reservations row for the same symbol persisted at a
    disagreeing quantity_scale is corrupt/ambiguous data this authority
    must never silently sum through -- it fails closed rather than guessing
    a conversion."""
    db_path = _migrated_db(tmp_path)
    episode_a = "ep-corrupt-link-a"
    episode_b = "ep-corrupt-link-b"
    trigger_a = "trg-corrupt-link-a"
    trigger_b = "trg-corrupt-link-b"
    _create_position_episode(db_path, position_episode_id=episode_a)
    _create_position_episode(
        db_path, position_episode_id=episode_b, opened_at=datetime(2026, 7, 2, tzinfo=UTC)
    )
    _seed_envelope(db_path, trigger_key=trigger_a)
    _seed_envelope(db_path, trigger_key=trigger_b)

    conn = open_connection(db_path)
    store = _store(conn)
    reservation_a = store.create_strategy_exit_reservation(
        trigger_key=trigger_a,
        position_episode_id=episode_a,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    store.create_strategy_exit_reservation(
        trigger_key=trigger_b,
        position_episode_id=episode_b,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=4,
        granted_quantity=1_000_000,
        expires_at=EXPIRES_AT,
    )
    conn.close()

    conn = open_connection(db_path)
    store = _store(conn, _broker(positions=(_long_position(quantity=100.0),)))
    with pytest.raises(ReservationPersistenceInvariantError):
        store.admit_ordinary_close_reservation(
            reservation_a.close_reservation_id, evaluated_at=EVALUATED_AT
        )
    conn.close()


def test_admit_ordinary_exact_remaining_quantity_across_combined_obligations(tmp_path):
    """Boundary proof: broker long 150, minus another episode's 50-share
    active close reservation, leaves exactly 100 available -- exactly
    covering the reservation being admitted's own 100-share request. Equal
    is admissible; this is never rounded or partially admitted."""
    db_path = _migrated_db(tmp_path)
    episode_a = "ep-exact-remaining-a"
    episode_b = "ep-exact-remaining-b"
    trigger_a = "trg-exact-remaining-a"
    trigger_b = "trg-exact-remaining-b"
    _create_position_episode(db_path, position_episode_id=episode_a)
    _create_position_episode(
        db_path, position_episode_id=episode_b, opened_at=datetime(2026, 7, 2, tzinfo=UTC)
    )
    _seed_envelope(db_path, trigger_key=trigger_a)
    _seed_envelope(db_path, trigger_key=trigger_b)

    conn = open_connection(db_path)
    store = _store(conn)
    reservation_a = store.create_strategy_exit_reservation(
        trigger_key=trigger_a,
        position_episode_id=episode_a,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    store.create_strategy_exit_reservation(
        trigger_key=trigger_b,
        position_episode_id=episode_b,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=50_000_000,
        expires_at=EXPIRES_AT,
    )
    conn.close()

    conn = open_connection(db_path)
    store = _store(conn, _broker(positions=(_long_position(quantity=150.0),)))
    record = store.admit_ordinary_close_reservation(
        reservation_a.close_reservation_id, evaluated_at=EVALUATED_AT
    )
    assert record.state == "CLAIMED"
    conn.close()


def test_admit_ordinary_hostile_low_precision_context_rejects_understated_fractional_aggregate(
    tmp_path,
):
    """The exact reproduced probe: under a hostile prec=1, all-traps-
    enabled ambient Decimal context, two 0.6-share still-live SELL orders
    (one broker-open, one journal-only -- exercising both evidence sources
    the merge produces) must aggregate to the exact 1.2 shares they really
    represent, not a buggy context-rounded 1.0 -- leaving only 0.9 of a
    2.1-share broker long available, so a 1.0-share close request must be
    refused with no order created, even though a naive Decimal-arithmetic
    aggregate under this same context would have permitted it."""
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-hostile-prec"
    trigger_key = "trg-hostile-prec"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    reservation = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=1_000_000,  # 1.0 share
        expires_at=EXPIRES_AT,
    )
    conn.close()

    _seed_journal_order(
        db_path, client_order_id="hostile-prec-journal-1", quantity=0.6, status="submitted"
    )
    conn = open_connection(db_path)
    broker = _broker(
        positions=(_long_position(quantity=2.1),),
        open_orders=(_sell_order("hostile-prec-broker-1", quantity=0.6),),
    )
    store = _store(conn, broker)
    with _hostile_decimal_context():
        with pytest.raises(InsufficientClosableQuantityError):
            store.admit_ordinary_close_reservation(
                reservation.close_reservation_id, evaluated_at=EVALUATED_AT
            )
    row = conn.execute(
        "SELECT state, expected_client_order_id FROM close_reservations "
        "WHERE close_reservation_id = ?",
        (reservation.close_reservation_id,),
    ).fetchone()
    assert row["state"] == "RESERVED"
    assert row["expected_client_order_id"] is None
    conn.close()


def test_admit_ordinary_hostile_low_precision_context_admits_at_exact_fractional_boundary(
    tmp_path,
):
    """Same setup as above, but the reservation requests exactly 0.9
    shares -- the true remaining quantity after the real 1.2-share
    aggregate is subtracted from a 2.1-share broker long. Equal is
    admissible even under a hostile ambient Decimal context."""
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-hostile-prec-boundary"
    trigger_key = "trg-hostile-prec-boundary"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    reservation = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=900_000,  # 0.9 share -- exact boundary
        expires_at=EXPIRES_AT,
    )
    conn.close()

    _seed_journal_order(
        db_path,
        client_order_id="hostile-prec-boundary-journal-1",
        quantity=0.6,
        status="submitted",
    )
    conn = open_connection(db_path)
    broker = _broker(
        positions=(_long_position(quantity=2.1),),
        open_orders=(_sell_order("hostile-prec-boundary-broker-1", quantity=0.6),),
    )
    store = _store(conn, broker)
    with _hostile_decimal_context():
        record = store.admit_ordinary_close_reservation(
            reservation.close_reservation_id, evaluated_at=EVALUATED_AT
        )
    assert record.state == "CLAIMED"
    conn.close()


@pytest.mark.parametrize(
    "hostile_field,hostile_value",
    [
        ("quantity", float("nan")),
        ("quantity", float("inf")),
        ("filled_quantity", float("nan")),
        ("filled_quantity", float("inf")),
    ],
)
def test_live_sell_order_exposure_rejects_nonfinite_quantity_field(hostile_field, hostile_value):
    """A NaN/Infinity `quantity`/`filled_quantity` also cannot reach this
    function through the real production acquisition path -- neither trips
    `core.models.Order`'s own `<= 0`/`< 0` validator, but `core.
    portfolio_snapshot.compute_account_snapshot_identity` itself already
    rejects it earlier, inside `BrokerEvidenceAdapter.acquire()` (`json.
    dumps(..., allow_nan=False)`), before `Phase7BCloseReservationStore`
    ever runs. As with the filled>quantity case above, this proves
    `_live_sell_order_exposure_scaled` itself still fails closed
    (SellOrderExposureEvidenceInvalidError) directly, as genuine
    defense-in-depth rather than a reachability assumption."""
    hostile_order = _sell_order("hostile-nonfinite-order", quantity=1.0).model_copy(
        update={hostile_field: hostile_value}
    )
    snapshot = SimpleNamespace(nonterminal_orders=(hostile_order,))
    with pytest.raises(SellOrderExposureEvidenceInvalidError):
        _live_sell_order_exposure_scaled(
            snapshot,
            symbol=SYMBOL,
            quantity_scale=6,
            exclude_client_order_ids=frozenset(),
        )


def test_live_sell_order_exposure_rejects_filled_exceeding_quantity():
    """A broker/journal order whose filled_quantity exceeds its own
    quantity can never actually reach this function through the real
    production acquisition path -- `core.models.Order`'s own validator
    blocks it at ordinary construction time, and pydantic's own nested-list
    coercion re-validates each order again when `BrokerEvidenceAdapter.
    acquire()` builds `BrokerOnlyEvidence`, so a caller cannot even smuggle
    one through a fake broker in an end-to-end admission test. This proves
    `_live_sell_order_exposure_scaled` itself still fails closed
    (SellOrderExposureEvidenceInvalidError) on the corrupt shape directly,
    as genuine defense-in-depth rather than a reachability assumption --
    reached only via a `model_copy(update=...)` bypass of `Order`'s own
    validator, exactly as `PortfolioSnapshot`'s own bypass-defense tests
    already do elsewhere in this codebase."""
    hostile_order = _sell_order("hostile-filled-exceeds-quantity", quantity=1.0).model_copy(
        update={"filled_quantity": 2.0}
    )
    snapshot = SimpleNamespace(nonterminal_orders=(hostile_order,))
    with pytest.raises(SellOrderExposureEvidenceInvalidError):
        _live_sell_order_exposure_scaled(
            snapshot,
            symbol=SYMBOL,
            quantity_scale=6,
            exclude_client_order_ids=frozenset(),
        )


# --------------------------------------------------------------------------
# IMPORTANT 1: caller-supplied evaluation time, expiry boundaries
# --------------------------------------------------------------------------


def test_admit_ordinary_expired_reservation_rejected_at_exact_boundary(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn)
    with pytest.raises(CloseReservationExpiredError):
        store.admit_ordinary_close_reservation(
            reserved_exit["close_reservation_id"],
            evaluated_at=EXPIRES_AT,
        )
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


def test_admit_ordinary_reservation_admits_one_microsecond_before_expiry(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn)
    record = store.admit_ordinary_close_reservation(
        reserved_exit["close_reservation_id"],
        evaluated_at=EXPIRES_AT - timedelta(microseconds=1),
    )
    assert record.state == "CLAIMED"
    conn.close()


def test_admit_ordinary_economically_expired_envelope_rejected_at_boundary(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-econ-exp"
    trigger_key = "trg-econ-exp"
    economic_expiry_at = DECISION_TIME + timedelta(hours=1)
    _create_position_episode(db_path, position_episode_id=episode_id)
    conn = open_connection(db_path)
    now = datetime.now(UTC).isoformat()
    conn.execute(
        "INSERT OR IGNORE INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'strategy_signal', ?)",
        (f"trg-id-{trigger_key}", trigger_key, now),
    )
    policy_hash = new_id("pol")
    conn.execute(
        "INSERT INTO risk_policy_snapshots "
        "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
        "first_recorded_at) VALUES (?, 1, '{}', 1, ?)",
        (policy_hash, now),
    )
    conn.execute(
        "INSERT INTO trigger_signal_envelopes "
        "(trigger_key, schema_version, strategy_id, symbol, action, decision_time, "
        "timeframe, source_bar_identity, payload_json, payload_hash, policy_hash, "
        "economic_expiry_at, recorded_at) "
        "VALUES (?, 1, ?, ?, ?, ?, '15Min', 'bar-1', '{}', 'hash', ?, ?, ?)",
        (
            trigger_key,
            STRATEGY_ID,
            SYMBOL,
            SignalAction.EXIT_LONG.value,
            DECISION_TIME.isoformat(),
            policy_hash,
            economic_expiry_at.isoformat(),
            now,
        ),
    )
    conn.commit()
    store = _store(conn)
    record = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    conn.close()

    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(EnvelopeEconomicallyExpiredError):
        store.admit_ordinary_close_reservation(
            record.close_reservation_id,
            evaluated_at=economic_expiry_at,
        )
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


def test_admit_ordinary_replay_ignores_new_expiry_and_holding(reserved_exit):
    """A replay of an already-CLAIMED reservation must not re-run the
    expiry/quantity gates -- the order already exists; those gates only
    ever apply to the RESERVED-to-CLAIMED transition itself. The broker is
    mutated to zero holding between the two calls to prove the second
    (replay) call's own freshly-acquired broker evidence is never consulted
    for the quantity gate."""
    conn = open_connection(reserved_exit["db_path"])
    broker = _broker(positions=(_long_position(),))
    store = _store(conn, broker)
    first = store.admit_ordinary_close_reservation(
        reserved_exit["close_reservation_id"],
        evaluated_at=EVALUATED_AT,
    )
    broker.positions = ()
    second = store.admit_ordinary_close_reservation(
        reserved_exit["close_reservation_id"],
        evaluated_at=EXPIRES_AT + timedelta(days=365),
    )
    assert first.claimed_client_order_id == second.claimed_client_order_id
    conn.close()


# --------------------------------------------------------------------------
# IMPORTANT 2: creation replay is exact-basis idempotency
# --------------------------------------------------------------------------


def test_create_strategy_exit_replay_mismatched_expires_at_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-exit-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    with pytest.raises(CloseReservationBasisMismatchError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=100_000_000,
            expires_at=EXPIRES_AT + timedelta(hours=1),
        )
    conn.close()


def test_create_strategy_exit_replay_mismatched_price_scale_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-exit-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        price_scale=2,
        expires_at=EXPIRES_AT,
    )
    with pytest.raises(CloseReservationBasisMismatchError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=100_000_000,
            price_scale=4,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_strategy_exit_replay_exact_basis_is_idempotent(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-exit-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    first = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        price_scale=2,
        expires_at=EXPIRES_AT,
    )
    second = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        price_scale=2,
        expires_at=EXPIRES_AT,
    )
    assert first.close_reservation_id == second.close_reservation_id
    conn.close()


# --------------------------------------------------------------------------
# CRITICAL 1 (companion): granted_quantity strictness at creation
# --------------------------------------------------------------------------


@pytest.mark.parametrize("hostile_quantity", [0, -1, True, 100.0, "100"])
def test_create_strategy_exit_rejects_hostile_granted_quantity(tmp_path, hostile_quantity):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-1"
    trigger_key = "trg-exit-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)

    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(InvalidReservationQuantityError):
        store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            quantity_scale=6,
            granted_quantity=hostile_quantity,
            expires_at=EXPIRES_AT,
        )
    assert conn.execute("SELECT 1 FROM close_reservations").fetchone() is None
    conn.close()


# --------------------------------------------------------------------------
# Release
# --------------------------------------------------------------------------


def test_release_close_reservation_success(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn)
    record = store.release_close_reservation(reserved_exit["close_reservation_id"])
    assert record.state == "RELEASED"
    assert record.release_reason == "operator_abandonment"
    assert record.released_at is not None
    conn.close()


# --------------------------------------------------------------------------
# IMPORTANT 4: hold_safety_authorizations.expired_at storage class
# --------------------------------------------------------------------------


def test_release_safety_reservation_expires_authorization_with_integer_epoch_expired_at(tmp_path):
    """trg_close_reservation_release_expires_linked_authorization must
    write hold_safety_authorizations.expired_at as an INTEGER
    epoch-microsecond value converted from close_reservations.released_at's
    ISO-8601 TEXT domain -- never the raw ISO text itself."""
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-release-storage"
    trigger_key = "trg-safe-release-storage"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )
    conn = open_connection(db_path)
    store = _store(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=SAFETY_EXPIRES_AT,
    )

    released = store.release_close_reservation(record.close_reservation_id)
    assert released.state == "RELEASED"

    hsa_row = conn.execute(
        "SELECT state, expiration_reason, expired_at, typeof(expired_at) AS expired_at_type "
        "FROM hold_safety_authorizations WHERE safety_authorization_id = ?",
        (seed["safety_authorization_id"],),
    ).fetchone()
    assert hsa_row["state"] == "EXPIRED"
    assert hsa_row["expiration_reason"] == "linked_reservation_released"
    assert hsa_row["expired_at_type"] == "integer"
    epoch_min_us = 1_577_836_800_000_000  # 2020-01-01T00:00:00Z
    epoch_max_us = 4_102_444_800_000_000  # 2100-01-01T00:00:00Z
    assert epoch_min_us <= hsa_row["expired_at"] <= epoch_max_us
    # Sanity: within a wide tolerance of "now", not a misread ISO-text
    # storage-class coercion (which would land far outside any real epoch
    # range for a 2026-era timestamp, or fail the integer-typeof check
    # above outright).
    now_us = now_epoch_us()
    assert abs(hsa_row["expired_at"] - now_us) < 60_000_000
    conn.close()


def test_release_with_disallowed_reason_raises(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn)
    with pytest.raises(ReleaseReasonNotPermittedError):
        store.release_close_reservation(
            reserved_exit["close_reservation_id"], release_reason="migration_anomaly_quarantined"
        )
    row = conn.execute(
        "SELECT state FROM close_reservations WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()
    assert row["state"] == "RESERVED"
    conn.close()


def test_release_already_claimed_reservation_raises_invalid_state(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn)
    store.admit_ordinary_close_reservation(
        reserved_exit["close_reservation_id"],
        evaluated_at=EVALUATED_AT,
    )
    with pytest.raises(InvalidCloseReservationStateError):
        store.release_close_reservation(reserved_exit["close_reservation_id"])
    conn.close()


def test_release_unknown_reservation_raises_not_found(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    with pytest.raises(CloseReservationNotFoundError):
        _store(conn).release_close_reservation("does-not-exist")
    conn.close()


# --------------------------------------------------------------------------
# IMPORTANT 3: release replay idempotency
# --------------------------------------------------------------------------


def test_release_replay_same_reason_is_idempotent_no_op(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn)
    first = store.release_close_reservation(reserved_exit["close_reservation_id"])
    revision_before = conn.execute(
        "SELECT validation_revision FROM close_reservations WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()["validation_revision"]

    second = store.release_close_reservation(reserved_exit["close_reservation_id"])
    revision_after = conn.execute(
        "SELECT validation_revision FROM close_reservations WHERE close_reservation_id = ?",
        (reserved_exit["close_reservation_id"],),
    ).fetchone()["validation_revision"]

    assert first.released_at == second.released_at
    assert first.release_reason == second.release_reason == "operator_abandonment"
    assert revision_before == revision_after
    conn.close()


def test_release_replay_conflicting_reason_raises_distinctly(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-release"
    trigger_key = "trg-safe-release"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )
    conn = open_connection(db_path)
    store = _store(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=SAFETY_EXPIRES_AT,
    )
    # trg_safety_authorization_expiration_releases_reservation reciprocally
    # releases the linked reservation with a different, non-application
    # release_reason when the parent authorization expires.
    conn.execute(
        "UPDATE hold_safety_authorizations SET state = 'EXPIRED', expired_at = ?, "
        "expiration_reason = 'test-fixture-expired' WHERE safety_authorization_id = ?",
        (now_epoch_us(), seed["safety_authorization_id"]),
    )
    conn.commit()

    released_row = conn.execute(
        "SELECT state, release_reason FROM close_reservations WHERE close_reservation_id = ?",
        (record.close_reservation_id,),
    ).fetchone()
    assert released_row["state"] == "RELEASED"
    assert released_row["release_reason"] == "authorization_expired_before_dispatch"

    with pytest.raises(CloseReservationReleaseConflictError):
        store.release_close_reservation(record.close_reservation_id)
    conn.close()


# --------------------------------------------------------------------------
# Safety-authorized (protective_stop) creation
# --------------------------------------------------------------------------


def test_create_safety_authorized_close_reservation_success(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-1"
    trigger_key = "trg-safe-1"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )

    conn = open_connection(db_path)
    store = _store(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    assert record.state == "RESERVED"
    assert record.reservation_kind == "protective_stop"
    assert record.safety_authorization_id == seed["safety_authorization_id"]

    hsa_row = conn.execute(
        "SELECT linked_close_reservation_id FROM hold_safety_authorizations "
        "WHERE safety_authorization_id = ?",
        (seed["safety_authorization_id"],),
    ).fetchone()
    assert hsa_row["linked_close_reservation_id"] == record.close_reservation_id
    conn.close()


def test_create_safety_authorized_close_reservation_idempotent_when_linked(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-2"
    trigger_key = "trg-safe-2"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )

    conn = open_connection(db_path)
    store = _store(conn)
    first = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    second = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    assert first.close_reservation_id == second.close_reservation_id
    conn.close()


def test_create_safety_authorized_replay_mismatched_granted_quantity_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-2b"
    trigger_key = "trg-safe-2b"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )

    conn = open_connection(db_path)
    store = _store(conn)
    store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    with pytest.raises(CloseReservationBasisMismatchError):
        store.create_safety_authorized_close_reservation(
            safety_authorization_id=seed["safety_authorization_id"],
            reservation_kind="protective_stop",
            granted_quantity=1_000_000,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_safety_authorized_replay_mismatched_expires_at_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-2c"
    trigger_key = "trg-safe-2c"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )

    conn = open_connection(db_path)
    store = _store(conn)
    store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    with pytest.raises(CloseReservationBasisMismatchError):
        store.create_safety_authorized_close_reservation(
            safety_authorization_id=seed["safety_authorization_id"],
            reservation_kind="protective_stop",
            granted_quantity=100_000_000,
            expires_at=EXPIRES_AT + timedelta(hours=1),
        )
    conn.close()


def test_create_safety_authorized_ambiguous_emergency_exit_kind_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-3"
    trigger_key = "trg-safe-3"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path,
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        purpose="emergency_exit",
    )

    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(AmbiguousEmergencyExitKindError):
        store.create_safety_authorized_close_reservation(
            safety_authorization_id=seed["safety_authorization_id"],
            reservation_kind="protective_stop",
            granted_quantity=100_000_000,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_safety_authorized_emergency_exit_kind_accepted(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-4"
    trigger_key = "trg-safe-4"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path,
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        purpose="emergency_exit",
    )

    conn = open_connection(db_path)
    store = _store(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="daily_loss_liquidation",
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    assert record.reservation_kind == "daily_loss_liquidation"
    conn.close()


def test_create_safety_authorized_not_found_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(SafetyAuthorizationNotFoundError):
        store.create_safety_authorized_close_reservation(
            safety_authorization_id="does-not-exist",
            reservation_kind="protective_stop",
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_safety_authorized_not_authorized_state_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-5"
    trigger_key = "trg-safe-5"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id, auth_state="EXPIRED"
    )

    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(SafetyAuthorizationNotEligibleError):
        store.create_safety_authorized_close_reservation(
            safety_authorization_id=seed["safety_authorization_id"],
            reservation_kind="protective_stop",
            granted_quantity=100_000_000,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_safety_authorized_inactive_hold_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-6"
    trigger_key = "trg-safe-6"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id, hold_state="RESOLVED"
    )
    # A resolved hold expires the orphaned AUTHORIZED authorization by
    # trg_hold_resolution_expires_orphaned_safety_authorizations, so this
    # reaches the not-AUTHORIZED branch in practice; assert the resulting
    # typed rejection either way.
    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(SafetyAuthorizationNotEligibleError):
        store.create_safety_authorized_close_reservation(
            safety_authorization_id=seed["safety_authorization_id"],
            reservation_kind="protective_stop",
            granted_quantity=100_000_000,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_safety_authorized_quantity_not_increment_multiple_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-7"
    trigger_key = "trg-safe-7"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )

    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(SafetyAuthorizationNotEligibleError):
        store.create_safety_authorized_close_reservation(
            safety_authorization_id=seed["safety_authorization_id"],
            reservation_kind="protective_stop",
            granted_quantity=1,
            expires_at=EXPIRES_AT,
        )
    conn.close()


# --------------------------------------------------------------------------
# Safety-authorized (protective_stop) admission
# --------------------------------------------------------------------------


@pytest.fixture
def reserved_protective_stop(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-admit"
    trigger_key = "trg-safe-admit"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )

    conn = open_connection(db_path)
    store = _store(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=SAFETY_EXPIRES_AT,
    )
    conn.close()
    return {
        "db_path": db_path,
        "close_reservation_id": record.close_reservation_id,
        **seed,
    }


def test_admit_safety_authorized_without_evidence_raises_not_found(reserved_protective_stop):
    conn = open_connection(reserved_protective_stop["db_path"])
    store = _store(conn)
    with pytest.raises(ConsumptionEvidenceNotFoundError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.STOP,
            stop_price=440.0,
            evaluated_at=_safety_evaluated_at(),
        )
    conn.close()


def test_admit_safety_authorized_success(reserved_protective_stop):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
    )

    conn = open_connection(db_path)
    store = _store(conn)
    record = store.admit_safety_authorized_close_reservation(
        reserved_protective_stop["close_reservation_id"],
        order_type=OrderType.STOP,
        stop_price=440.0,
        evaluated_at=_safety_evaluated_at(),
    )
    assert record.state == "CLAIMED"
    assert record.claimed_client_order_id == reserved_protective_stop["expected_client_order_id"]
    assert record.client_order_id_scheme == "safety_authorization_v1"
    assert record.identity_source_type == "safety_authorization"
    assert record.identity_source_id == reserved_protective_stop["safety_authorization_id"]
    assert record.consumption_evidence_id is not None

    order_row = conn.execute(
        "SELECT * FROM orders WHERE client_order_id = ?",
        (reserved_protective_stop["expected_client_order_id"],),
    ).fetchone()
    assert order_row["side"] == "sell"
    assert order_row["order_type"] == "stop"
    assert order_row["stop_price"] == 440.0
    assert order_row["limit_price"] is None

    hsa_row = conn.execute(
        "SELECT state, consumed_close_reservation_id FROM hold_safety_authorizations "
        "WHERE safety_authorization_id = ?",
        (reserved_protective_stop["safety_authorization_id"],),
    ).fetchone()
    assert hsa_row["state"] == "CONSUMED"
    assert (
        hsa_row["consumed_close_reservation_id"] == reserved_protective_stop["close_reservation_id"]
    )

    evidence_row = conn.execute(
        "SELECT consumed_by_close_reservation_id FROM safety_consumption_evidence "
        "WHERE consumption_evidence_id = ?",
        (record.consumption_evidence_id,),
    ).fetchone()
    assert (
        evidence_row["consumed_by_close_reservation_id"]
        == reserved_protective_stop["close_reservation_id"]
    )
    conn.close()


def test_admit_safety_authorized_replay_is_idempotent(reserved_protective_stop):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
    )

    conn = open_connection(db_path)
    store = _store(conn)
    first = store.admit_safety_authorized_close_reservation(
        reserved_protective_stop["close_reservation_id"],
        order_type=OrderType.STOP,
        stop_price=440.0,
        evaluated_at=_safety_evaluated_at(),
    )
    second = store.admit_safety_authorized_close_reservation(
        reserved_protective_stop["close_reservation_id"],
        order_type=OrderType.STOP,
        stop_price=440.0,
        evaluated_at=_safety_evaluated_at() + timedelta(days=365),
    )
    assert first.claimed_client_order_id == second.claimed_client_order_id
    conn.close()


def test_admit_safety_authorized_evidence_not_verified_raises(reserved_protective_stop):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
        verifier_status="STALE",
    )

    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(ConsumptionEvidenceNotEligibleError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.STOP,
            stop_price=440.0,
            evaluated_at=_safety_evaluated_at(),
        )
    conn.close()


def test_admit_safety_authorized_requires_stop_price(reserved_protective_stop):
    conn = open_connection(reserved_protective_stop["db_path"])
    store = _store(conn)
    with pytest.raises(OrderSpecificationRequiredError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.STOP,
            evaluated_at=_safety_evaluated_at(),
        )
    conn.close()


def test_admit_safety_authorized_order_type_mismatch_raises(reserved_protective_stop):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
    )
    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(OrderSpecificationMismatchError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.STOP_LIMIT,
            stop_price=440.0,
            limit_price=439.0,
            evaluated_at=_safety_evaluated_at(),
        )
    conn.close()


def test_admit_safety_authorized_market_order_type_rejected(reserved_protective_stop):
    conn = open_connection(reserved_protective_stop["db_path"])
    store = _store(conn)
    with pytest.raises(OrderSpecificationRequiredError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.MARKET,
            evaluated_at=_safety_evaluated_at(),
        )
    conn.close()


def test_admit_safety_authorized_on_strategy_exit_reservation_raises_kind_mismatch(reserved_exit):
    conn = open_connection(reserved_exit["db_path"])
    store = _store(conn)
    with pytest.raises(CloseReservationKindMismatchError):
        store.admit_safety_authorized_close_reservation(
            reserved_exit["close_reservation_id"],
            order_type=OrderType.STOP,
            stop_price=1.0,
            evaluated_at=_safety_evaluated_at(),
        )
    conn.close()


# --------------------------------------------------------------------------
# IMPORTANT 4: HSA expiry checked against canonical evaluated_at, not the
# ambient database claimed_at the claim-writing trigger itself uses.
# --------------------------------------------------------------------------


def _epoch_us_to_datetime(value_us: int) -> datetime:
    return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=value_us)


@pytest.fixture
def reserved_protective_stop_with_expiring_authorization(tmp_path):
    """Same shape as `reserved_protective_stop`, but the hold_safety_
    authorizations row itself carries a real `expires_at` exactly 10 minutes
    after `authorized_at` -- the exact probe: "authorization expiring +10m
    admitted with evaluated_at +20m"."""
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-hsa-expiry"
    trigger_key = "trg-safe-hsa-expiry"
    _create_position_episode(db_path, position_episode_id=episode_id)
    # authorization_expires_at_us must be assigned at insertion time --
    # trg_safety_authorization_identity_immutable freezes expires_at (an
    # authorization-basis field) once the row exists, so it can never be
    # set via a later UPDATE. authorized_at_us is pinned explicitly too, so
    # the returned authorized_at_us and this fixture's own hsa_expires_at
    # agree with the persisted row exactly, not merely approximately.
    fixed_authorized_at_us = now_epoch_us()
    seed = _seed_hold_and_authorization(
        db_path,
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        authorized_at_us=fixed_authorized_at_us,
        authorization_expires_at_us=fixed_authorized_at_us + 10 * 60_000_000,
    )
    authorized_at = _epoch_us_to_datetime(seed["authorized_at_us"])
    hsa_expires_at = authorized_at + timedelta(minutes=10)
    conn = open_connection(db_path)

    store = _store(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=SAFETY_EXPIRES_AT,
    )
    conn.close()
    return {
        "db_path": db_path,
        "close_reservation_id": record.close_reservation_id,
        "authorized_at": authorized_at,
        "hsa_expires_at": hsa_expires_at,
        **seed,
    }


def test_admit_safety_authorized_admits_before_hsa_expiry_boundary(
    reserved_protective_stop_with_expiring_authorization,
):
    fixture = reserved_protective_stop_with_expiring_authorization
    _seed_consumption_evidence(
        fixture["db_path"],
        safety_authorization_id=fixture["safety_authorization_id"],
        close_reservation_id=fixture["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=fixture["quantity_scale"],
        quantity_increment_scaled=fixture["quantity_increment_scaled"],
        valid_seconds=900,
    )
    conn = open_connection(fixture["db_path"])
    store = _store(conn)
    record = store.admit_safety_authorized_close_reservation(
        fixture["close_reservation_id"],
        order_type=OrderType.STOP,
        stop_price=440.0,
        evaluated_at=fixture["authorized_at"] + timedelta(minutes=5),
    )
    assert record.state == "CLAIMED"
    conn.close()


def test_admit_safety_authorized_rejects_at_hsa_expiry_boundary_exactly(
    reserved_protective_stop_with_expiring_authorization,
):
    fixture = reserved_protective_stop_with_expiring_authorization
    conn = open_connection(fixture["db_path"])
    store = _store(conn)
    with pytest.raises(SafetyAuthorizationExpiredAtEvaluationError):
        store.admit_safety_authorized_close_reservation(
            fixture["close_reservation_id"],
            order_type=OrderType.STOP,
            stop_price=440.0,
            evaluated_at=fixture["hsa_expires_at"],
        )
    _assert_safety_admission_untouched(conn, fixture)
    conn.close()


def test_admit_safety_authorized_rejects_after_hsa_expiry_using_canonical_evaluated_at(
    reserved_protective_stop_with_expiring_authorization,
):
    """The exact reproduced probe: an authorization expiring +10m must be
    rejected when evaluated at +20m, regardless of what the ambient database
    clock reads at the moment the claim would be written."""
    fixture = reserved_protective_stop_with_expiring_authorization
    conn = open_connection(fixture["db_path"])
    store = _store(conn)
    with pytest.raises(SafetyAuthorizationExpiredAtEvaluationError):
        store.admit_safety_authorized_close_reservation(
            fixture["close_reservation_id"],
            order_type=OrderType.STOP,
            stop_price=440.0,
            evaluated_at=fixture["authorized_at"] + timedelta(minutes=20),
        )
    _assert_safety_admission_untouched(conn, fixture)
    conn.close()


def _assert_safety_admission_untouched(conn, fixture: dict) -> None:
    hsa_row = conn.execute(
        "SELECT state, consumed_at FROM hold_safety_authorizations "
        "WHERE safety_authorization_id = ?",
        (fixture["safety_authorization_id"],),
    ).fetchone()
    assert hsa_row["state"] == "AUTHORIZED"
    assert hsa_row["consumed_at"] is None
    cr_row = conn.execute(
        "SELECT state, expected_client_order_id, consumption_evidence_id "
        "FROM close_reservations WHERE close_reservation_id = ?",
        (fixture["close_reservation_id"],),
    ).fetchone()
    assert cr_row["state"] == "RESERVED"
    assert cr_row["expected_client_order_id"] is None
    assert cr_row["consumption_evidence_id"] is None
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None


# --------------------------------------------------------------------------
# CRITICAL 2: hardened order-spec validation before evidence is consumed
# --------------------------------------------------------------------------


def _assert_authorization_and_evidence_unconsumed(conn, reserved_protective_stop):
    hsa_row = conn.execute(
        "SELECT state, consumed_at FROM hold_safety_authorizations "
        "WHERE safety_authorization_id = ?",
        (reserved_protective_stop["safety_authorization_id"],),
    ).fetchone()
    assert hsa_row["state"] == "AUTHORIZED"
    assert hsa_row["consumed_at"] is None
    cr_row = conn.execute(
        "SELECT state, consumption_evidence_id FROM close_reservations "
        "WHERE close_reservation_id = ?",
        (reserved_protective_stop["close_reservation_id"],),
    ).fetchone()
    assert cr_row["state"] == "RESERVED"
    assert cr_row["consumption_evidence_id"] is None
    ev_row = conn.execute(
        "SELECT consumed_by_close_reservation_id FROM safety_consumption_evidence "
        "WHERE safety_authorization_id = ?",
        (reserved_protective_stop["safety_authorization_id"],),
    ).fetchone()
    assert ev_row["consumed_by_close_reservation_id"] is None
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None


@pytest.mark.parametrize(
    "hostile_stop_price",
    [True, False, float("nan"), float("inf"), float("-inf"), -1.0, 0.0, "440.0"],
)
def test_admit_safety_authorized_rejects_hostile_stop_price(
    reserved_protective_stop, hostile_stop_price
):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
    )
    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(OrderSpecificationInvalidError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.STOP,
            stop_price=hostile_stop_price,
            evaluated_at=_safety_evaluated_at(),
        )
    _assert_authorization_and_evidence_unconsumed(conn, reserved_protective_stop)
    conn.close()


def test_admit_safety_authorized_rejects_extra_limit_price_on_plain_stop(reserved_protective_stop):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
    )
    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(OrderSpecificationInvalidError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.STOP,
            stop_price=440.0,
            limit_price=439.0,
            evaluated_at=_safety_evaluated_at(),
        )
    _assert_authorization_and_evidence_unconsumed(conn, reserved_protective_stop)
    conn.close()


def test_admit_safety_authorized_rejects_hostile_limit_price(reserved_protective_stop):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
    )
    conn = open_connection(db_path)
    store = _store(conn)
    with pytest.raises(OrderSpecificationInvalidError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.STOP_LIMIT,
            stop_price=440.0,
            limit_price=True,
            evaluated_at=_safety_evaluated_at(),
        )
    _assert_authorization_and_evidence_unconsumed(conn, reserved_protective_stop)
    conn.close()


def test_admit_safety_authorized_sell_stop_limit_limit_above_stop_rejected(
    reserved_protective_stop,
):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
    )
    conn = open_connection(db_path)
    store = _store(conn)
    # hsa's own order_type is fixed 'stop' by the test fixture, so this
    # fails order-spec validation (limit above stop) before it could ever
    # reach the separate order_type-vs-authorization mismatch check.
    with pytest.raises(OrderSpecificationInvalidError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.STOP_LIMIT,
            stop_price=440.0,
            limit_price=441.0,
            evaluated_at=_safety_evaluated_at(),
        )
    _assert_authorization_and_evidence_unconsumed(conn, reserved_protective_stop)
    conn.close()


def test_admit_safety_authorized_sell_stop_limit_limit_equal_stop_accepted(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-sl"
    trigger_key = "trg-safe-sl"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path,
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        order_type="stop_limit",
    )
    conn = open_connection(db_path)
    store = _store(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=SAFETY_EXPIRES_AT,
    )
    conn.close()
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=seed["safety_authorization_id"],
        close_reservation_id=record.close_reservation_id,
        quantity=100_000_000,
        quantity_scale=seed["quantity_scale"],
        quantity_increment_scaled=seed["quantity_increment_scaled"],
    )
    conn = open_connection(db_path)
    store = _store(conn)
    admitted = store.admit_safety_authorized_close_reservation(
        record.close_reservation_id,
        order_type=OrderType.STOP_LIMIT,
        stop_price=440.0,
        limit_price=440.0,
        evaluated_at=_safety_evaluated_at(),
    )
    assert admitted.state == "CLAIMED"
    conn.close()


def test_admit_safety_authorized_plain_stop_unsupported_for_crypto(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-crypto"
    trigger_key = "trg-safe-crypto"
    _create_position_episode(db_path, position_episode_id=episode_id, symbol="BTC/USD")
    seed = _seed_hold_and_authorization(
        db_path,
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        symbol="BTC/USD",
    )
    conn = open_connection(db_path)
    store = _store(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=SAFETY_EXPIRES_AT,
    )
    with pytest.raises(UnsupportedOrderTypeForMarketError):
        store.admit_safety_authorized_close_reservation(
            record.close_reservation_id,
            order_type=OrderType.STOP,
            stop_price=440.0,
            evaluated_at=_safety_evaluated_at(),
        )
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


# --------------------------------------------------------------------------
# IMPORTANT 1 (safety path): close_reservations.expires_at boundary
# --------------------------------------------------------------------------


def test_admit_safety_authorized_expired_reservation_rejected_at_boundary(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-safe-exp"
    trigger_key = "trg-safe-exp"
    _create_position_episode(db_path, position_episode_id=episode_id)
    seed = _seed_hold_and_authorization(
        db_path, trigger_key=trigger_key, position_episode_id=episode_id
    )
    expires_at = datetime.now(UTC) + timedelta(seconds=1)
    conn = open_connection(db_path)
    store = _store(conn)
    record = store.create_safety_authorized_close_reservation(
        safety_authorization_id=seed["safety_authorization_id"],
        reservation_kind="protective_stop",
        granted_quantity=100_000_000,
        expires_at=expires_at,
    )
    with pytest.raises(CloseReservationExpiredError):
        store.admit_safety_authorized_close_reservation(
            record.close_reservation_id,
            order_type=OrderType.STOP,
            stop_price=440.0,
            evaluated_at=expires_at,
        )
    assert conn.execute("SELECT 1 FROM orders").fetchone() is None
    conn.close()


# --------------------------------------------------------------------------
# IMPORTANT 5: deterministic safety identity, reciprocal replay verification
# --------------------------------------------------------------------------


def test_admit_safety_authorized_canonical_identity_is_deterministic_not_ambient_clock(
    reserved_protective_stop,
):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
    )
    conn = open_connection(db_path)
    store = _store(conn)
    admitted = store.admit_safety_authorized_close_reservation(
        reserved_protective_stop["close_reservation_id"],
        order_type=OrderType.STOP,
        stop_price=440.0,
        evaluated_at=_safety_evaluated_at(),
    )
    order_row = conn.execute(
        "SELECT canonical_identity FROM orders WHERE client_order_id = ?",
        (admitted.claimed_client_order_id,),
    ).fetchone()
    expected_identity = "|".join(
        [
            STRATEGY_ID,
            SYMBOL,
            "sell",
            "safety_authorization",
            reserved_protective_stop["safety_authorization_id"],
        ]
    )
    assert order_row["canonical_identity"] == expected_identity
    conn.close()


def test_admit_safety_authorized_replay_detects_corrupted_authorization_link(
    reserved_protective_stop,
):
    db_path = reserved_protective_stop["db_path"]
    _seed_consumption_evidence(
        db_path,
        safety_authorization_id=reserved_protective_stop["safety_authorization_id"],
        close_reservation_id=reserved_protective_stop["close_reservation_id"],
        quantity=100_000_000,
        quantity_scale=reserved_protective_stop["quantity_scale"],
        quantity_increment_scaled=reserved_protective_stop["quantity_increment_scaled"],
    )
    conn = open_connection(db_path)
    store = _store(conn)
    store.admit_safety_authorized_close_reservation(
        reserved_protective_stop["close_reservation_id"],
        order_type=OrderType.STOP,
        stop_price=440.0,
        evaluated_at=_safety_evaluated_at(),
    )
    # No code path through this module's own API can ever corrupt a
    # CONSUMED authorization's reciprocal link -- trg_safety_authorization_
    # terminal_immutable makes the row fully immutable once terminal. This
    # drops that one trigger (the same technique test_admission_phase7b_
    # schema.py already uses to simulate an otherwise-unreachable bypass)
    # to prove the replay's own Python-side reciprocal check still fails
    # closed against storage-level corruption the schema alone can't
    # happen to prevent forever.
    conn.execute("DROP TRIGGER trg_safety_authorization_terminal_immutable")
    conn.execute(
        "UPDATE hold_safety_authorizations SET consumed_at = consumed_at + 1 "
        "WHERE safety_authorization_id = ?",
        (reserved_protective_stop["safety_authorization_id"],),
    )
    conn.commit()
    with pytest.raises(IdentityConflictError):
        store.admit_safety_authorized_close_reservation(
            reserved_protective_stop["close_reservation_id"],
            order_type=OrderType.STOP,
            stop_price=440.0,
            evaluated_at=_safety_evaluated_at(),
        )
    conn.close()


# --------------------------------------------------------------------------
# python -O
# --------------------------------------------------------------------------


def test_domain_exceptions_survive_python_dash_o(tmp_path):
    """Runs a real remediation exercise (not-found, hostile order-spec
    input, no-mutation rollback, expiry, and idempotent replay) under
    `python -O`, so a stray bare `assert` anywhere in the checked behavior
    (which `-O` strips into a no-op) can never silently pass. Every check
    below is an explicit `if`/`raise RuntimeError` — never a bare `assert`
    — and the script's own top-level `except` clause reports an unexpected
    exception's full type/message before propagating a nonzero exit."""
    script = textwrap.dedent("""
        import sys
        sys.path.insert(0, {src!r})
        sys.path.insert(0, {tests_dir!r})

        from datetime import UTC, datetime, timedelta
        from pathlib import Path

        import decimal

        from tradebot.core.models import OrderType
        from tradebot.core.sqlite_util import open_connection
        from tradebot.execution.admission.phase7b_close_reservation_models import (
            CloseReservationExpiredError,
            CloseReservationNotFoundError,
            IncoherentBrokerEvidenceError,
            InsufficientClosableQuantityError,
            NoBrokerLongHoldingForCloseError,
            OrderSpecificationInvalidError,
            Phase7CCloseReservationError,
        )
        from tradebot.execution.admission.phase7b_close_reservation_store import (
            Phase7BCloseReservationStore,
        )
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.schema import init_schema

        import test_phase7b_close_reservation_admission as fixtures

        def require(condition, message):
            if not condition:
                raise RuntimeError("FAILED: " + message)

        require(
            issubclass(CloseReservationNotFoundError, Phase7CCloseReservationError),
            "CloseReservationNotFoundError must subclass Phase7CCloseReservationError",
        )

        db_path = Path({db_path!r})
        conn = open_connection(db_path)
        init_schema(conn)
        migrate_phase7b_schema(conn)
        broker = fixtures._ample_broker()
        store = Phase7BCloseReservationStore(conn, broker)

        # -- not found --
        try:
            store.admit_ordinary_close_reservation(
                "does-not-exist",
                evaluated_at=fixtures.EVALUATED_AT,
            )
            raise RuntimeError("FAILED: expected CloseReservationNotFoundError")
        except CloseReservationNotFoundError:
            pass

        # -- ordinary path: zero broker holding is a deterministic no-op/reject --
        episode_id = "ep-o"
        trigger_key = "trg-o"
        fixtures._create_position_episode(db_path, position_episode_id=episode_id)
        fixtures._seed_envelope(db_path, trigger_key=trigger_key)
        ordinary = store.create_strategy_exit_reservation(
            trigger_key=trigger_key,
            position_episode_id=episode_id,
            strategy_id=fixtures.STRATEGY_ID,
            symbol=fixtures.SYMBOL,
            quantity_scale=6,
            granted_quantity=100_000_000,
            expires_at=fixtures.EXPIRES_AT,
        )
        broker.positions = ()
        try:
            store.admit_ordinary_close_reservation(
                ordinary.close_reservation_id,
                evaluated_at=fixtures.EVALUATED_AT,
            )
            raise RuntimeError("FAILED: expected NoBrokerLongHoldingForCloseError")
        except NoBrokerLongHoldingForCloseError:
            pass
        row = conn.execute(
            "SELECT state, expected_client_order_id FROM close_reservations "
            "WHERE close_reservation_id = ?",
            (ordinary.close_reservation_id,),
        ).fetchone()
        require(row["state"] == "RESERVED", "zero-holding rejection must not mutate state")
        require(
            row["expected_client_order_id"] is None,
            "zero-holding rejection must not assign identity",
        )
        require(
            conn.execute("SELECT 1 FROM orders").fetchone() is None,
            "zero-holding rejection must create no order row",
        )

        # -- ordinary path: insufficient closable quantity (partial broker holding) --
        broker.positions = (fixtures._long_position(quantity=1.0),)
        try:
            store.admit_ordinary_close_reservation(
                ordinary.close_reservation_id,
                evaluated_at=fixtures.EVALUATED_AT,
            )
            raise RuntimeError("FAILED: expected InsufficientClosableQuantityError")
        except InsufficientClosableQuantityError:
            pass
        require(
            conn.execute("SELECT 1 FROM orders").fetchone() is None,
            "insufficient-quantity rejection must create no order row",
        )

        # -- ordinary path: expired reservation is rejected before any mutation --
        trigger_key_exp = "trg-o-exp"
        episode_id_exp = "ep-o-exp"
        fixtures._create_position_episode(
            db_path,
            position_episode_id=episode_id_exp,
            opened_at=datetime(2026, 7, 2, tzinfo=UTC),
        )
        fixtures._seed_envelope(db_path, trigger_key=trigger_key_exp)
        expired = store.create_strategy_exit_reservation(
            trigger_key=trigger_key_exp,
            position_episode_id=episode_id_exp,
            strategy_id=fixtures.STRATEGY_ID,
            symbol=fixtures.SYMBOL,
            quantity_scale=6,
            granted_quantity=100_000_000,
            expires_at=fixtures.DECISION_TIME + timedelta(minutes=1),
        )
        broker.positions = (fixtures._long_position(),)
        try:
            store.admit_ordinary_close_reservation(
                expired.close_reservation_id,
                evaluated_at=fixtures.DECISION_TIME + timedelta(minutes=1),
            )
            raise RuntimeError("FAILED: expected CloseReservationExpiredError at the boundary")
        except CloseReservationExpiredError:
            pass

        # -- ordinary path: successful admission, then idempotent replay --
        broker.positions = (fixtures._long_position(),)
        admitted_first = store.admit_ordinary_close_reservation(
            ordinary.close_reservation_id,
            evaluated_at=fixtures.EVALUATED_AT,
        )
        broker.positions = ()
        admitted_second = store.admit_ordinary_close_reservation(
            ordinary.close_reservation_id,
            evaluated_at=fixtures.EVALUATED_AT + timedelta(days=365),
        )
        require(
            admitted_first.claimed_client_order_id == admitted_second.claimed_client_order_id,
            "ordinary replay must be idempotent regardless of updated evidence/evaluated_at",
        )

        # -- ordinary path: incoherent broker evidence is refused before any transaction --
        episode_id_incoh = "ep-o-incoh"
        trigger_key_incoh = "trg-o-incoh"
        fixtures._create_position_episode(
            db_path,
            position_episode_id=episode_id_incoh,
            opened_at=datetime(2026, 7, 4, tzinfo=UTC),
        )
        fixtures._seed_envelope(db_path, trigger_key=trigger_key_incoh)
        incoherent_reservation = store.create_strategy_exit_reservation(
            trigger_key=trigger_key_incoh,
            position_episode_id=episode_id_incoh,
            strategy_id=fixtures.STRATEGY_ID,
            symbol=fixtures.SYMBOL,
            quantity_scale=6,
            granted_quantity=100_000_000,
            expires_at=fixtures.EXPIRES_AT,
        )
        alternating_broker = fixtures._flat_then_long_alternating_broker()
        incoherent_store = Phase7BCloseReservationStore(conn, alternating_broker)
        try:
            incoherent_store.admit_ordinary_close_reservation(
                incoherent_reservation.close_reservation_id,
                evaluated_at=fixtures.EVALUATED_AT,
            )
            raise RuntimeError("FAILED: expected IncoherentBrokerEvidenceError")
        except IncoherentBrokerEvidenceError:
            pass
        row = conn.execute(
            "SELECT state, expected_client_order_id FROM close_reservations "
            "WHERE close_reservation_id = ?",
            (incoherent_reservation.close_reservation_id,),
        ).fetchone()
        require(
            row["state"] == "RESERVED",
            "incoherent broker evidence must not mutate reservation state",
        )
        require(
            row["expected_client_order_id"] is None,
            "incoherent broker evidence must not assign identity",
        )

        # -- ordinary path: hostile low-precision Decimal context still computes the exact
        # fractional SELL aggregate, both rejecting an oversell and admitting exactly at
        # the true boundary. A distinct symbol (GLD, not SPY) isolates this from every
        # other SPY reservation this script has already created above -- the symbol-wide
        # closable-quantity authority (CRITICAL 2) would otherwise also count those. --
        prec_symbol = "GLD"
        episode_id_prec = "ep-o-prec"
        trigger_key_prec = "trg-o-prec"
        fixtures._create_position_episode(
            db_path,
            position_episode_id=episode_id_prec,
            symbol=prec_symbol,
            opened_at=datetime(2026, 7, 5, tzinfo=UTC),
        )
        fixtures._seed_envelope(db_path, trigger_key=trigger_key_prec, symbol=prec_symbol)
        prec_reservation_reject = store.create_strategy_exit_reservation(
            trigger_key=trigger_key_prec,
            position_episode_id=episode_id_prec,
            strategy_id=fixtures.STRATEGY_ID,
            symbol=prec_symbol,
            quantity_scale=6,
            granted_quantity=1_000_000,
            expires_at=fixtures.EXPIRES_AT,
        )
        fixtures._seed_journal_order(
            db_path,
            client_order_id="opt-prec-journal-1",
            symbol=prec_symbol,
            quantity=0.6,
            status="submitted",
        )
        prec_broker = fixtures._broker(
            positions=(fixtures._long_position(prec_symbol, quantity=2.1),),
            open_orders=(
                fixtures._sell_order("opt-prec-broker-1", symbol=prec_symbol, quantity=0.6),
            ),
        )
        prec_store = Phase7BCloseReservationStore(conn, prec_broker)
        with decimal.localcontext() as ctx:
            ctx.prec = 1
            for trap in decimal.Context().traps:
                ctx.traps[trap] = True
            try:
                prec_store.admit_ordinary_close_reservation(
                    prec_reservation_reject.close_reservation_id,
                    evaluated_at=fixtures.EVALUATED_AT,
                )
                raise RuntimeError(
                    "FAILED: expected InsufficientClosableQuantityError under hostile precision"
                )
            except InsufficientClosableQuantityError:
                pass
        row = conn.execute(
            "SELECT state FROM close_reservations WHERE close_reservation_id = ?",
            (prec_reservation_reject.close_reservation_id,),
        ).fetchone()
        require(row["state"] == "RESERVED", "hostile-precision rejection must not mutate state")

        # A second, distinct symbol (QQQ) isolates the equality-boundary probe from the
        # first (rejected, still-RESERVED) GLD reservation above -- which, being still
        # active, would otherwise itself count as further symbol-wide GLD exposure.
        prec_symbol2 = "QQQ"
        episode_id_prec2 = "ep-o-prec2"
        trigger_key_prec2 = "trg-o-prec2"
        fixtures._create_position_episode(
            db_path,
            position_episode_id=episode_id_prec2,
            symbol=prec_symbol2,
            opened_at=datetime(2026, 7, 6, tzinfo=UTC),
        )
        fixtures._seed_envelope(db_path, trigger_key=trigger_key_prec2, symbol=prec_symbol2)
        prec_reservation_boundary = store.create_strategy_exit_reservation(
            trigger_key=trigger_key_prec2,
            position_episode_id=episode_id_prec2,
            strategy_id=fixtures.STRATEGY_ID,
            symbol=prec_symbol2,
            quantity_scale=6,
            granted_quantity=900_000,
            expires_at=fixtures.EXPIRES_AT,
        )
        fixtures._seed_journal_order(
            db_path,
            client_order_id="opt-prec-journal-2",
            symbol=prec_symbol2,
            quantity=0.6,
            status="submitted",
        )
        prec_broker2 = fixtures._broker(
            positions=(fixtures._long_position(prec_symbol2, quantity=2.1),),
            open_orders=(
                fixtures._sell_order("opt-prec-broker-2", symbol=prec_symbol2, quantity=0.6),
            ),
        )
        prec_store2 = Phase7BCloseReservationStore(conn, prec_broker2)
        with decimal.localcontext() as ctx:
            ctx.prec = 1
            for trap in decimal.Context().traps:
                ctx.traps[trap] = True
            admitted_boundary = prec_store2.admit_ordinary_close_reservation(
                prec_reservation_boundary.close_reservation_id,
                evaluated_at=fixtures.EVALUATED_AT,
            )
        require(
            admitted_boundary.state == "CLAIMED",
            "exact fractional boundary must admit under hostile precision",
        )

        # -- safety-authorized path: hostile order-spec input never consumes evidence --
        episode_id_s = "ep-s"
        trigger_key_s = "trg-s"
        fixtures._create_position_episode(
            db_path,
            position_episode_id=episode_id_s,
            opened_at=datetime(2026, 7, 3, tzinfo=UTC),
        )
        seed = fixtures._seed_hold_and_authorization(
            db_path, trigger_key=trigger_key_s, position_episode_id=episode_id_s
        )
        safety_reservation = store.create_safety_authorized_close_reservation(
            safety_authorization_id=seed["safety_authorization_id"],
            reservation_kind="protective_stop",
            granted_quantity=100_000_000,
            expires_at=fixtures.SAFETY_EXPIRES_AT,
        )
        fixtures._seed_consumption_evidence(
            db_path,
            safety_authorization_id=seed["safety_authorization_id"],
            close_reservation_id=safety_reservation.close_reservation_id,
            quantity=100_000_000,
            quantity_scale=seed["quantity_scale"],
            quantity_increment_scaled=seed["quantity_increment_scaled"],
        )

        for hostile_stop_price in (True, float("nan"), float("inf"), -1.0, 0.0):
            try:
                store.admit_safety_authorized_close_reservation(
                    safety_reservation.close_reservation_id,
                    order_type=OrderType.STOP,
                    stop_price=hostile_stop_price,
                    evaluated_at=fixtures._safety_evaluated_at(),
                )
                raise RuntimeError(
                    "FAILED: expected OrderSpecificationInvalidError for "
                    + repr(hostile_stop_price)
                )
            except OrderSpecificationInvalidError:
                pass

        hsa_row = conn.execute(
            "SELECT state, consumed_at FROM hold_safety_authorizations "
            "WHERE safety_authorization_id = ?",
            (seed["safety_authorization_id"],),
        ).fetchone()
        require(
            hsa_row["state"] == "AUTHORIZED" and hsa_row["consumed_at"] is None,
            "hostile order-spec input must leave the safety authorization unconsumed",
        )
        cr_row = conn.execute(
            "SELECT state, consumption_evidence_id FROM close_reservations "
            "WHERE close_reservation_id = ?",
            (safety_reservation.close_reservation_id,),
        ).fetchone()
        require(
            cr_row["state"] == "RESERVED" and cr_row["consumption_evidence_id"] is None,
            "hostile order-spec input must leave the close reservation unclaimed",
        )
        ev_row = conn.execute(
            "SELECT consumed_by_close_reservation_id FROM safety_consumption_evidence "
            "WHERE safety_authorization_id = ?",
            (seed["safety_authorization_id"],),
        ).fetchone()
        require(
            ev_row["consumed_by_close_reservation_id"] is None,
            "hostile order-spec input must leave the consumption evidence unconsumed",
        )

        # -- safety-authorized path: successful admission, then idempotent replay --
        admitted_safety_first = store.admit_safety_authorized_close_reservation(
            safety_reservation.close_reservation_id,
            order_type=OrderType.STOP,
            stop_price=440.0,
            evaluated_at=fixtures._safety_evaluated_at(),
        )
        admitted_safety_second = store.admit_safety_authorized_close_reservation(
            safety_reservation.close_reservation_id,
            order_type=OrderType.STOP,
            stop_price=440.0,
            evaluated_at=fixtures._safety_evaluated_at() + timedelta(days=365),
        )
        require(
            admitted_safety_first.claimed_client_order_id
            == admitted_safety_second.claimed_client_order_id,
            "safety-authorized replay must be idempotent regardless of evaluated_at",
        )

        conn.close()
        print("OK")
        """).format(
        src=str(Path(__file__).resolve().parents[1] / "src"),
        tests_dir=str(Path(__file__).resolve().parent),
        db_path=str(tmp_path / "opt_journal.sqlite3"),
    )
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout


########################################################################
# pending_entry_partial_close — creation
########################################################################


def test_create_pending_entry_partial_close_success(tmp_path):
    """Binds deterministically to the parent: strategy_id, symbol,
    quantity_scale, and position_episode_id are all read from the parent
    entry reservation, never caller-supplied. The computed granted_quantity
    is exactly the parent's own filled quantity when broker holding exactly
    matches it and no other obligation competes — the exact-equality
    boundary, admitted in full, never rounded or partially granted."""
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    record = _create_pending_partial_close(conn, broker, parent, db_path=db_path)

    assert record.state == "RESERVED"
    assert record.reservation_kind == "pending_entry_partial_close"
    assert record.parent_entry_reservation_id == parent["entry_reservation_id"]
    assert record.position_episode_id == parent["position_episode_id"]
    assert record.strategy_id == parent["strategy_id"]
    assert record.symbol == parent["symbol"]
    assert record.requested_quantity == parent["filled_quantity"]
    assert record.granted_quantity == parent["filled_quantity"]
    assert record.remaining_quantity == parent["filled_quantity"]
    conn.close()


def test_create_pending_entry_partial_close_is_idempotent(tmp_path):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    first = _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    second = _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    assert first.close_reservation_id == second.close_reservation_id
    conn.close()


def test_create_pending_entry_partial_close_claimed_replay_survives_parent_filled(tmp_path):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    store = Phase7BCloseReservationStore(conn, broker)
    reserved = _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    claimed = store.admit_pending_entry_partial_close_reservation(
        reserved.close_reservation_id,
        evaluated_at=parent["decision_time"] + timedelta(minutes=1),
    )
    conn.execute(
        "UPDATE entry_reservations SET state = 'FILLED', "
        "filled_quantity = original_quantity, remaining_quantity = 0 "
        "WHERE entry_reservation_id = ?",
        (parent["entry_reservation_id"],),
    )
    conn.commit()

    replay = _create_pending_partial_close(conn, broker, parent, db_path=db_path)

    assert replay == claimed
    assert conn.execute("SELECT COUNT(*) FROM orders WHERE side = 'sell'").fetchone()[0] == 1
    conn.close()


@pytest.mark.parametrize(
    ("mutation", "expected_error"),
    (
        ("quantity_scale = quantity_scale + 1", ParentEntryReservationMismatchError),
        ("requested_quantity = requested_quantity + 1", ReservationPersistenceInvariantError),
        (
            "requested_quantity = requested_quantity + 1, "
            "granted_quantity = granted_quantity + 1, remaining_quantity = remaining_quantity + 1",
            CloseReservationBasisMismatchError,
        ),
    ),
)
def test_create_pending_entry_partial_close_replay_rejects_corrupt_economic_basis(
    tmp_path, mutation, expected_error
):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    record = _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    conn.execute(
        f"UPDATE close_reservations SET {mutation} WHERE close_reservation_id = ?",
        (record.close_reservation_id,),
    )
    conn.commit()

    with pytest.raises(expected_error):
        _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    conn.close()


def test_create_pending_entry_partial_close_conflicting_replay_raises_basis_mismatch(tmp_path):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    with pytest.raises(CloseReservationBasisMismatchError):
        _create_pending_partial_close(
            conn, broker, parent, db_path=db_path, expires_at=EXPIRES_AT + timedelta(days=1)
        )
    conn.close()


def test_create_pending_entry_partial_close_zero_fill_raises(tmp_path):
    """`entry_reservations.filled_quantity` is never trusted for this
    (module docstring: no production writer updates it) -- the parent's
    persisted evidence shows a real 60-share fill, but the *freshly
    acquired broker evidence* itself reports zero, which is what this call
    must actually reject against."""
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    zero_fill_order = _partial_fill_buy_order(
        parent["client_order_id"], quantity=100.0, filled_quantity=0.0
    )
    broker = _FakeBroker(positions=(), open_orders=(zero_fill_order,))
    with pytest.raises(ZeroFillError):
        _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    assert conn.execute("SELECT 1 FROM close_reservations").fetchone() is None
    conn.close()


def test_create_pending_entry_partial_close_parent_not_found_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    _seed_bare_trigger(db_path, trigger_key="trg-partial-orphan")
    store = Phase7BCloseReservationStore(conn, _ample_broker())
    with pytest.raises(ParentEntryReservationNotFoundError):
        store.create_pending_entry_partial_close_reservation(
            trigger_key="trg-partial-orphan",
            parent_entry_reservation_id="does-not-exist",
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_pending_entry_partial_close_terminal_parent_state_raises(tmp_path):
    """A FILLED parent belongs to the ordinary strategy_exit path, not
    pending_entry_partial_close — the entry itself has already reached a
    terminal state."""
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    conn.execute(
        "UPDATE entry_reservations SET state = 'FILLED', filled_quantity = original_quantity, "
        "remaining_quantity = 0 WHERE entry_reservation_id = ?",
        (parent["entry_reservation_id"],),
    )
    conn.commit()
    broker = _partial_broker(parent)
    with pytest.raises(ParentEntryReservationNotEligibleError):
        _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    conn.close()


def test_create_pending_entry_partial_close_unclaimed_parent_raises(tmp_path):
    """A still-RESERVED parent has no order at all yet — nothing has
    filled."""
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-unclaimed-1"
    trigger_key = "trg-entry-unclaimed-1"
    _seed_envelope(
        db_path,
        trigger_key=trigger_key,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        action=SignalAction.ENTER_LONG.value,
    )
    admission_store = AdmissionStore(db_path=db_path)
    admission_store.t1_decision_and_initial_reservation(
        trigger_key=trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": entry_reservation_id,
            "position_episode_id": None,
            "strategy_id": STRATEGY_ID,
            "symbol": SYMBOL,
            "quantity_scale": 6,
            "price_scale": 2,
            "money_scale": 2,
            "original_quantity": 100_000_000,
            "max_limit_price": 10_000,
            "original_notional": 1_000_000,
            "original_risk_amount": 10_000,
            "expires_at": (datetime.now(UTC) + timedelta(days=1)).isoformat(),
        },
    )
    conn = open_connection(db_path)
    _seed_bare_trigger(db_path, trigger_key="trg-partial-unclaimed")
    store = Phase7BCloseReservationStore(conn, _ample_broker())
    with pytest.raises(ParentEntryReservationNotEligibleError):
        store.create_pending_entry_partial_close_reservation(
            trigger_key="trg-partial-unclaimed",
            parent_entry_reservation_id=entry_reservation_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_pending_entry_partial_close_strategy_mismatch_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    _seed_bare_trigger(db_path, trigger_key="trg-partial-mismatch")
    store = Phase7BCloseReservationStore(conn, _partial_broker(parent))
    with pytest.raises(ParentEntryReservationMismatchError):
        store.create_pending_entry_partial_close_reservation(
            trigger_key="trg-partial-mismatch",
            parent_entry_reservation_id=parent["entry_reservation_id"],
            strategy_id="some_other_strategy",
            symbol=parent["symbol"],
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_pending_entry_partial_close_symbol_mismatch_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    _seed_bare_trigger(db_path, trigger_key="trg-partial-symbol-mismatch")
    store = Phase7BCloseReservationStore(conn, _partial_broker(parent))
    with pytest.raises(ParentEntryReservationMismatchError):
        store.create_pending_entry_partial_close_reservation(
            trigger_key="trg-partial-symbol-mismatch",
            parent_entry_reservation_id=parent["entry_reservation_id"],
            strategy_id=parent["strategy_id"],
            symbol="QQQ",
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_pending_entry_partial_close_episode_not_linked_raises(tmp_path):
    """The parent is CLAIMED and PARTIALLY_FILLED but no position_episodes
    row has been opened for it yet — position_episode_id remains NULL.
    Never caller-suppliable; this call cannot invent one."""
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-no-episode-1"
    trigger_key = "trg-entry-no-episode-1"
    _seed_envelope(
        db_path,
        trigger_key=trigger_key,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        action=SignalAction.ENTER_LONG.value,
    )
    admission_store = AdmissionStore(db_path=db_path)
    admission_store.t1_decision_and_initial_reservation(
        trigger_key=trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": entry_reservation_id,
            "position_episode_id": None,
            "strategy_id": STRATEGY_ID,
            "symbol": SYMBOL,
            "quantity_scale": 6,
            "price_scale": 2,
            "money_scale": 2,
            "original_quantity": 100_000_000,
            "max_limit_price": 10_000,
            "original_notional": 1_000_000,
            "original_risk_amount": 10_000,
            "expires_at": (datetime.now(UTC) + timedelta(days=1)).isoformat(),
        },
    )
    conn = open_connection(db_path)
    entry_store = Phase7BEntryReservationStore(conn)
    entry_record = entry_store.admit_entry_reservation(entry_reservation_id)
    conn.execute(
        "UPDATE entry_reservations SET state = 'SUBMITTED' WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    )
    conn.execute(
        "UPDATE entry_reservations SET state = 'PARTIALLY_FILLED', filled_quantity = 60000000, "
        "remaining_quantity = 40000000 WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    )
    conn.commit()
    _seed_bare_trigger(db_path, trigger_key="trg-partial-no-episode")
    broker = _FakeBroker(
        positions=(_long_position(SYMBOL, quantity=60.0),),
        open_orders=(
            _partial_fill_buy_order(
                entry_record.claimed_client_order_id, quantity=100.0, filled_quantity=60.0
            ),
        ),
    )
    store = Phase7BCloseReservationStore(conn, broker)
    with pytest.raises(ParentEntryReservationEpisodeNotLinkedError):
        store.create_pending_entry_partial_close_reservation(
            trigger_key="trg-partial-no-episode",
            parent_entry_reservation_id=entry_reservation_id,
            strategy_id=STRATEGY_ID,
            symbol=SYMBOL,
            expires_at=EXPIRES_AT,
        )
    conn.close()


def test_create_pending_entry_partial_close_episode_not_open_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    conn.execute(
        "UPDATE position_episodes SET state = 'CLOSED', closed_at = ? "
        "WHERE position_episode_id = ?",
        (datetime.now(UTC).isoformat(), parent["position_episode_id"]),
    )
    conn.commit()
    broker = _partial_broker(parent)
    with pytest.raises(PositionEpisodeNotOpenError):
        _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    conn.close()


def test_create_pending_entry_partial_close_rejects_parent_price_scale_mismatch(tmp_path):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)

    with pytest.raises(ParentEntryReservationMismatchError):
        _create_pending_partial_close(
            conn,
            _partial_broker(parent),
            parent,
            db_path=db_path,
            price_scale=3,
        )

    assert conn.execute("SELECT 1 FROM close_reservations").fetchone() is None
    conn.close()


def test_create_pending_entry_partial_close_rejects_episode_quantity_scale_mismatch(tmp_path):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    conn.execute(
        "UPDATE position_episodes SET quantity_scale = quantity_scale + 1 "
        "WHERE position_episode_id = ?",
        (parent["position_episode_id"],),
    )
    conn.commit()

    with pytest.raises(ParentEntryReservationMismatchError):
        _create_pending_partial_close(conn, _partial_broker(parent), parent, db_path=db_path)

    assert conn.execute("SELECT 1 FROM close_reservations").fetchone() is None
    conn.close()


def test_create_pending_entry_partial_close_parent_envelope_action_mismatch_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    # Corrupts the parent's own envelope after real production admission
    # already required ENTER_LONG at claim time (module docstring
    # precedent: intentionally exercising mismatched evidence post hoc).
    _seed_envelope(
        db_path,
        trigger_key=parent["entry_trigger_key"],
        strategy_id=parent["strategy_id"],
        symbol=parent["symbol"],
        decision_time_text=parent["decision_time"].isoformat(),
        action=SignalAction.EXIT_LONG.value,
    )
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    with pytest.raises(ParentEntryEnvelopeActionMismatchError):
        _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    conn.close()


def test_create_pending_entry_partial_close_order_not_found_raises(tmp_path):
    """The parent's claimed order is already fully terminal (FILLED) at
    both broker and journal -- no live partial-fill evidence remains."""
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    conn.execute(
        "UPDATE orders SET status = 'filled', filled_quantity = 100.0 WHERE client_order_id = ?",
        (parent["client_order_id"],),
    )
    conn.commit()
    broker = _FakeBroker(
        positions=(_long_position(parent["symbol"], quantity=100.0),), open_orders=()
    )
    with pytest.raises(ParentEntryOrderNotFoundError):
        _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    conn.close()


def test_parent_fill_and_available_scaled_rejects_nonfinite_filled_quantity():
    """A NaN/Infinity `filled_quantity` cannot reach this function through
    the real production acquisition path -- `core.portfolio_snapshot.
    compute_account_snapshot_identity` itself already rejects it earlier,
    inside `BrokerEvidenceAdapter.acquire()` (json.dumps(...,
    allow_nan=False)), exactly mirroring `_live_sell_order_exposure_scaled`'s
    own equivalent proof. This proves `_parent_fill_and_available_scaled`
    itself still fails closed (ParentOrderEvidenceInvalidError) directly, as
    genuine defense-in-depth rather than a reachability assumption."""
    hostile_order = _partial_fill_buy_order(
        "tb-parent-hostile", quantity=100.0, filled_quantity=float("nan")
    )
    snapshot = SimpleNamespace(nonterminal_orders=(hostile_order,))
    parent_row = {
        "entry_reservation_id": "er-hostile",
        "claimed_client_order_id": "tb-parent-hostile",
        "symbol": SYMBOL,
        "quantity_scale": 6,
    }
    with pytest.raises(ParentOrderEvidenceInvalidError):
        _parent_fill_and_available_scaled(
            None, snapshot, parent_row, exclude_close_reservation_id=""
        )


def test_parent_fill_and_available_scaled_rejects_filled_exceeding_quantity():
    """Reached only via a `model_copy(update=...)` bypass of `Order`'s own
    validator, exactly mirroring `_live_sell_order_exposure_scaled`'s own
    equivalent proof — `Order` itself blocks constructing this shape
    ordinarily."""
    order = _partial_fill_buy_order(
        "tb-parent-overfilled", quantity=10.0, filled_quantity=10.0
    ).model_copy(update={"filled_quantity": 20.0})
    snapshot = SimpleNamespace(nonterminal_orders=(order,))
    parent_row = {
        "entry_reservation_id": "er-overfilled",
        "claimed_client_order_id": "tb-parent-overfilled",
        "symbol": SYMBOL,
        "quantity_scale": 6,
    }
    with pytest.raises(ParentOrderEvidenceInvalidError):
        _parent_fill_and_available_scaled(
            None, snapshot, parent_row, exclude_close_reservation_id=""
        )


def test_create_pending_entry_partial_close_no_broker_long_holding_raises(tmp_path):
    """A flat broker holding despite the parent's order showing a positive
    fill is a genuine evidence contradiction — refused outright, exactly
    like the ordinary strategy_exit path's own zero-holding rejection."""
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    broker = _partial_broker(parent, broker_long_quantity=0.0)
    with pytest.raises(NoBrokerLongHoldingForCloseError):
        _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    conn.close()


def test_create_pending_entry_partial_close_no_closable_quantity_when_symbol_wide_committed(
    tmp_path,
):
    """CRITICAL 2's symbol-wide cap: an already-outstanding strategy_exit
    reservation for the same symbol already consumes the entire broker
    holding, leaving nothing for a new pending_entry_partial_close request
    even though the parent's own fill is nonzero."""
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    episode_id_other = "ep-other-exit"
    trigger_other = "trg-other-exit"
    _create_position_episode(
        db_path, position_episode_id=episode_id_other, opened_at=datetime(2026, 7, 1, tzinfo=UTC)
    )
    _seed_envelope(db_path, trigger_key=trigger_other)
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    store = Phase7BCloseReservationStore(conn, broker)
    store.create_strategy_exit_reservation(
        trigger_key=trigger_other,
        position_episode_id=episode_id_other,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=60_000_000,
        expires_at=EXPIRES_AT,
    )
    with pytest.raises(NoClosableQuantityForPendingEntryPartialCloseError):
        _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    conn.close()


def test_create_pending_entry_partial_close_parent_fill_fully_reserved_raises(tmp_path):
    """A second pending_entry_partial_close request against the same parent
    finds nothing left: the first already claimed the parent's entire
    filled quantity."""
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    _create_pending_partial_close(
        conn, broker, parent, db_path=db_path, close_trigger_key="trg-partial-close-first"
    )
    with pytest.raises(ParentFillFullyReservedError):
        _create_pending_partial_close(
            conn, broker, parent, db_path=db_path, close_trigger_key="trg-partial-close-second"
        )
    conn.close()


def test_create_pending_entry_partial_close_rejects_incoherent_broker_evidence(tmp_path):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    _seed_bare_trigger(db_path, trigger_key="trg-partial-incoherent")
    alternating = _alternating_partial_broker(parent)
    store = Phase7BCloseReservationStore(conn, alternating)
    with pytest.raises(IncoherentBrokerEvidenceError):
        store.create_pending_entry_partial_close_reservation(
            trigger_key="trg-partial-incoherent",
            parent_entry_reservation_id=parent["entry_reservation_id"],
            strategy_id=parent["strategy_id"],
            symbol=parent["symbol"],
            expires_at=EXPIRES_AT,
        )
    assert conn.execute("SELECT 1 FROM close_reservations").fetchone() is None
    conn.close()


def test_create_pending_entry_partial_close_hostile_low_precision_context_exact(tmp_path):
    """Fractional shares, exact boundary, under a hostile prec=1 all-traps
    Decimal context: the computed granted_quantity is still exact, never
    silently rounded by the ambient context."""
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(
        db_path, quantity_scale=6, original_quantity=1_000_000, filled_quantity=600_000
    )
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    with _hostile_decimal_context():
        record = _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    assert record.granted_quantity == 600_000
    conn.close()


########################################################################
# pending_entry_partial_close — admission
########################################################################


def _reserved_partial(tmp_path, **seed_kwargs):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path, **seed_kwargs)
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    record = _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    conn.close()
    return db_path, parent, record


def test_admit_pending_entry_partial_close_success(tmp_path):
    db_path, parent, record = _reserved_partial(tmp_path)
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    store = Phase7BCloseReservationStore(conn, broker)
    admitted = store.admit_pending_entry_partial_close_reservation(
        record.close_reservation_id, evaluated_at=parent["decision_time"] + timedelta(minutes=1)
    )
    assert admitted.state == "CLAIMED"
    expected_client_order_id = generate_client_order_id(
        parent["strategy_id"], parent["symbol"], OrderSide.SELL, parent["decision_time"]
    )
    assert admitted.claimed_client_order_id == expected_client_order_id
    assert admitted.expected_client_order_id == expected_client_order_id
    assert admitted.client_order_id_scheme == "strategy_signal_v1"
    assert admitted.identity_source_type == "trigger_signal_envelope"
    # Bound to the *parent's* trigger_key, never the close reservation's own.
    assert admitted.identity_source_id == parent["entry_trigger_key"]

    order_row = conn.execute(
        "SELECT * FROM orders WHERE client_order_id = ?", (expected_client_order_id,)
    ).fetchone()
    assert order_row is not None
    assert order_row["side"] == "sell"
    assert order_row["status"] == "pending_submit"
    assert order_row["quantity"] == 60.0
    conn.close()


def test_admit_pending_entry_partial_close_rejects_parent_that_became_filled(tmp_path):
    db_path, parent, record = _reserved_partial(tmp_path)
    conn = open_connection(db_path)
    conn.execute(
        "UPDATE entry_reservations SET state = 'FILLED', "
        "filled_quantity = original_quantity, remaining_quantity = 0 "
        "WHERE entry_reservation_id = ?",
        (parent["entry_reservation_id"],),
    )
    conn.commit()
    store = Phase7BCloseReservationStore(conn, _partial_broker(parent))

    with pytest.raises(ParentEntryReservationNotEligibleError):
        store.admit_pending_entry_partial_close_reservation(
            record.close_reservation_id,
            evaluated_at=parent["decision_time"] + timedelta(minutes=1),
        )
    assert conn.execute("SELECT 1 FROM orders WHERE side = 'sell'").fetchone() is None
    conn.close()


def test_admit_pending_entry_partial_close_rejects_unrelated_episode(tmp_path):
    db_path, parent, record = _reserved_partial(tmp_path)
    unrelated_episode_id = "ep-unrelated-pending-close"
    _create_position_episode(
        db_path,
        position_episode_id=unrelated_episode_id,
        opened_at=datetime(2026, 7, 2, tzinfo=UTC),
    )
    conn = open_connection(db_path)
    corrupt_id = "cr-unrelated-episode"
    conn.execute(
        """
        INSERT INTO close_reservations (
            close_reservation_id, trigger_key, position_episode_id,
            parent_entry_reservation_id, originating_contingent_authorization_id,
            reservation_kind, strategy_id, symbol, quantity_scale, price_scale,
            requested_quantity, granted_quantity, filled_quantity, remaining_quantity,
            released_quantity, state, claimed_client_order_id,
            supersedes_close_reservation_id, created_at, expires_at, released_at,
            release_reason, claimed_at, safety_authorization_id, consumption_evidence_id,
            permanently_quarantined_at, permanent_quarantine_target_id,
            validation_revision, expected_client_order_id, client_order_id_scheme,
            client_order_id_scheme_version, identity_source_type, identity_source_id
        )
        SELECT ?, trigger_key, ?, parent_entry_reservation_id,
            originating_contingent_authorization_id, reservation_kind, strategy_id, symbol,
            quantity_scale, price_scale, requested_quantity, granted_quantity,
            filled_quantity, remaining_quantity, released_quantity, state,
            claimed_client_order_id, supersedes_close_reservation_id, created_at, expires_at,
            released_at, release_reason, claimed_at, safety_authorization_id,
            consumption_evidence_id, permanently_quarantined_at,
            permanent_quarantine_target_id, validation_revision, expected_client_order_id,
            client_order_id_scheme, client_order_id_scheme_version, identity_source_type,
            identity_source_id
        FROM close_reservations WHERE close_reservation_id = ?
        """,
        (corrupt_id, unrelated_episode_id, record.close_reservation_id),
    )
    conn.commit()
    store = Phase7BCloseReservationStore(conn, _partial_broker(parent))

    with pytest.raises(ParentEntryReservationMismatchError):
        store.admit_pending_entry_partial_close_reservation(
            corrupt_id,
            evaluated_at=parent["decision_time"] + timedelta(minutes=1),
        )
    assert conn.execute("SELECT 1 FROM orders WHERE side = 'sell'").fetchone() is None
    conn.close()


def test_admit_pending_entry_partial_close_rejects_child_quantity_scale_mismatch(tmp_path):
    db_path, parent, record = _reserved_partial(tmp_path)
    conn = open_connection(db_path)
    conn.execute(
        "UPDATE close_reservations SET quantity_scale = quantity_scale + 1 "
        "WHERE close_reservation_id = ?",
        (record.close_reservation_id,),
    )
    conn.commit()
    store = Phase7BCloseReservationStore(conn, _partial_broker(parent))

    with pytest.raises(ParentEntryReservationMismatchError):
        store.admit_pending_entry_partial_close_reservation(
            record.close_reservation_id,
            evaluated_at=parent["decision_time"] + timedelta(minutes=1),
        )
    assert conn.execute("SELECT 1 FROM orders WHERE side = 'sell'").fetchone() is None
    conn.close()


def test_admit_pending_entry_partial_close_replay_is_idempotent(tmp_path):
    db_path, parent, record = _reserved_partial(tmp_path)
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    store = Phase7BCloseReservationStore(conn, broker)
    first = store.admit_pending_entry_partial_close_reservation(
        record.close_reservation_id, evaluated_at=parent["decision_time"] + timedelta(minutes=1)
    )
    second = store.admit_pending_entry_partial_close_reservation(
        record.close_reservation_id, evaluated_at=parent["decision_time"] + timedelta(minutes=2)
    )
    assert first.claimed_client_order_id == second.claimed_client_order_id
    conn.close()


def test_admit_pending_entry_partial_close_claimed_replay_survives_parent_filled(tmp_path):
    db_path, parent, record = _reserved_partial(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn, _partial_broker(parent))
    first = store.admit_pending_entry_partial_close_reservation(
        record.close_reservation_id, evaluated_at=parent["decision_time"] + timedelta(minutes=1)
    )
    conn.execute(
        "UPDATE entry_reservations SET state = 'FILLED', "
        "filled_quantity = original_quantity, remaining_quantity = 0 "
        "WHERE entry_reservation_id = ?",
        (parent["entry_reservation_id"],),
    )
    conn.commit()

    replay = store.admit_pending_entry_partial_close_reservation(
        record.close_reservation_id, evaluated_at=parent["decision_time"] + timedelta(minutes=2)
    )

    assert replay == first
    assert conn.execute("SELECT COUNT(*) FROM orders WHERE side = 'sell'").fetchone()[0] == 1
    conn.close()


def test_admit_pending_entry_partial_close_oversell_raises(tmp_path):
    """Broker holding shrinks between create and admit -- refused, no
    order created."""
    db_path, parent, record = _reserved_partial(tmp_path)
    conn = open_connection(db_path)
    broker = _partial_broker(parent, broker_long_quantity=10.0)
    store = Phase7BCloseReservationStore(conn, broker)
    with pytest.raises(InsufficientClosableQuantityError):
        store.admit_pending_entry_partial_close_reservation(
            record.close_reservation_id, evaluated_at=parent["decision_time"] + timedelta(minutes=1)
        )
    assert conn.execute("SELECT 1 FROM orders WHERE side = 'sell'").fetchone() is None
    row = conn.execute(
        "SELECT state FROM close_reservations WHERE close_reservation_id = ?",
        (record.close_reservation_id,),
    ).fetchone()
    assert row["state"] == "RESERVED"
    conn.close()


def test_admit_pending_entry_partial_close_expired_at_boundary_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    close_expires_at = parent["decision_time"] + timedelta(minutes=5)
    record = _create_pending_partial_close(
        conn, broker, parent, db_path=db_path, expires_at=close_expires_at
    )
    store = Phase7BCloseReservationStore(conn, broker)
    with pytest.raises(CloseReservationExpiredError):
        store.admit_pending_entry_partial_close_reservation(
            record.close_reservation_id, evaluated_at=close_expires_at
        )
    conn.close()


def test_admit_pending_entry_partial_close_kind_mismatch_on_strategy_exit_raises(tmp_path):
    db_path = _migrated_db(tmp_path)
    episode_id = "ep-kind-mismatch"
    trigger_key = "trg-kind-mismatch"
    _create_position_episode(db_path, position_episode_id=episode_id)
    _seed_envelope(db_path, trigger_key=trigger_key)
    conn = open_connection(db_path)
    store = _store(conn)
    reservation = store.create_strategy_exit_reservation(
        trigger_key=trigger_key,
        position_episode_id=episode_id,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=6,
        granted_quantity=100_000_000,
        expires_at=EXPIRES_AT,
    )
    with pytest.raises(CloseReservationKindMismatchError):
        store.admit_pending_entry_partial_close_reservation(
            reservation.close_reservation_id, evaluated_at=EVALUATED_AT
        )
    conn.close()


def test_admit_ordinary_on_pending_entry_partial_close_raises_kind_mismatch(tmp_path):
    db_path, parent, record = _reserved_partial(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BCloseReservationStore(conn, _partial_broker(parent))
    with pytest.raises(CloseReservationKindMismatchError):
        store.admit_ordinary_close_reservation(
            record.close_reservation_id, evaluated_at=parent["decision_time"] + timedelta(minutes=1)
        )
    conn.close()


def test_admit_pending_entry_partial_close_cancellation_pending_parent_order_admits(tmp_path):
    """A cancellation-pending parent BUY order is still nonterminal --
    whatever already filled remains legitimately closable."""
    db_path = _migrated_db(tmp_path)
    parent = _seed_partial_entry(db_path)
    conn = open_connection(db_path)
    broker = _partial_broker(parent, order_status=OrderStatus.PENDING_CANCEL)
    record = _create_pending_partial_close(conn, broker, parent, db_path=db_path)
    store = Phase7BCloseReservationStore(conn, broker)
    admitted = store.admit_pending_entry_partial_close_reservation(
        record.close_reservation_id, evaluated_at=parent["decision_time"] + timedelta(minutes=1)
    )
    assert admitted.state == "CLAIMED"
    conn.close()


def test_admit_pending_entry_partial_close_active_hold_blocks_claim_and_rolls_back(tmp_path):
    db_path, parent, record = _reserved_partial(tmp_path)
    conn = open_connection(db_path)
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, trigger_key, observing_attempt_id, "
        "observed_terminal_evaluation_id, reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', ?, NULL, NULL, 'trigger_relationship_unresolvable', "
        "'{}', ?, 'ACTIVE')",
        (new_id("hold"), record.trigger_key, now_epoch_us()),
    )
    conn.commit()
    broker = _partial_broker(parent)
    store = Phase7BCloseReservationStore(conn, broker)
    with pytest.raises(CloseReservationBlockedByHoldError):
        store.admit_pending_entry_partial_close_reservation(
            record.close_reservation_id, evaluated_at=parent["decision_time"] + timedelta(minutes=1)
        )
    row = conn.execute(
        "SELECT state, expected_client_order_id FROM close_reservations "
        "WHERE close_reservation_id = ?",
        (record.close_reservation_id,),
    ).fetchone()
    assert (
        row["state"] == "RESERVED"
    ), "blocked claim must roll back to RESERVED, not partially claim"
    assert row["expected_client_order_id"] is None
    assert conn.execute("SELECT 1 FROM orders WHERE side = 'sell'").fetchone() is None
    conn.close()


def test_admit_pending_entry_partial_close_incoherent_broker_evidence_raises(tmp_path):
    db_path, parent, record = _reserved_partial(tmp_path)
    conn = open_connection(db_path)
    alternating = _alternating_partial_broker(parent)
    store = Phase7BCloseReservationStore(conn, alternating)
    with pytest.raises(IncoherentBrokerEvidenceError):
        store.admit_pending_entry_partial_close_reservation(
            record.close_reservation_id, evaluated_at=parent["decision_time"] + timedelta(minutes=1)
        )
    row = conn.execute(
        "SELECT state FROM close_reservations WHERE close_reservation_id = ?",
        (record.close_reservation_id,),
    ).fetchone()
    assert row["state"] == "RESERVED"
    conn.close()


def test_admit_pending_entry_partial_close_rejects_symbol_wide_quantity_scale_disagreement(
    tmp_path,
):
    db_path, parent, record = _reserved_partial(tmp_path)
    episode_b = "ep-corrupt-scale-b"
    trigger_b = "trg-corrupt-scale-b"
    _create_position_episode(
        db_path, position_episode_id=episode_b, opened_at=datetime(2026, 7, 2, tzinfo=UTC)
    )
    _seed_envelope(db_path, trigger_key=trigger_b)
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    store = Phase7BCloseReservationStore(conn, broker)
    store.create_strategy_exit_reservation(
        trigger_key=trigger_b,
        position_episode_id=episode_b,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        quantity_scale=4,
        granted_quantity=1_000_000,
        expires_at=EXPIRES_AT,
    )
    with pytest.raises(ReservationPersistenceInvariantError):
        store.admit_pending_entry_partial_close_reservation(
            record.close_reservation_id, evaluated_at=parent["decision_time"] + timedelta(minutes=1)
        )
    conn.close()


def test_admit_pending_entry_partial_close_hostile_low_precision_context_exact(tmp_path):
    db_path, parent, record = _reserved_partial(
        tmp_path, quantity_scale=6, original_quantity=1_000_000, filled_quantity=600_000
    )
    conn = open_connection(db_path)
    broker = _partial_broker(parent)
    store = Phase7BCloseReservationStore(conn, broker)
    with _hostile_decimal_context():
        admitted = store.admit_pending_entry_partial_close_reservation(
            record.close_reservation_id, evaluated_at=parent["decision_time"] + timedelta(minutes=1)
        )
    assert admitted.state == "CLAIMED"
    conn.close()


########################################################################
# python -O
########################################################################


def test_pending_entry_partial_close_domain_exceptions_survive_python_dash_o(tmp_path):
    script = textwrap.dedent("""
        import sys
        sys.path.insert(0, {src!r})
        sys.path.insert(0, {tests_dir!r})

        from datetime import UTC, datetime, timedelta
        from pathlib import Path

        from tradebot.core.sqlite_util import open_connection
        from tradebot.execution.admission.phase7b_close_reservation_models import (
            InsufficientClosableQuantityError,
            ParentEntryReservationNotFoundError,
            Phase7CCloseReservationError,
            ZeroFillError,
        )
        from tradebot.execution.admission.phase7b_close_reservation_store import (
            Phase7BCloseReservationStore,
        )
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.schema import init_schema

        import test_phase7b_close_reservation_admission as fixtures

        def require(condition, message):
            if not condition:
                raise RuntimeError("FAILED: " + message)

        require(
            issubclass(ZeroFillError, Phase7CCloseReservationError),
            "ZeroFillError must subclass Phase7CCloseReservationError",
        )

        db_path = Path({db_path!r})
        conn = open_connection(db_path)
        init_schema(conn)
        migrate_phase7b_schema(conn)
        conn.close()

        # -- parent not found --
        fixtures._seed_bare_trigger(db_path, trigger_key="trg-o-partial-nf")
        conn = open_connection(db_path)
        store = Phase7BCloseReservationStore(conn, fixtures._ample_broker())
        try:
            store.create_pending_entry_partial_close_reservation(
                trigger_key="trg-o-partial-nf",
                parent_entry_reservation_id="does-not-exist",
                strategy_id=fixtures.STRATEGY_ID,
                symbol=fixtures.SYMBOL,
                expires_at=fixtures.EXPIRES_AT,
            )
            raise RuntimeError("FAILED: expected ParentEntryReservationNotFoundError")
        except ParentEntryReservationNotFoundError:
            pass
        conn.close()

        # -- zero fill: fresh broker evidence itself reports zero (never the
        # parent's own persisted entry_reservations.filled_quantity, which
        # no production writer updates) -- no reservation created --
        parent_zero = fixtures._seed_partial_entry(
            db_path,
            entry_reservation_id="er-o-zero",
            entry_trigger_key="trg-o-entry-zero",
            position_episode_id="ep-o-zero",
            decision_time=datetime(2026, 7, 19, 10, 0, 0, tzinfo=UTC),
        )
        conn = open_connection(db_path)
        zero_fill_order = fixtures._partial_fill_buy_order(
            parent_zero["client_order_id"], quantity=100.0, filled_quantity=0.0
        )
        broker_zero = fixtures._FakeBroker(positions=(), open_orders=(zero_fill_order,))
        try:
            fixtures._create_pending_partial_close(
                conn, broker_zero, parent_zero, db_path=db_path,
                close_trigger_key="trg-o-partial-zero",
            )
            raise RuntimeError("FAILED: expected ZeroFillError")
        except ZeroFillError:
            pass
        require(
            conn.execute("SELECT 1 FROM close_reservations").fetchone() is None,
            "zero-fill rejection must create no reservation",
        )
        conn.close()

        # -- oversell at admit time: no order created, no mutation --
        parent = fixtures._seed_partial_entry(
            db_path,
            entry_reservation_id="er-o-partial",
            entry_trigger_key="trg-o-entry-partial",
            position_episode_id="ep-o-partial",
        )
        conn = open_connection(db_path)
        broker = fixtures._partial_broker(parent)
        record = fixtures._create_pending_partial_close(
            conn, broker, parent, db_path=db_path, close_trigger_key="trg-o-partial-close",
        )
        conn.close()

        conn = open_connection(db_path)
        shrunk_broker = fixtures._partial_broker(parent, broker_long_quantity=1.0)
        store = Phase7BCloseReservationStore(conn, shrunk_broker)
        try:
            store.admit_pending_entry_partial_close_reservation(
                record.close_reservation_id,
                evaluated_at=parent["decision_time"] + timedelta(minutes=1),
            )
            raise RuntimeError("FAILED: expected InsufficientClosableQuantityError")
        except InsufficientClosableQuantityError:
            pass
        require(
            conn.execute("SELECT 1 FROM orders WHERE side = 'sell'").fetchone() is None,
            "oversell rejection must create no order row",
        )

        # -- successful admission, then idempotent replay --
        broker_ok = fixtures._partial_broker(parent)
        store_ok = Phase7BCloseReservationStore(conn, broker_ok)
        admitted_first = store_ok.admit_pending_entry_partial_close_reservation(
            record.close_reservation_id,
            evaluated_at=parent["decision_time"] + timedelta(minutes=1),
        )
        admitted_second = store_ok.admit_pending_entry_partial_close_reservation(
            record.close_reservation_id,
            evaluated_at=parent["decision_time"] + timedelta(minutes=2),
        )
        require(
            admitted_first.claimed_client_order_id == admitted_second.claimed_client_order_id,
            "pending_entry_partial_close replay must be idempotent",
        )
        require(
            admitted_first.identity_source_id == parent["entry_trigger_key"],
            "identity_source_id must bind to the parent's own trigger_key",
        )

        conn.close()
        print("OK")
        """).format(
        src=str(Path(__file__).resolve().parents[1] / "src"),
        tests_dir=str(Path(__file__).resolve().parent),
        db_path=str(tmp_path / "opt_partial_journal.sqlite3"),
    )
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout
