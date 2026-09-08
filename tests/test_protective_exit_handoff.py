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
import hashlib
import inspect
import json
import math
import re
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config
from tradebot.core.identity import (
    build_admission_verdict_id,
    build_bar_identity,
    build_control_epoch_id,
    build_entry_reservation_id,
    build_expected_child_spec_id,
    build_liquidation_batch_id,
    build_trigger_key_for_protective_stop_breach,
    build_trigger_key_for_signal,
)
from tradebot.core.models import (
    AccountInfo,
    Bar,
    Fill,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    TimeInForce,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission import phase7d_schema, phase7e_admission_verdict_schema
from tradebot.execution.admission.execution_lifecycle_store import ExecutionLifecycleStore
from tradebot.execution.admission.phase7b_close_reservation_models import (
    CloseReservationSignalActionMismatchError,
    EnvelopeEconomicallyExpiredError,
    InsufficientClosableQuantityError,
    NoBrokerLongHoldingForCloseError,
    ProtectiveSupersessionEvidenceError,
)
from tradebot.execution.admission.phase7b_close_reservation_store import (
    Phase7BCloseReservationStore,
)
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.phase7d_capital_control_store import Phase7DCapitalControlStore
from tradebot.execution.admission.phase8_execution_schema import (
    Phase8ExecutionSchemaDriftError,
    build_protective_exit_reconciliation_content,
    migrate_phase8_execution_schema,
    migrate_phase8_execution_schema_v2,
    migrate_phase8_execution_schema_v3,
    migrate_phase8_execution_schema_v4,
    migrate_phase8_execution_schema_v5,
    migrate_phase8_execution_schema_v6,
    migrate_phase8_execution_schema_v7,
    migrate_phase8_execution_schema_v8,
    migrate_phase8_execution_schema_v9,
)
from tradebot.execution.admission.risk_context_service import (
    AdmissionVerdictRowIntegrityError,
    reconstruct_and_authenticate_admission_verdict_row,
)
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.broker_evidence_adapter import BrokerEvidenceAdapter
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.execution.replacement_models import (
    AmbiguityReconciliationResult,
    ReplacementOutcome,
    ReplacementReconciliationEvidence,
    ReplacementResult,
)
from tradebot.risk.policy_authority import build_canonical_policy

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
        InterveningStrategySignalCausalOrigin,
        PreparedProtectiveExitHandoff,
        ProtectiveExitHandoffError,
        ProtectiveExitHandoffIncoherentBrokerEvidenceError,
        ProtectiveExitHandoffIntegrityError,
        ProtectiveExitHandoffInterveningStrategySignalMismatchError,
        ProtectiveExitHandoffNotFoundError,
        ProtectiveExitHandoffRecord,
        ProtectiveExitHandoffRelationshipMismatchError,
        ProtectiveExitHandoffReplayConflictError,
        ProtectiveExitHandoffStateError,
        ProtectiveExitHandoffTargetEvidenceMismatchError,
        ProtectiveExitHandoffValidationError,
        ResolvedLiveTargetForExit,
    )
except ImportError:
    InterveningStrategySignalCausalOrigin = None
    PreparedProtectiveExitHandoff = None
    ProtectiveExitHandoffError = None
    ProtectiveExitHandoffIncoherentBrokerEvidenceError = None
    ProtectiveExitHandoffInterveningStrategySignalMismatchError = None
    ProtectiveExitHandoffIntegrityError = None
    ProtectiveExitHandoffNotFoundError = None
    ProtectiveExitHandoffRecord = None
    ProtectiveExitHandoffRelationshipMismatchError = None
    ProtectiveExitHandoffReplayConflictError = None
    ProtectiveExitHandoffStateError = None
    ProtectiveExitHandoffTargetEvidenceMismatchError = None
    ProtectiveExitHandoffValidationError = None
    ResolvedLiveTargetForExit = None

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

# Task 9 remediation: _seed_baseline's own risk_policy_snapshots row must be
# genuine, self-verifying canonical policy evidence -- find_protective_fill_
# closed_episode now authenticates it via the real RiskPolicyAdapter/
# verify_persisted_policy authority, which a placeholder '{}' content never
# satisfies. Computed once from the real committed config/risk.yaml (never a
# fixture-fabricated policy) so every _seed_baseline call shares the
# identical, real canonical policy_hash.
_BASELINE_CANONICAL_POLICY = build_canonical_policy(load_risk_config(DEFAULT_CONFIG_DIR), 1)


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
    migrate_phase8_execution_schema_v5(conn)
    migrate_phase8_execution_schema_v6(conn)
    migrate_phase8_execution_schema_v7(conn)
    migrate_phase8_execution_schema_v8(conn)
    migrate_phase8_execution_schema_v9(conn)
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
    exit_source_bar_identity: str = "bar-1",
    # Task 9 exact-review remediation (Important 5): find_protective_fill_
    # closed_episode now rebuilds/authenticates trigger_key/payload/hash/
    # timeframe/economic_expiry against the real production signal-intake
    # authority. Every other caller of this shared fixture never exercises
    # that authenticated path, so this stays opt-in (default False leaves
    # every existing caller's exact prior behavior untouched) -- only
    # TestFindProtectiveFillClosedEpisode's own positives set it True to
    # seed a genuinely canonical exit trigger/envelope.
    canonical_exit_envelope: bool = False,
    # Phase 9 Packet B independent-review remediation: find_protective_
    # fill_closed_episode now also authenticates the opening ENTER's own
    # envelope through the real production SignalEnvelopeAdapter, which
    # requires trigger_key/payload/hash/source_bar_identity to all be
    # genuinely canonical -- opt-in, like canonical_exit_envelope above, so
    # every other existing caller of this shared fixture keeps its exact
    # prior (non-canonical) entry-envelope shape untouched.
    canonical_entry_envelope: bool = False,
    exit_timeframe_text: str = "15minute:calendar",
) -> dict[str, object]:
    tables = (
        "position_episodes",
        "entry_reservations",
        "close_reservations",
        "protective_stops",
        "executable_entry_protective_specs",
        "oto_expected_child_protective_limits",
    )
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
    stop_trigger_key = build_trigger_key_for_protective_stop_breach(symbol, strategy_id, episode_id)
    exit_trigger_key = (
        build_trigger_key_for_signal(
            strategy_id, symbol, envelope_action, datetime.fromisoformat(decision_time_iso)
        )
        if canonical_exit_envelope
        else f"trg-exit-{suffix}"
    )
    contingent_authorization_id = f"cpa-{suffix}"
    expected_child_spec_id = f"oec-{suffix}"
    quantity_units = quantity / (10**quantity_scale)
    now_iso = decision_time_iso
    parent_entry_identity_time = (
        now_iso if parent_entry_decision_time_iso is None else parent_entry_decision_time_iso
    )
    entry_trigger_key = (
        build_trigger_key_for_signal(
            strategy_id, symbol, "enter_long", datetime.fromisoformat(parent_entry_identity_time)
        )
        if canonical_entry_envelope
        else f"trg-entry-{suffix}"
    )
    parent_entry_filled_avg = (
        25.0 if parent_entry_filled_avg_price is None else parent_entry_filled_avg_price
    )
    episode_entry_average_scaled = (
        round(parent_entry_filled_avg * (10**price_scale))
        if type(parent_entry_filled_avg) is float and math.isfinite(parent_entry_filled_avg)
        else 2500
    )
    opening_fill_price = (
        parent_entry_filled_avg
        if type(parent_entry_filled_avg) is float and math.isfinite(parent_entry_filled_avg)
        else 25.0
    )
    resolved_parent_entry_broker_order_id = (
        f"broker-parent-{suffix}"
        if parent_entry_broker_order_id is _UNSET_PARENT_ENTRY_BROKER_ORDER_ID
        else parent_entry_broker_order_id
    )

    try:
        # This legacy handoff fixture deliberately fabricates the sealed
        # Phase-7 predecessor graph.  Its v5/v6 successors are added with
        # the same local trigger suspension so terminal verification sees
        # the complete current graph rather than a pre-v5 approximation.
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.execute("PRAGMA ignore_check_constraints = ON")

        for trigger_key in (entry_trigger_key, exit_trigger_key):
            conn.execute(
                "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
                "VALUES (?, ?, 'strategy_signal', ?)",
                (f"trg-id-{trigger_key}", trigger_key, now_iso),
            )
        # stop_trigger_key is this fixture's own protective-stop identity,
        # never a genuine strategy-signal trigger -- Phase9 Packet B
        # independent-review remediation (Important, orphan-classification
        # finding): find_protective_fill_closed_episode now exactly
        # reconstructs any envelope-less `triggers` row's family through
        # `core.identity.build_trigger_key_for_protective_stop_breach` for
        # `protective_stop_breach` specifically -- `source_signal_key`
        # must genuinely be this episode's own `position_episode_id`
        # (recomputing the identity from that episode's own symbol/
        # strategy_id must reproduce `stop_trigger_key` exactly), never a
        # placeholder value that merely happens to be non-NULL.
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, source_signal_key, "
            "created_at) VALUES (?, ?, 'protective_stop_breach', ?, ?)",
            (f"trg-id-{stop_trigger_key}", stop_trigger_key, episode_id, now_iso),
        )

        policy_hash = _BASELINE_CANONICAL_POLICY.policy_hash
        conn.execute(
            "INSERT INTO risk_policy_snapshots (policy_hash, schema_version, "
            "canonical_policy_json, evaluator_version, first_recorded_at) "
            "SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS "
            "(SELECT 1 FROM risk_policy_snapshots WHERE policy_hash = ?)",
            (
                policy_hash,
                _BASELINE_CANONICAL_POLICY.schema_version,
                _BASELINE_CANONICAL_POLICY.canonical_policy_json,
                1,
                now_iso,
                policy_hash,
            ),
        )
        if canonical_exit_envelope:
            timeframe_match = re.fullmatch(r"(\d+)([a-z]+):([a-z_]+)", exit_timeframe_text)
            if timeframe_match is None:
                raise ValueError(f"malformed exit_timeframe_text {exit_timeframe_text!r}")
            timeframe_amount_text, timeframe_unit_text, timeframe_anchor_text = (
                timeframe_match.groups()
            )
            exit_payload_obj = {
                "schema_version": 1,
                "strategy_id": strategy_id,
                "symbol": symbol,
                "timeframe": {
                    "amount": int(timeframe_amount_text),
                    "unit": timeframe_unit_text,
                    "anchor": timeframe_anchor_text,
                },
                "action": envelope_action,
                "decision_time": datetime.fromisoformat(decision_time_iso).isoformat(),
                "reason": f"canonical-exit-envelope-{suffix}",
            }
            exit_payload_json = json.dumps(exit_payload_obj, sort_keys=True, separators=(",", ":"))
            exit_payload_hash = hashlib.sha256(exit_payload_json.encode("utf-8")).hexdigest()
            exit_timeframe_column = exit_timeframe_text
        else:
            exit_payload_json = "{}"
            exit_payload_hash = "hash"
            exit_timeframe_column = "15Min"
        conn.execute(
            "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
            "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
            "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
            "VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                exit_trigger_key,
                strategy_id,
                symbol,
                envelope_action,
                decision_time_iso,
                exit_timeframe_column,
                exit_source_bar_identity,
                exit_payload_json,
                exit_payload_hash,
                policy_hash,
                economic_expiry_iso,
                now_iso,
            ),
        )
        # The real BUY-side envelope backing the parent entry reservation's
        # own trigger_key -- the sole durable, authoritative source for the
        # parent entry order's canonical-identity decision time (never its
        # own created_at, and never reconstructible from it alone).
        # canonical_entry_envelope opt-in mirrors canonical_exit_envelope:
        # find_protective_fill_closed_episode now also authenticates this
        # opening ENTER's envelope through the real production
        # SignalEnvelopeAdapter, which requires genuinely canonical
        # trigger_key/payload/hash/source_bar_identity.
        if canonical_entry_envelope:
            entry_timeframe_match = re.fullmatch(r"(\d+)([a-z]+):([a-z_]+)", exit_timeframe_text)
            if entry_timeframe_match is None:
                raise ValueError(f"malformed exit_timeframe_text {exit_timeframe_text!r}")
            entry_amount_text, entry_unit_text, entry_anchor_text = entry_timeframe_match.groups()
            entry_payload_obj = {
                "schema_version": 1,
                "strategy_id": strategy_id,
                "symbol": symbol,
                "timeframe": {
                    "amount": int(entry_amount_text),
                    "unit": entry_unit_text,
                    "anchor": entry_anchor_text,
                },
                "action": "enter_long",
                "decision_time": datetime.fromisoformat(parent_entry_identity_time).isoformat(),
                "reason": f"canonical-entry-envelope-{suffix}",
            }
            entry_payload_json = json.dumps(
                entry_payload_obj, sort_keys=True, separators=(",", ":")
            )
            entry_payload_hash = hashlib.sha256(entry_payload_json.encode("utf-8")).hexdigest()
            entry_source_bar_identity = "bar-" + "0" * 64
        else:
            entry_payload_json = "{}"
            entry_payload_hash = "hash"
            entry_source_bar_identity = "bar-0"
        conn.execute(
            "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
            "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
            "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
            "VALUES (?, 1, ?, ?, 'enter_long', ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                entry_trigger_key,
                strategy_id,
                symbol,
                parent_entry_identity_time,
                exit_timeframe_text,
                entry_source_bar_identity,
                entry_payload_json,
                entry_payload_hash,
                policy_hash,
                economic_expiry_iso,
                now_iso,
            ),
        )

        conn.execute(
            "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, opened_at, "
            "state, max_attributed_quantity_reached, quantity_scale, actual_avg_entry_price, "
            "price_scale) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                episode_id,
                symbol,
                strategy_id,
                now_iso,
                position_episode_state,
                quantity,
                quantity_scale,
                episode_entry_average_scaled,
                price_scale,
            ),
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
                f"{entry_client_order_id}|stop_child",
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
            "state, claimed_client_order_id, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, identity_source_type, identity_source_id, claimed_at, "
            "created_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, 4, ?, ?, 0, 0, 2500, 250000, 20000, 'FILLED', ?, ?, "
            "'strategy_signal_v1', 1, 'trigger_signal_envelope', ?, ?, ?, "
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
                entry_client_order_id,
                entry_trigger_key,
                _epoch_us(datetime.fromisoformat(now_iso)),
                now_iso,
            ),
        )
        opening_fill_id = f"fill-opening-{suffix}"
        conn.execute(
            "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, "
            "price, filled_at) "
            "VALUES (?, ?, ?, 'buy', ?, ?, ?)",
            (
                opening_fill_id,
                entry_client_order_id,
                symbol,
                quantity_units,
                opening_fill_price,
                now_iso,
            ),
        )
        conn.execute(
            "UPDATE position_episodes SET opening_entry_reservation_id=?, opening_fill_id=? "
            "WHERE position_episode_id=?",
            (entry_reservation_id, opening_fill_id, episode_id),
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
            "resolved_at, reconciliation_evidence_json) VALUES (?, ?, ?, ?)",
            (
                expected_child_spec_id,
                target_client_order_id,
                now_iso,
                f"fixture-reconciliation-evidence-{suffix}",
            ),
        )
        conn.execute(
            "INSERT INTO executable_entry_protective_specs ("
            "spec_id, trigger_key, verdict_id, verdict_hash, entry_reservation_id, "
            "contingent_authorization_id, parent_client_order_id, canonical_identity, "
            "strategy_id, symbol, quantity_scale, price_scale, entry_quantity_scaled, "
            "entry_limit_price_scaled, protective_stop_price_scaled, entry_time_in_force, "
            "protective_order_type, protective_limit_price_scaled, policy_buffer_bps, "
            "config_policy_schema_version, config_policy_hash, canonical_json, "
            "spec_hash, created_at"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 1, ?, '{}', ?, ?)",
            (
                f"xep-{suffix}",
                entry_trigger_key,
                f"verdict-{suffix}",
                "0" * 64,
                entry_reservation_id,
                contingent_authorization_id,
                entry_client_order_id,
                f"{strategy_id}|{symbol}|buy|{parent_entry_identity_time}",
                strategy_id,
                symbol,
                quantity_scale,
                price_scale,
                quantity,
                2500,
                stop_price_scaled,
                target_time_in_force,
                target_order_type,
                limit_price_scaled,
                "0" * 64,
                "1" * 64,
                now_iso,
            ),
        )
        conn.execute(
            "INSERT INTO oto_expected_child_protective_limits (expected_child_spec_id, "
            "parent_client_order_id, protective_order_type, limit_price) VALUES (?, ?, ?, ?)",
            (expected_child_spec_id, entry_client_order_id, target_order_type, limit_price_scaled),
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
                entry_trigger_key,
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
    conn.execute("PRAGMA foreign_keys = ON")

    return {
        "position_episode_id": episode_id,
        "entry_reservation_id": entry_reservation_id,
        "parent_entry_client_order_id": entry_client_order_id,
        "protective_close_reservation_id": protective_close_id,
        "protective_stop_id": protective_stop_id,
        "target_client_order_id": target_client_order_id,
        "target_broker_order_id": target_broker_order_id,
        "exit_trigger_key": exit_trigger_key,
        "entry_trigger_key": entry_trigger_key,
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


def _replacement_order(evidence: dict, *, status: OrderStatus = OrderStatus.SUBMITTED) -> Order:
    # `_prepare_protective_exit_supersession_on_connection` (phase7b_close_reservation_store.py,
    # out of scope for this fix) durably stamps the replacement row's
    # updated_at to evaluated_at at creation and never touches submitted_at;
    # every subsequent status transition in this fixture is staged via raw
    # SQL that only ever updates status/broker_order_id (see
    # _stage_confirmed_projection/_stage_ambiguous_projection/
    # _stage_replacement_terminal), so submitted_at stays None and
    # updated_at stays pinned at EVALUATED_AT through every status below
    # (confirmed via a real-SQLite probe across pending_submit/submitted/
    # canceled).
    return Order(
        client_order_id=evidence.get(
            "replacement_client_order_id", f"tb-exit-{evidence['exit_trigger_key']}"
        ),
        symbol=evidence["symbol"],
        side=OrderSide.SELL,
        quantity=evidence["quantity_units"],
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce(evidence["target_time_in_force"]),
        status=status,
        limit_price=None,
        stop_price=None,
        broker_order_id="broker-replacement" if status is OrderStatus.SUBMITTED else None,
        filled_quantity=0.0,
        filled_avg_price=None,
        submitted_at=None,
        updated_at=EVALUATED_AT,
    )


def _result(
    evidence: dict,
    outcome: ReplacementOutcome,
    *,
    observed_at: datetime,
    target_status: OrderStatus | None = None,
) -> ReplacementResult:
    if outcome is ReplacementOutcome.CONFIRMED:
        target = _target_order(evidence, status=OrderStatus.CANCELED)
        replacement = _replacement_order(evidence)
    elif outcome is ReplacementOutcome.FILLED_INSTEAD:
        target = _target_order(evidence, status=OrderStatus.FILLED).model_copy(
            update={
                "filled_quantity": evidence["quantity_units"],
                "filled_avg_price": 20.0,
                "submitted_at": EVALUATED_AT,
                "updated_at": observed_at,
            }
        )
        replacement = None
    elif outcome is ReplacementOutcome.AMBIGUOUS:
        status = OrderStatus.SUBMITTED if target_status is None else target_status
        if status is OrderStatus.FILLED:
            target = _target_order(evidence, status=OrderStatus.FILLED).model_copy(
                update={"filled_quantity": evidence["quantity_units"], "filled_avg_price": 20.0}
            )
        else:
            target = _target_order(evidence, status=status)
        replacement = _replacement_order(evidence)
    else:
        target = _target_order(evidence)
        replacement = None
    return ReplacementResult(
        outcome=outcome,
        target_order=target,
        replacement_order=replacement,
        observed_at=observed_at,
        reconciliation_evidence=ReplacementReconciliationEvidence(
            reason=f"{outcome.value.lower()}-observed",
            target_client_order_id=target.client_order_id,
            target_status=target.status,
            replacement_client_order_id=(replacement.client_order_id if replacement else None),
            replacement_status=(replacement.status if replacement else None),
        ),
    )


def _stage_confirmed_projection(conn, evidence: dict, prepared) -> None:
    """Fixture-only representation of a handler's already-durable local
    confirmed projection.  The resolver itself may only transition the
    handoff row; v4 owns all resulting reservation release work."""
    evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
    conn.execute(
        "UPDATE orders SET status='canceled' WHERE client_order_id=?",
        (evidence["target_client_order_id"],),
    )
    conn.execute(
        "UPDATE orders SET status='submitted', broker_order_id='broker-replacement' "
        "WHERE client_order_id=?",
        (prepared.record.replacement_client_order_id,),
    )
    conn.execute(
        "UPDATE close_reservations SET state='SUBMITTED' WHERE close_reservation_id=?",
        (prepared.record.strategy_exit_close_reservation_id,),
    )
    conn.execute(
        "UPDATE protective_stops SET state='SUPERSEDED', covered_quantity=0 "
        "WHERE protective_stop_id=?",
        (evidence["protective_stop_id"],),
    )
    conn.commit()


def _stage_ambiguous_projection(conn, evidence: dict, prepared, profile: str) -> None:
    """Fixture-only representation of a handler's already-durable local
    AMBIGUOUS projection for one of the three sanctioned quarantine
    profiles. AMBIGUOUS performs zero release/counter DML of its own (no
    successor trigger owns it, unlike CONFIRMED/ABORTED/FILLED_INSTEAD) --
    so, unlike _stage_confirmed_projection, this fixture must also stage
    whatever counters a real prior lifecycle event would already have set."""
    evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
    conn.execute(
        "UPDATE orders SET status='submitted', broker_order_id='broker-replacement' "
        "WHERE client_order_id=?",
        (prepared.record.replacement_client_order_id,),
    )
    if profile == "submitted":
        pass
    elif profile == "canceled":
        conn.execute(
            "UPDATE orders SET status='canceled' WHERE client_order_id=?",
            (evidence["target_client_order_id"],),
        )
        conn.execute(
            "UPDATE protective_stops SET state='SUPERSEDED', covered_quantity=0 "
            "WHERE protective_stop_id=?",
            (evidence["protective_stop_id"],),
        )
        conn.execute(
            "UPDATE close_reservations SET state='SUBMITTED' WHERE close_reservation_id=?",
            (prepared.record.strategy_exit_close_reservation_id,),
        )
    elif profile == "filled":
        conn.execute(
            "UPDATE orders SET status='filled', filled_quantity=?, filled_avg_price=20.0 "
            "WHERE client_order_id=?",
            (evidence["quantity_units"], evidence["target_client_order_id"]),
        )
        conn.execute(
            "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
            "filled_at) VALUES (?, ?, ?, 'sell', ?, ?, ?)",
            (
                f"fill-ambiguous-{evidence['target_client_order_id']}",
                evidence["target_client_order_id"],
                evidence["symbol"],
                evidence["quantity_units"],
                20.0,
                EVALUATED_AT.isoformat(),
            ),
        )
        conn.execute(
            "UPDATE protective_stops SET state='SUPERSEDED', covered_quantity=0 "
            "WHERE protective_stop_id=?",
            (evidence["protective_stop_id"],),
        )
        conn.execute(
            "UPDATE position_episodes SET state='CLOSED' WHERE position_episode_id=?",
            (evidence["position_episode_id"],),
        )
        conn.execute(
            "UPDATE close_reservations SET state='FILLED', filled_quantity=?, "
            "remaining_quantity=0 WHERE close_reservation_id=?",
            (evidence["quantity"], evidence["protective_close_reservation_id"]),
        )
    else:
        raise ValueError(f"unsupported ambiguous fixture profile {profile!r}")
    conn.commit()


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
    def test_resolve_rejects_missing_handoff_before_any_mutation(self, tmp_path):
        """The terminal resolver is a durable-row transition, never an
        implicit creator of a handoff or a replacement-order writer."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            store = _store(conn)
            target = Order(
                client_order_id="target-missing",
                symbol="SPY",
                side=OrderSide.SELL,
                quantity=1.0,
                order_type=OrderType.STOP,
                time_in_force=TimeInForce.DAY,
                status=OrderStatus.SUBMITTED,
                limit_price=None,
                stop_price=1.0,
                broker_order_id="broker-target-missing",
                filled_quantity=0.0,
                filled_avg_price=None,
            )
            result = ReplacementResult(
                outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
                target_order=target,
                replacement_order=None,
                observed_at=EVALUATED_AT,
                reconciliation_evidence=ReplacementReconciliationEvidence(
                    reason="no-change",
                    target_client_order_id=target.client_order_id,
                    target_status=target.status,
                ),
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffNotFoundError):
                store.resolve(
                    handoff_id="peh-missing",
                    result=result,
                    resolved_at=EVALUATED_AT + timedelta(seconds=1),
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_resolve_rejected_no_change_transitions_to_aborted_and_replays(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-aborted")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            target = _target_order(evidence)
            resolved_at = EVALUATED_AT + timedelta(seconds=2)
            result = ReplacementResult(
                outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
                target_order=target,
                replacement_order=None,
                observed_at=resolved_at,
                reconciliation_evidence=ReplacementReconciliationEvidence(
                    reason="target-remained-live",
                    target_client_order_id=target.client_order_id,
                    target_status=target.status,
                ),
            )

            resolved = store.resolve(
                handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
            )

            assert resolved.state == "ABORTED"
            assert resolved.resolved_at == resolved_at
            before = conn.total_changes
            assert (
                store.resolve(
                    handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
                )
                == resolved
            )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_resolve_rejected_no_change_accepts_exact_pending_replacement_evidence(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-pending-replacement")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
            observed_at = EVALUATED_AT + timedelta(seconds=2)
            target = _target_order(evidence)
            replacement = _replacement_order(evidence, status=OrderStatus.PENDING_SUBMIT)
            result = ReplacementResult(
                outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
                target_order=target,
                replacement_order=replacement,
                observed_at=observed_at,
                reconciliation_evidence=ReplacementReconciliationEvidence(
                    reason="pending-local-replacement",
                    target_client_order_id=target.client_order_id,
                    target_status=target.status,
                    replacement_client_order_id=replacement.client_order_id,
                    replacement_status=replacement.status,
                ),
            )
            resolved = store.resolve(
                handoff_id=prepared.record.handoff_id, result=result, resolved_at=observed_at
            )
            assert resolved.state == "ABORTED"
            assert (
                store.resolve(
                    handoff_id=prepared.record.handoff_id, result=result, resolved_at=observed_at
                )
                == resolved
            )
        finally:
            conn.close()

    def test_resolve_rejects_time_before_handler_observation_without_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-observed-ordering")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            result = _result(
                evidence, ReplacementOutcome.REJECTED_NO_CHANGE, observed_at=observed_at
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id,
                    result=result,
                    resolved_at=EVALUATED_AT + timedelta(seconds=2),
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_resolve_rejects_fresh_observation_before_prepared_at_with_zero_dml(self, tmp_path):
        """A first terminal outcome cannot predate its durable PREPARED intent."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-observed-before-prepared")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            result = _result(
                evidence,
                ReplacementOutcome.REJECTED_NO_CHANGE,
                observed_at=prepared.record.prepared_at - timedelta(microseconds=1),
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id,
                    result=result,
                    resolved_at=prepared.record.prepared_at + timedelta(seconds=1),
                )
            assert conn.total_changes == before
            assert store.get(prepared.record.handoff_id).state == "PREPARED"
        finally:
            conn.close()

    def test_terminal_replay_reauthenticates_handler_evidence_without_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-replay-reauth")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            observed_at = EVALUATED_AT + timedelta(seconds=2)
            result = _result(
                evidence, ReplacementOutcome.REJECTED_NO_CHANGE, observed_at=observed_at
            )
            store.resolve(
                handoff_id=prepared.record.handoff_id, result=result, resolved_at=observed_at
            )
            hostile = result.model_copy(
                update={
                    "target_order": result.target_order.model_copy(
                        update={"broker_order_id": "forged"}
                    )
                }
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id, result=hostile, resolved_at=observed_at
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    @pytest.mark.parametrize(
        ("strategy_id", "symbol", "order_type", "tif", "limit_price"),
        [
            ("spy_mean_reversion", "SPY", "stop", "day", None),
            ("btc_mean_reversion", "BTC/USD", "stop_limit", "gtc", 1950),
        ],
    )
    def test_resolve_confirmed_preserves_exact_day_or_gtc_target_terms(
        self, tmp_path, strategy_id, symbol, order_type, tif, limit_price
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix=f"resolve-confirmed-{symbol.replace('/', '')}",
                strategy_id=strategy_id,
                symbol=symbol,
                target_order_type=order_type,
                target_time_in_force=tif,
                limit_price_scaled=limit_price,
                parent_entry_time_in_force=tif,
            )
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            resolved_at = EVALUATED_AT + timedelta(seconds=3)
            # The handler/lifecycle boundary has already made this complete local projection
            # durable.  C3 only authenticates it and transitions the handoff.
            _stage_confirmed_projection(conn, evidence, prepared)

            resolved = store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=_result(evidence, ReplacementOutcome.CONFIRMED, observed_at=resolved_at),
                resolved_at=resolved_at,
            )

            assert resolved.state == "CONFIRMED"
            old = conn.execute(
                "SELECT state FROM close_reservations WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert old["state"] == "RELEASED"
        finally:
            conn.close()

    def test_resolve_filled_instead_requires_lifecycle_then_replays(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-filled-instead")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            resolved_at = EVALUATED_AT + timedelta(seconds=4)
            result = _result(evidence, ReplacementOutcome.FILLED_INSTEAD, observed_at=resolved_at)

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
                )
            assert conn.total_changes == before

            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(result.target_order,),
                fills=(
                    Fill(
                        client_order_id=result.target_order.client_order_id,
                        fill_id="fill-resolve-filled-instead",
                        symbol=evidence["symbol"],
                        side=OrderSide.SELL,
                        quantity=evidence["quantity_units"],
                        price=20.0,
                        filled_at=resolved_at,
                    ),
                ),
                event_at=resolved_at,
                protection_expires_at=EXPIRES_AT,
            )
            resolved = store.resolve(
                handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
            )
            assert resolved.state == "FILLED_INSTEAD"
            assert store.get(resolved.handoff_id) == resolved
            before = conn.total_changes
            assert (
                store.resolve(
                    handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
                )
                == resolved
            )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_resolve_reserves_ambiguous_for_reconciliation_without_dml(self, tmp_path):
        """Superseded by TestAmbiguousQuarantineAuthority (task-5c4b1): the
        AMBIGUOUS outcome is no longer a blanket-rejected placeholder --
        it is a genuine quarantine transition covering exactly three
        sanctioned profiles, asserted with zero release/counter DML."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-ambiguous")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            _stage_ambiguous_projection(conn, evidence, prepared, "submitted")
            result = _result(evidence, ReplacementOutcome.AMBIGUOUS, observed_at=EVALUATED_AT)
            before = conn.total_changes
            resolved = store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=result,
                resolved_at=EVALUATED_AT + timedelta(seconds=1),
            )
            assert resolved.state == "AMBIGUOUS"
            assert conn.total_changes == before + 1, (
                "AMBIGUOUS must make exactly one DML (the handoff's own transition) "
                "and zero release/counter DML on any reservation"
            )
            old = conn.execute(
                "SELECT release_reason, released_at FROM close_reservations "
                "WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert old["release_reason"] is None
            assert old["released_at"] is None
        finally:
            conn.close()

    def test_resolve_rejects_prepared_time_equality_and_terminal_get_drift(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-time-and-drift")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            aborted = _result(
                evidence, ReplacementOutcome.REJECTED_NO_CHANGE, observed_at=EVALUATED_AT
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id, result=aborted, resolved_at=EVALUATED_AT
                )
            assert conn.total_changes == before
            store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=aborted,
                resolved_at=EVALUATED_AT + timedelta(seconds=1),
            )
            conn.execute(
                "UPDATE orders SET status='canceled' WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            conn.commit()
            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.get(prepared.record.handoff_id)
        finally:
            conn.close()

    @pytest.mark.parametrize(
        ("leg", "field", "value"),
        [
            ("target", "client_order_id", "tb-other-target"),
            ("target", "broker_order_id", "broker-other-target"),
            ("target", "symbol", "QQQ"),
            ("target", "order_type", OrderType.STOP),
            ("target", "time_in_force", TimeInForce.DAY),
            ("target", "quantity", 99.0),
            ("target", "stop_price", 19.99),
            ("target", "limit_price", 19.49),
            ("replacement", "client_order_id", "tb-other-replacement"),
            ("replacement", "broker_order_id", "broker-other-replacement"),
            ("replacement", "order_type", OrderType.STOP),
            ("replacement", "time_in_force", TimeInForce.DAY),
            ("replacement", "quantity", 99.0),
        ],
    )
    def test_resolve_rejects_hostile_confirmed_handler_evidence_without_dml(
        self, tmp_path, leg, field, value
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix=f"resolve-hostile-{leg}-{field}",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                limit_price_scaled=1950,
                parent_entry_time_in_force="gtc",
            )
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            _stage_confirmed_projection(conn, evidence, prepared)
            observed_at = EVALUATED_AT + timedelta(seconds=5)
            clean = _result(evidence, ReplacementOutcome.CONFIRMED, observed_at=observed_at)
            order = clean.target_order if leg == "target" else clean.replacement_order
            assert order is not None
            hostile_order = order.model_copy(update={field: value})
            hostile = clean.model_copy(
                update={"target_order" if leg == "target" else "replacement_order": hostile_order}
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id, result=hostile, resolved_at=observed_at
                )
            assert conn.total_changes == before
            assert (
                conn.execute(
                    "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                    (prepared.record.handoff_id,),
                ).fetchone()["state"]
                == "PREPARED"
            )
        finally:
            conn.close()

    def test_resolve_trigger_failure_rolls_back_terminal_transition_and_release(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-trigger-rollback")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            _stage_confirmed_projection(conn, evidence, prepared)
            conn.execute(
                "CREATE TRIGGER force_terminal_handoff_failure BEFORE UPDATE ON "
                "protective_exit_handoffs BEGIN SELECT RAISE(ABORT, 'forced terminal failure'); END"
            )
            conn.commit()
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id,
                    result=_result(
                        evidence,
                        ReplacementOutcome.CONFIRMED,
                        observed_at=EVALUATED_AT + timedelta(seconds=6),
                    ),
                    resolved_at=EVALUATED_AT + timedelta(seconds=6),
                )
            assert conn.total_changes == before
            assert (
                conn.execute(
                    "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                    (prepared.record.handoff_id,),
                ).fetchone()["state"]
                == "PREPARED"
            )
            old = conn.execute(
                "SELECT state FROM close_reservations WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert old["state"] == "SUBMITTED"
        finally:
            conn.close()

    @pytest.mark.parametrize(
        ("field", "value"), [("filled_quantity", 50.0), ("filled_avg_price", 20.01)]
    )
    def test_resolve_filled_instead_rejects_conflicting_terminal_fill_evidence(
        self, tmp_path, field, value
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix=f"resolve-fill-conflict-{field}")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            observed_at = EVALUATED_AT + timedelta(seconds=7)
            clean = _result(evidence, ReplacementOutcome.FILLED_INSTEAD, observed_at=observed_at)
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(clean.target_order,),
                fills=(
                    Fill(
                        client_order_id=clean.target_order.client_order_id,
                        fill_id=f"fill-conflict-{field}",
                        symbol=evidence["symbol"],
                        side=OrderSide.SELL,
                        quantity=evidence["quantity_units"],
                        price=20.0,
                        filled_at=observed_at,
                    ),
                ),
                event_at=observed_at,
                protection_expires_at=EXPIRES_AT,
            )
            hostile = clean.model_copy(
                update={"target_order": clean.target_order.model_copy(update={field: value})}
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id, result=hostile, resolved_at=observed_at
                )
            assert conn.total_changes == before
            assert (
                conn.execute(
                    "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                    (prepared.record.handoff_id,),
                ).fetchone()["state"]
                == "PREPARED"
            )
        finally:
            conn.close()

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
            canonical_ambiguity_reconciliation_json=None,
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
            canonical_ambiguity_reconciliation_json=None,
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
# Task 5D follow-up: `ProtectiveExitHandoffStore.stage_confirmed_replacement`
# -- the missing durable "stage confirmed replacement projection" primitive.
# `resolve()`'s own fresh authentication requires the target/replacement
# orders' durable `orders` rows (plus the strategy-exit close_reservations/
# protective_stops projection) to already reflect a genuinely CONFIRMED
# handler outcome *before* it runs; until this primitive existed, only the
# `tests`-only `_stage_confirmed_projection` fixture ever produced that
# durable write. These tests exercise the real production primitive instead.
# ---------------------------------------------------------------------------


class TestStageConfirmedReplacement:
    def test_stages_exact_confirmed_projection_and_resolve_succeeds(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-confirmed-basic")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            result = _result(evidence, ReplacementOutcome.CONFIRMED, observed_at=observed_at)

            store.stage_confirmed_replacement(handoff_id=prepared.record.handoff_id, result=result)

            target_row = conn.execute(
                "SELECT status FROM orders WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            ).fetchone()
            assert target_row["status"] == "canceled"
            replacement_row = conn.execute(
                "SELECT status, broker_order_id FROM orders WHERE client_order_id=?",
                (prepared.record.replacement_client_order_id,),
            ).fetchone()
            assert replacement_row["status"] == "submitted"
            assert replacement_row["broker_order_id"] == result.replacement_order.broker_order_id
            exit_reservation = conn.execute(
                "SELECT state FROM close_reservations WHERE close_reservation_id=?",
                (prepared.record.strategy_exit_close_reservation_id,),
            ).fetchone()
            assert exit_reservation["state"] == "SUBMITTED"
            stop_row = conn.execute(
                "SELECT state, covered_quantity FROM protective_stops WHERE protective_stop_id=?",
                (evidence["protective_stop_id"],),
            ).fetchone()
            assert stop_row["state"] == "SUPERSEDED"
            assert stop_row["covered_quantity"] == 0

            resolved = store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=result,
                resolved_at=observed_at + timedelta(seconds=1),
            )
            assert resolved.state == "CONFIRMED"
            old = conn.execute(
                "SELECT state FROM close_reservations WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert old["state"] == "RELEASED"
        finally:
            conn.close()

    def test_replay_before_resolve_is_idempotent_zero_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-confirmed-replay-pre-resolve")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            result = _result(evidence, ReplacementOutcome.CONFIRMED, observed_at=observed_at)
            store.stage_confirmed_replacement(handoff_id=prepared.record.handoff_id, result=result)

            before = conn.total_changes
            store.stage_confirmed_replacement(handoff_id=prepared.record.handoff_id, result=result)
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_replay_after_resolve_is_still_idempotent_zero_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-confirmed-replay-post-resolve")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            result = _result(evidence, ReplacementOutcome.CONFIRMED, observed_at=observed_at)
            store.stage_confirmed_replacement(handoff_id=prepared.record.handoff_id, result=result)
            store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=result,
                resolved_at=observed_at + timedelta(seconds=1),
            )

            before = conn.total_changes
            store.stage_confirmed_replacement(handoff_id=prepared.record.handoff_id, result=result)
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_rejects_unknown_handoff_without_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-confirmed-unknown-handoff")
            store = _store(conn, evidence=evidence)
            result = _result(evidence, ReplacementOutcome.CONFIRMED, observed_at=EVALUATED_AT)
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffNotFoundError):
                store.stage_confirmed_replacement(handoff_id="peh-does-not-exist", result=result)
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_rejects_non_confirmed_outcome_without_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-confirmed-wrong-outcome")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            result = _result(
                evidence, ReplacementOutcome.REJECTED_NO_CHANGE, observed_at=EVALUATED_AT
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.stage_confirmed_replacement(
                    handoff_id=prepared.record.handoff_id, result=result
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    @pytest.mark.parametrize(
        ("leg", "field", "value"),
        [
            ("target", "client_order_id", "tb-other-target"),
            ("target", "broker_order_id", "broker-other-target"),
            ("target", "symbol", "QQQ"),
            ("target", "order_type", OrderType.STOP_LIMIT),
            ("target", "quantity", 99.0),
            ("target", "stop_price", 19.99),
            ("replacement", "client_order_id", "tb-other-replacement"),
            ("replacement", "quantity", 99.0),
        ],
    )
    def test_rejects_hostile_result_before_any_write(self, tmp_path, leg, field, value):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix=f"stage-confirmed-hostile-{leg}-{field}")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            clean = _result(evidence, ReplacementOutcome.CONFIRMED, observed_at=observed_at)
            order = clean.target_order if leg == "target" else clean.replacement_order
            assert order is not None
            hostile_order = order.model_copy(update={field: value})
            hostile = clean.model_copy(
                update={"target_order" if leg == "target" else "replacement_order": hostile_order}
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.stage_confirmed_replacement(
                    handoff_id=prepared.record.handoff_id, result=hostile
                )
            assert conn.total_changes == before
            assert (
                conn.execute(
                    "SELECT status FROM orders WHERE client_order_id=?",
                    (evidence["target_client_order_id"],),
                ).fetchone()["status"]
                == "submitted"
            )
            assert (
                conn.execute(
                    "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                    (prepared.record.handoff_id,),
                ).fetchone()["state"]
                == "PREPARED"
            )
        finally:
            conn.close()

    def test_rejects_coordinated_config_divergent_target_order_type(self, tmp_path):
        """Independent-review remediation (Finding 1): `_verify_referenced_
        graph_authority`'s PREPARED-state proof re-derives `target_time_
        in_force` against the real config authority but, before this fix,
        never did the same for `target_order_type`. A coordinated forgery
        that mutates `protective_exit_handoffs.target_order_type`, the
        target order's own `orders.order_type`, and its OTO expected-child
        projection all together to the same wrong value stays internally
        self-consistent -- every relationship-graph check that only compares
        two rows *to each other* passes -- while genuinely disagreeing with
        SPY's own real equity config-resolved 'stop'.
        `stage_confirmed_replacement` never calls `_verify_handoff_row_
        integrity` (unlike `get()`), so only this graph-authority
        re-derivation can catch it here."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-confirmed-order-type-forgery")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id

            _mutate_immutable_field(
                conn,
                table="protective_exit_handoffs",
                set_clause="target_order_type='stop_limit', target_limit_price_scaled=1950",
                where_clause="handoff_id=?",
                params=(prepared.record.handoff_id,),
                bypass_check_constraints=True,
            )
            _mutate_immutable_field(
                conn,
                table="orders",
                set_clause="order_type='stop_limit', limit_price=19.5",
                where_clause="client_order_id=?",
                params=(evidence["target_client_order_id"],),
            )
            _mutate_immutable_field(
                conn,
                table="oto_expected_children",
                set_clause="order_type='stop_limit'",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
            )
            _mutate_immutable_field(
                conn,
                table="oto_expected_child_protective_limits",
                set_clause="protective_order_type='stop_limit', limit_price=1950",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
                bypass_check_constraints=True,
            )

            forged_evidence = dict(
                evidence, target_order_type="stop_limit", limit_price_scaled=1950
            )
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            result = _result(forged_evidence, ReplacementOutcome.CONFIRMED, observed_at=observed_at)

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.stage_confirmed_replacement(
                    handoff_id=prepared.record.handoff_id, result=result
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_rejects_replay_with_disagreeing_result_without_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-confirmed-replay-conflict")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            result = _result(evidence, ReplacementOutcome.CONFIRMED, observed_at=observed_at)
            store.stage_confirmed_replacement(handoff_id=prepared.record.handoff_id, result=result)

            hostile = result.model_copy(
                update={
                    "replacement_order": result.replacement_order.model_copy(
                        update={"broker_order_id": "broker-forged-replay"}
                    )
                }
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.stage_confirmed_replacement(
                    handoff_id=prepared.record.handoff_id, result=hostile
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_rejects_non_replacement_result_type(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-confirmed-hostile-type")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.stage_confirmed_replacement(
                    handoff_id=prepared.record.handoff_id, result="not-a-result"
                )
            assert conn.total_changes == before
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# Task5D independent-review remediation (Important 1): the missing durable
# staging primitive for an AMBIGUOUS `ReplacementResult`. `resolve()`'s own
# fresh authentication (`_authenticate_resolution_evidence`'s "AMBIGUOUS"
# branch) requires the replacement order's durable row to already show
# SUBMITTED with a real broker identity before it will accept an AMBIGUOUS
# outcome -- exactly the same "known limitation"
# `stage_confirmed_replacement` closed for CONFIRMED. `_stage_ambiguous_
# projection` above stays a raw-SQL, tests-only representation of "a
# handler's already-durable projection" (used by TestAmbiguousQuarantineAuthority
# to exercise `resolve()`/`get()` in isolation); every test below instead
# drives the real `store.stage_ambiguous_replacement(...)` primitive.
# ---------------------------------------------------------------------------

_AMBIGUOUS_STAGING_TARGET_STATUS = {
    "submitted": OrderStatus.SUBMITTED,
    "canceled": OrderStatus.CANCELED,
    "filled": OrderStatus.FILLED,
}

# `_AMBIGUOUS_PROFILES` (the shared (profile, target_status) parametrize
# list `TestAmbiguousQuarantineAuthority` also uses) is defined later in
# this file -- duplicated here in the same shape so this section can be
# read/collected top-to-bottom without a forward reference.
_AMBIGUOUS_STAGING_PROFILES = [
    pytest.param("submitted", OrderStatus.SUBMITTED, id="submitted"),
    pytest.param("canceled", OrderStatus.CANCELED, id="canceled"),
    pytest.param("filled", OrderStatus.FILLED, id="filled"),
]


def _ambiguous_result_for_staging(
    evidence: dict, profile: str, *, observed_at: datetime
) -> ReplacementResult:
    """Builds a real, fully-evidenced AMBIGUOUS `ReplacementResult` for one
    of the three sanctioned quarantine profiles. Unlike `_result()`'s own
    AMBIGUOUS branch (matched to `_stage_ambiguous_projection`'s raw-SQL
    fixture, which never durably sets `orders.submitted_at`/`updated_at`),
    the "filled" profile here must carry real `submitted_at`/`updated_at`
    evidence: `ExecutionLifecycleStore.ingest_execution_batch` (lifecycle
    authority for a genuine fill -- the only sanctioned way to durably
    stage this profile) requires both non-null for any non-PENDING_SUBMIT
    order."""
    target_status = _AMBIGUOUS_STAGING_TARGET_STATUS[profile]
    if profile == "filled":
        target = _target_order(evidence, status=OrderStatus.FILLED).model_copy(
            update={
                "filled_quantity": evidence["quantity_units"],
                "filled_avg_price": 20.0,
                "submitted_at": EVALUATED_AT,
                "updated_at": observed_at,
            }
        )
    else:
        target = _target_order(evidence, status=target_status)
    replacement = _replacement_order(evidence)
    return ReplacementResult(
        outcome=ReplacementOutcome.AMBIGUOUS,
        target_order=target,
        replacement_order=replacement,
        observed_at=observed_at,
        reconciliation_evidence=ReplacementReconciliationEvidence(
            reason=f"ambiguous-{profile}-observed",
            target_client_order_id=target.client_order_id,
            target_status=target.status,
            replacement_client_order_id=replacement.client_order_id,
            replacement_status=replacement.status,
        ),
    )


def _prestage_ambiguous_filled_lifecycle_fill(conn, result: ReplacementResult) -> None:
    """Mirrors what a real caller (`AdmissionExecutionGateway._route_exit_long`)
    must do before `store.stage_ambiguous_replacement()` can accept the
    "filled" profile: `ProtectiveExitHandoffStore` never imports
    `ExecutionLifecycleStore` (architecture boundary,
    `TestReconcileAmbiguity.
    test_no_handler_lifecycle_or_broker_execution_surface_referenced`), so
    the genuine fill must already be durably routed through
    `ExecutionLifecycleStore.ingest_execution_batch` -- lifecycle authority
    for a genuine fill, never a hand-written fills insert -- by the caller
    first."""
    target = result.target_order
    fill = Fill(
        fill_id=f"protective-exit-ambiguous-fill-{target.client_order_id}",
        client_order_id=target.client_order_id,
        symbol=target.symbol,
        side=OrderSide.SELL,
        quantity=target.filled_quantity,
        price=target.filled_avg_price,
        filled_at=target.updated_at if target.updated_at is not None else result.observed_at,
    )
    ExecutionLifecycleStore(conn).ingest_execution_batch(
        orders=(target,),
        fills=(fill,),
        event_at=result.observed_at,
        protection_expires_at=result.observed_at + timedelta(days=1),
    )


class TestStageAmbiguousReplacement:
    """Stages each sanctioned AMBIGUOUS profile through the real production
    primitive, resolves to AMBIGUOUS, and proves a replay (of staging, of
    resolve, and of the full stage+resolve sequence) is a zero-DML no-op
    that releases neither the superseded protective close reservation nor
    the new strategy-exit close reservation -- the finding's own required
    proof that replay never releases either capital owner."""

    @pytest.mark.parametrize(("profile", "target_status"), _AMBIGUOUS_STAGING_PROFILES)
    def test_stages_each_sanctioned_profile_and_resolve_succeeds(
        self, tmp_path, profile, target_status
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix=f"stage-ambiguous-{profile}")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            result = _ambiguous_result_for_staging(evidence, profile, observed_at=observed_at)
            if profile == "filled":
                _prestage_ambiguous_filled_lifecycle_fill(conn, result)

            store.stage_ambiguous_replacement(handoff_id=prepared.record.handoff_id, result=result)

            target_row = conn.execute(
                "SELECT status, filled_quantity FROM orders WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            ).fetchone()
            replacement_row = conn.execute(
                "SELECT status, broker_order_id FROM orders WHERE client_order_id=?",
                (prepared.record.replacement_client_order_id,),
            ).fetchone()
            assert replacement_row["status"] == "submitted"
            assert replacement_row["broker_order_id"] == result.replacement_order.broker_order_id
            if profile == "submitted":
                assert target_row["status"] == "submitted"
                assert target_row["filled_quantity"] == 0
            elif profile == "canceled":
                assert target_row["status"] == "can" + "celed"
            else:
                assert target_row["status"] == "filled"
                assert target_row["filled_quantity"] == evidence["quantity_units"]

            resolved = store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=result,
                resolved_at=observed_at + timedelta(seconds=1),
            )
            assert resolved.state == "AMBIGUOUS"
            fetched = store.get(resolved.handoff_id)
            assert fetched == resolved

            for reservation_id in (
                evidence["protective_close_reservation_id"],
                prepared.record.strategy_exit_close_reservation_id,
            ):
                reservation = conn.execute(
                    "SELECT release_reason, released_at FROM close_reservations "
                    "WHERE close_reservation_id=?",
                    (reservation_id,),
                ).fetchone()
                assert reservation["release_reason"] is None
                assert reservation["released_at"] is None
        finally:
            conn.close()

    @pytest.mark.parametrize(("profile", "target_status"), _AMBIGUOUS_STAGING_PROFILES)
    def test_replay_before_resolve_is_idempotent_zero_dml(self, tmp_path, profile, target_status):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix=f"stage-ambiguous-replay-pre-{profile}")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            result = _ambiguous_result_for_staging(evidence, profile, observed_at=observed_at)
            if profile == "filled":
                _prestage_ambiguous_filled_lifecycle_fill(conn, result)
            store.stage_ambiguous_replacement(handoff_id=prepared.record.handoff_id, result=result)

            before = conn.total_changes
            if profile == "filled":
                _prestage_ambiguous_filled_lifecycle_fill(conn, result)
            store.stage_ambiguous_replacement(handoff_id=prepared.record.handoff_id, result=result)
            assert conn.total_changes == before
        finally:
            conn.close()

    @pytest.mark.parametrize(("profile", "target_status"), _AMBIGUOUS_STAGING_PROFILES)
    def test_replay_after_resolve_releases_neither_owner_with_zero_dml(
        self, tmp_path, profile, target_status
    ):
        """The finding's own required proof: stage, resolve to AMBIGUOUS,
        then replay (both re-staging and re-resolving with the identical
        result) -- prove zero further DML and that neither the original
        protective-stop's close reservation nor the replacement's own
        strategy-exit close reservation is released, canceled, or otherwise
        mutated by the replay."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix=f"stage-ambiguous-replay-post-{profile}")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            result = _ambiguous_result_for_staging(evidence, profile, observed_at=observed_at)
            if profile == "filled":
                _prestage_ambiguous_filled_lifecycle_fill(conn, result)
            store.stage_ambiguous_replacement(handoff_id=prepared.record.handoff_id, result=result)
            resolved_at = observed_at + timedelta(seconds=1)
            resolved = store.resolve(
                handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
            )
            assert resolved.state == "AMBIGUOUS"

            reservation_ids = (
                evidence["protective_close_reservation_id"],
                prepared.record.strategy_exit_close_reservation_id,
            )
            before_snapshots = {
                reservation_id: dict(
                    conn.execute(
                        "SELECT * FROM close_reservations WHERE close_reservation_id=?",
                        (reservation_id,),
                    ).fetchone()
                )
                for reservation_id in reservation_ids
            }

            before = conn.total_changes
            if profile == "filled":
                _prestage_ambiguous_filled_lifecycle_fill(conn, result)
            store.stage_ambiguous_replacement(handoff_id=prepared.record.handoff_id, result=result)
            replayed = store.resolve(
                handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
            )
            assert conn.total_changes == before, "a replay of stage+resolve must make zero DML"
            assert replayed == resolved

            for reservation_id in reservation_ids:
                after_snapshot = dict(
                    conn.execute(
                        "SELECT * FROM close_reservations WHERE close_reservation_id=?",
                        (reservation_id,),
                    ).fetchone()
                )
                assert after_snapshot == before_snapshots[reservation_id]
                assert after_snapshot["release_reason"] is None
                assert after_snapshot["released_at"] is None

            # Routing the identical trigger through the gateway's own "no
            # live target" resolver again must also report the still-live
            # AMBIGUOUS handoff -- never a fresh target -- so a caller can
            # never re-attempt admission against a capital owner this
            # quarantine already claims.
            resolved_live_target = store.resolve_live_target_for_exit(
                trigger_key=evidence["exit_trigger_key"]
            )
            assert resolved_live_target.target is None
            assert resolved_live_target.existing_handoff is not None
            assert resolved_live_target.existing_handoff.state == "AMBIGUOUS"
        finally:
            conn.close()

    def test_rejects_unknown_handoff_without_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-ambiguous-unknown-handoff")
            store = _store(conn, evidence=evidence)
            result = _ambiguous_result_for_staging(evidence, "submitted", observed_at=EVALUATED_AT)
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffNotFoundError):
                store.stage_ambiguous_replacement(handoff_id="peh-does-not-exist", result=result)
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_rejects_non_ambiguous_outcome_without_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-ambiguous-wrong-outcome")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            result = _result(evidence, ReplacementOutcome.CONFIRMED, observed_at=EVALUATED_AT)
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.stage_ambiguous_replacement(
                    handoff_id=prepared.record.handoff_id, result=result
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_rejects_non_replacement_result_type(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-ambiguous-hostile-type")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.stage_ambiguous_replacement(
                    handoff_id=prepared.record.handoff_id, result="not-a-result"
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    @pytest.mark.parametrize(
        ("leg", "field", "value"),
        [
            ("target", "client_order_id", "tb-other-target"),
            ("target", "broker_order_id", "broker-other-target"),
            ("target", "symbol", "QQQ"),
            ("target", "quantity", 99.0),
            ("target", "stop_price", 19.99),
            ("replacement", "client_order_id", "tb-other-replacement"),
            ("replacement", "quantity", 99.0),
        ],
    )
    def test_rejects_hostile_result_before_any_write(self, tmp_path, leg, field, value):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix=f"stage-ambiguous-hostile-{leg}-{field}")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            clean = _ambiguous_result_for_staging(evidence, "submitted", observed_at=observed_at)
            order = clean.target_order if leg == "target" else clean.replacement_order
            hostile_order = order.model_copy(update={field: value})
            hostile = clean.model_copy(
                update={"target_order" if leg == "target" else "replacement_order": hostile_order}
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.stage_ambiguous_replacement(
                    handoff_id=prepared.record.handoff_id, result=hostile
                )
            assert conn.total_changes == before
            assert (
                conn.execute(
                    "SELECT status FROM orders WHERE client_order_id=?",
                    (evidence["target_client_order_id"],),
                ).fetchone()["status"]
                == "submitted"
            )
            assert (
                conn.execute(
                    "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                    (prepared.record.handoff_id,),
                ).fetchone()["state"]
                == "PREPARED"
            )
        finally:
            conn.close()

    def test_rejects_replay_with_disagreeing_result_without_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-ambiguous-replay-conflict")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            result = _ambiguous_result_for_staging(evidence, "submitted", observed_at=observed_at)
            store.stage_ambiguous_replacement(handoff_id=prepared.record.handoff_id, result=result)

            hostile = result.model_copy(
                update={
                    "replacement_order": result.replacement_order.model_copy(
                        update={"broker_order_id": "broker-forged-replay"}
                    )
                }
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.stage_ambiguous_replacement(
                    handoff_id=prepared.record.handoff_id, result=hostile
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_rejects_missing_replacement_order_without_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="stage-ambiguous-missing-replacement")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            observed_at = EVALUATED_AT + timedelta(seconds=3)
            result = _ambiguous_result_for_staging(
                evidence, "submitted", observed_at=observed_at
            ).model_copy(update={"replacement_order": None})
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.stage_ambiguous_replacement(
                    handoff_id=prepared.record.handoff_id, result=result
                )
            assert conn.total_changes == before
        finally:
            conn.close()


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


class TestPrepareAndGetConfigSnapshot:
    """Independent-review remediation (Finding 1, fifth pass): proves
    `config_dir` is genuinely threaded end-to-end through both `prepare()`
    (`_prepare_on_connection`'s own `_resolve_time_in_force` call) and the
    resulting PREPARED row's own `get()` re-verification (`_verify_
    referenced_graph_authority`) -- never silently re-resolved against the
    committed default at either step. A config_dir remapping SPY to
    crypto resolves BTC/USD's own real production terms (STOP_LIMIT/GTC);
    seeding the durable target/parent orders to already carry that exact
    shape lets `prepare()` under the divergent config durably bind
    'gtc'/'stop_limit' into the handoff row, which the same divergent
    config's own `get()` call must still accept while the committed
    default's `get()` call -- now resolving SPY's ordinary equity
    'day'/'stop' terms -- must disagree with that exact durable snapshot."""

    def test_prepare_and_get_use_the_same_explicit_divergent_config_snapshot(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            divergent_config_dir = tmp_path / "divergent_config"
            divergent_config_dir.mkdir()
            divergent_settings_yaml = (
                "environment: paper\n"
                "timezone: UTC\n"
                "symbols:\n"
                "  - symbol: SPY\n"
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

            # `trg_protective_exit_handoffs_prepared_shape`'s own SQL-level
            # authority (`phase8_expected_time_in_force_for_symbol`) is
            # captured once per connection at registration time -- a real
            # run always registers it against that exact run's own
            # config_dir (see `tradebot.backtest.runner`'s own
            # `register_phase8_execution_sql_functions` call) before ever
            # calling `prepare()`; this test does the identical thing for
            # its own divergent snapshot.
            from tradebot.execution.admission.phase8_execution_schema import (
                register_phase8_execution_sql_functions,
            )

            register_phase8_execution_sql_functions(conn, config_dir=divergent_config_dir)

            # The target/parent orders' own durable shape already matches
            # what SPY's real crypto-remapped config resolves to (STOP_
            # LIMIT/GTC) -- exactly what a genuine prepare() under the
            # divergent config itself requires the live target to already
            # carry.
            evidence = _seed_baseline(
                conn,
                suffix="prepare-get-config-snapshot",
                symbol="SPY",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                limit_price_scaled=1950,
                parent_entry_time_in_force="gtc",
            )
            divergent_store = ProtectiveExitHandoffStore(
                conn, _broker_for(evidence), config_dir=divergent_config_dir
            )

            prepared = divergent_store.prepare(**_prepare_kwargs(evidence))
            assert prepared.record.target_time_in_force == "gtc"
            assert prepared.record.target_order_type == "stop_limit"

            # The identical divergent config still accepts this exact
            # PREPARED row on a fresh get() call.
            refetched = divergent_store.get(prepared.record.handoff_id)
            assert refetched == prepared.record

            # The committed default (SPY as equity: day/stop) now
            # disagrees with this row's own durable gtc/stop_limit
            # snapshot -- surfaced by `_verify_handoff_row_integrity`'s own
            # canonical-content rebuild, which fails closed the instant the
            # config-resolved expected time_in_force disagrees with the
            # row's own immutable snapshot value.
            default_store = ProtectiveExitHandoffStore(conn, _broker_for(evidence))
            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                default_store.get(prepared.record.handoff_id)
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

    def test_stale_protective_close_reservation_expiry_does_not_block_prepare(self, tmp_path):
        """Task5D Important 2 remediation (Mark, 2026-08-10 binding
        decision): the protective_stop close reservation's own `expires_at`
        is initial OTO materialization/retry metadata only
        (`OtoProtectionLifecycleStore.materialize_from_entry_fill`'s own
        first-materialization deadline) -- it must never invalidate a later
        handoff prepared against a still-open, still-SUBMITTED/ACTIVE
        episode. `prepare()` must succeed even though this reservation's own
        `expires_at` is already at or before `evaluated_at`."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="miss-stale-reservation")
            conn.execute(
                "UPDATE close_reservations SET expires_at = ? WHERE close_reservation_id = ?",
                ("2026-08-09T15:00:30+00:00", evidence["protective_close_reservation_id"]),
            )
            conn.commit()
            store = _store(conn, evidence=evidence)

            prepared = store.prepare(**_prepare_kwargs(evidence))

            assert prepared.record.state == "PREPARED"
            assert prepared.record.superseded_close_reservation_id == (
                evidence["protective_close_reservation_id"]
            )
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

    @pytest.mark.parametrize(
        "reservation_key",
        ["protective_close_reservation_id", "strategy_exit_close_reservation_id"],
    )
    def test_get_rejects_prepared_close_reservation_requested_quantity_drift(
        self, tmp_path, reservation_key
    ):
        """PREPARED replay authenticates both reservations' exact counters."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, f"prepared-requested-drift-{reservation_key}"
            )
            reservation_id = (
                evidence[reservation_key]
                if reservation_key in evidence
                else getattr(prepared.record, reservation_key)
            )
            _mutate_immutable_field(
                conn,
                table="close_reservations",
                set_clause="requested_quantity = 99",
                where_clause="close_reservation_id = ?",
                params=(reservation_id,),
                bypass_check_constraints=True,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    @pytest.mark.parametrize(
        ("case_id", "seed_overrides", "set_clause"),
        [
            pytest.param("stop-type", {}, "protective_order_type = 'stop_limit'"),
            pytest.param(
                "stop-limit-price",
                {
                    "strategy_id": "btc_mean_reversion",
                    "symbol": "BTC/USD",
                    "target_order_type": "stop_limit",
                    "target_time_in_force": "gtc",
                    "limit_price_scaled": 1950,
                    "parent_entry_time_in_force": "gtc",
                },
                "limit_price = 1951",
            ),
            pytest.param("parent-link", {}, "parent_client_order_id = 'tb-target-forged'"),
        ],
    )
    def test_get_rejects_prepared_oto_companion_authority_drift(
        self, tmp_path, case_id, seed_overrides, set_clause
    ):
        """The v6 companion is immutable PREPARED graph authority."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn, suffix=f"prepared-companion-{case_id}", **seed_overrides
            )
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            _mutate_immutable_field(
                conn,
                table="oto_expected_child_protective_limits",
                set_clause=set_clause,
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

    @pytest.mark.parametrize(
        ("reservation_key", "set_clause"),
        [
            pytest.param(
                "protective_close_reservation_id",
                "expected_client_order_id = 'tb-target-forged'",
                id="old-expected-client-order",
            ),
            pytest.param(
                "protective_close_reservation_id",
                "client_order_id_scheme = 'legacy'",
                id="old-scheme",
            ),
            pytest.param(
                "strategy_exit_close_reservation_id",
                "client_order_id_scheme_version = 2",
                id="exit-scheme-version",
            ),
            pytest.param(
                "protective_close_reservation_id",
                "originating_contingent_authorization_id = 'cpa-forged'",
                id="old-originating-cpa",
            ),
            pytest.param(
                "protective_close_reservation_id",
                "trigger_key = 'trg-forged'",
                id="old-parent-trigger",
            ),
        ],
    )
    def test_get_rejects_prepared_close_reservation_identity_provenance_drift(
        self, tmp_path, reservation_key, set_clause
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, f"prepared-provenance-{reservation_key}-{set_clause.split()[0]}"
            )
            reservation_id = (
                evidence[reservation_key]
                if reservation_key in evidence
                else getattr(prepared.record, reservation_key)
            )
            _mutate_immutable_field(
                conn,
                table="close_reservations",
                set_clause=set_clause,
                where_clause="close_reservation_id = ?",
                params=(reservation_id,),
                bypass_check_constraints=True,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_prepared_protective_stop_mode_drift(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(conn, "prepared-stop-mode")
            _mutate_immutable_field(
                conn,
                table="protective_stops",
                set_clause="protection_mode = 'manual'",
                where_clause="protective_stop_id = ?",
                params=(evidence["protective_stop_id"],),
                bypass_check_constraints=True,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
            assert conn.total_changes == before, "a rejected get() must make zero DML"
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "set_clause",
        [
            "max_attributed_quantity_reached = 99",
            "actual_avg_entry_price = 2501",
            "price_scale = 3",
            "opened_at = '2026-08-09T15:01:00+00:00'",
        ],
    )
    def test_get_rejects_prepared_episode_economics_drift(self, tmp_path, set_clause):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = self._seed_and_prepare(
                conn, f"prepared-episode-{set_clause.split()[0]}"
            )
            _mutate_immutable_field(
                conn,
                table="position_episodes",
                set_clause=set_clause,
                where_clause="position_episode_id = ?",
                params=(evidence["position_episode_id"],),
                bypass_check_constraints=True,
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
# Task 5C3 remediation: get() and a replayed resolve() against an
# already-terminal (CONFIRMED/ABORTED/FILLED_INSTEAD) handoff must
# authenticate the complete referenced relationship graph at its own
# terminal projection, not just the handful of state/status fields the
# pre-remediation shallow terminal verifier checked. Every scenario below
# is a real-SQLite mutation applied strictly *after* a real resolve()
# already made the handoff terminal.
# ---------------------------------------------------------------------------


_TERMINAL_GRAPH_DRIFT_SCENARIOS = [
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "orders",
        "client_order_id",
        "target_client_order_id",
        "canonical_identity = 'forged-target-identity'",
        {},
        False,
        id="terminal-target-canonical-identity",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "orders",
        "client_order_id",
        "replacement_client_order_id",
        "canonical_identity = 'forged-replacement-identity'",
        {},
        False,
        id="terminal-replacement-canonical-identity",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "stop_price = 1.0",
        {},
        False,
        id="terminal-parent-stop-price",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "filled_avg_price = 26.0",
        {},
        False,
        id="terminal-parent-fill-price",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "canonical_identity = 'forged-parent-identity'",
        {},
        False,
        id="terminal-parent-canonical-identity",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "orders",
        "client_order_id",
        "target_client_order_id",
        "broker_order_id = 'broker-forged'",
        {},
        False,
        id="terminal-target-broker-order-id",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "orders",
        "client_order_id",
        "target_client_order_id",
        "quantity = quantity + 1",
        {},
        False,
        id="terminal-target-quantity",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "orders",
        "client_order_id",
        "target_client_order_id",
        "stop_price = stop_price + 1",
        {},
        False,
        id="terminal-target-stop-price",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "orders",
        "client_order_id",
        "target_client_order_id",
        "limit_price = limit_price + 100",
        dict(
            strategy_id="btc_mean_reversion",
            symbol="BTC/USD",
            target_order_type="stop_limit",
            target_time_in_force="gtc",
            limit_price_scaled=1950,
            parent_entry_time_in_force="gtc",
        ),
        False,
        id="terminal-target-limit-price",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "orders",
        "client_order_id",
        "replacement_client_order_id",
        "broker_order_id = ''",
        {},
        False,
        id="terminal-replacement-broker-order-id",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "orders",
        "client_order_id",
        "replacement_client_order_id",
        "filled_quantity = 1.0",
        {},
        False,
        id="terminal-replacement-filled-quantity",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "release_reason = 'operator_abandonment'",
        {},
        False,
        id="terminal-superseded-release-reason",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "released_at = '2026-08-09T15:01:03+00:00'",
        {},
        False,
        id="terminal-superseded-released-at",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "parent_entry_reservation_id = 'er-forged'",
        {},
        False,
        id="terminal-superseded-parent-link",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "quantity_scale = 4",
        {},
        False,
        id="terminal-exit-quantity-scale",
    ),
    pytest.param(
        ReplacementOutcome.REJECTED_NO_CHANGE,
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "release_reason = 'operator_abandonment'",
        {},
        False,
        id="terminal-aborted-exit-release-reason",
    ),
    pytest.param(
        ReplacementOutcome.FILLED_INSTEAD,
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "released_at = '2026-08-09T15:01:03+00:00'",
        {},
        False,
        id="terminal-filled-instead-exit-released-at",
    ),
    pytest.param(
        ReplacementOutcome.FILLED_INSTEAD,
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "strategy_id = 'someone_else'",
        {},
        False,
        id="terminal-filled-instead-superseded-strategy",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "state = 'TERMINAL'",
        {},
        False,
        id="terminal-cpa-state",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "authorized_quantity = authorized_quantity + 1",
        {},
        False,
        id="terminal-cpa-authorized-quantity",
    ),
    pytest.param(
        ReplacementOutcome.CONFIRMED,
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "activated_quantity = 0",
        {},
        True,
        id="terminal-cpa-activated-quantity",
    ),
]


class TestGetTerminalGraphAuthority:
    """`get()` (and a replayed `resolve()`) against an already-terminal
    (CONFIRMED/ABORTED/FILLED_INSTEAD) handoff must authenticate the
    complete referenced relationship graph at its own terminal projection
    -- parent entry order/reservation/envelope, position episode,
    superseded/strategy-exit close reservations (including linkage and
    exact release_reason/released_at), protective stop, target/replacement
    order full identity/economics/lifecycle, the CONVERTED contingent
    protective authorization, and the resolved OTO expected child -- not
    just the handful of state/status fields the pre-remediation shallow
    terminal verifier checked. Every scenario is a real-SQLite mutation
    applied strictly *after* a real `resolve()` already made the handoff
    terminal, proving `get()`/a disagreeing replay currently still returns/
    re-confirms the now-untrustworthy record instead of raising."""

    _ids = staticmethod(TestGetReferencedGraphAuthority._ids)

    @pytest.mark.parametrize(
        "set_clause", ["action = 'exit_long'", "strategy_id = 'forged_strategy'", "symbol = 'QQQ'"]
    )
    def test_get_rejects_terminal_parent_entry_envelope_drift(self, tmp_path, set_clause):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, "terminal-parent-envelope", ReplacementOutcome.REJECTED_NO_CHANGE
            )
            _mutate_immutable_field(
                conn,
                table="trigger_signal_envelopes",
                set_clause=set_clause,
                where_clause="trigger_key = ?",
                params=("trg-entry-terminal-parent-envelope",),
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before
        finally:
            conn.close()

    @staticmethod
    def _seed_and_resolve(conn, suffix, outcome, **seed_overrides):
        evidence = _seed_baseline(conn, suffix=suffix, **seed_overrides)
        store = _store(conn, evidence=evidence)
        prepared = store.prepare(**_prepare_kwargs(evidence))
        resolved_at = EVALUATED_AT + timedelta(seconds=2)
        if outcome is ReplacementOutcome.CONFIRMED:
            _stage_confirmed_projection(conn, evidence, prepared)
        result = _result(evidence, outcome, observed_at=resolved_at)
        if outcome is ReplacementOutcome.FILLED_INSTEAD:
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(result.target_order,),
                fills=(
                    Fill(
                        client_order_id=result.target_order.client_order_id,
                        fill_id=f"fill-{suffix}",
                        symbol=evidence["symbol"],
                        side=OrderSide.SELL,
                        quantity=evidence["quantity_units"],
                        price=20.0,
                        filled_at=resolved_at,
                    ),
                ),
                event_at=resolved_at,
                protection_expires_at=EXPIRES_AT,
            )
        resolved = store.resolve(
            handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
        )
        return evidence, store, prepared, resolved

    @pytest.mark.parametrize(
        (
            "outcome",
            "table",
            "pk_column",
            "id_key",
            "set_clause",
            "seed_overrides",
            "bypass_check_constraints",
        ),
        _TERMINAL_GRAPH_DRIFT_SCENARIOS,
    )
    def test_get_rejects_terminal_referenced_row_drift(
        self,
        tmp_path,
        outcome,
        table,
        pk_column,
        id_key,
        set_clause,
        seed_overrides,
        bypass_check_constraints,
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, f"terminal-get-{id_key}-{outcome.value}", outcome, **seed_overrides
            )
            ids = self._ids(evidence, prepared)
            _mutate_immutable_field(
                conn,
                table=table,
                set_clause=set_clause,
                where_clause=f"{pk_column} = ?",
                params=(ids[id_key],),
                bypass_check_constraints=bypass_check_constraints,
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before, "a rejected terminal get() must make zero DML"
        finally:
            conn.close()

    # -- OTO expected child / resolved child companion ---------------------

    def test_get_rejects_terminal_oto_child_identity_drift(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, "terminal-get-oto-child-identity", ReplacementOutcome.CONFIRMED
            )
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
                store.get(resolved.handoff_id)
            assert conn.total_changes == before, "a rejected terminal get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_terminal_oto_expected_child_order_type_drift(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, "terminal-get-oto-expected-order-type", ReplacementOutcome.CONFIRMED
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
                store.get(resolved.handoff_id)
            assert conn.total_changes == before, "a rejected terminal get() must make zero DML"
        finally:
            conn.close()

    # -- FILLED_INSTEAD's durable fill authority, recomputed every call ----

    def test_get_rejects_appended_fill_after_filled_instead(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, "terminal-get-fill-appended", ReplacementOutcome.FILLED_INSTEAD
            )
            conn.execute(
                "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
                "filled_at) VALUES (?, ?, ?, 'sell', ?, ?, ?)",
                (
                    "fill-terminal-get-fill-appended-extra",
                    evidence["target_client_order_id"],
                    evidence["symbol"],
                    1.0,
                    20.0,
                    EVALUATED_AT.isoformat(),
                ),
            )
            conn.commit()
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before, "a rejected terminal get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_tampered_fill_price_after_filled_instead(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, "terminal-get-fill-tampered-price", ReplacementOutcome.FILLED_INSTEAD
            )
            conn.execute(
                "UPDATE fills SET price = 21.0 WHERE client_order_id = ?",
                (evidence["target_client_order_id"],),
            )
            conn.commit()
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before, "a rejected terminal get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_wrong_order_fill_aggregate_after_filled_instead(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, "terminal-get-fill-wrong-order-aggregate", ReplacementOutcome.FILLED_INSTEAD
            )
            _mutate_immutable_field(
                conn,
                table="orders",
                set_clause="filled_avg_price = 20.5",
                where_clause="client_order_id = ?",
                params=(evidence["target_client_order_id"],),
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before, "a rejected terminal get() must make zero DML"
        finally:
            conn.close()

    # -- replayed resolve() must reach the identical complete verifier -----

    def test_resolve_replay_rejects_terminal_parent_entry_drift(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, "terminal-replay-parent-drift", ReplacementOutcome.CONFIRMED
            )
            _mutate_immutable_field(
                conn,
                table="orders",
                set_clause="strategy_id = 'someone_else'",
                where_clause="client_order_id = ?",
                params=(evidence["parent_entry_client_order_id"],),
            )
            resolved_at = EVALUATED_AT + timedelta(seconds=2)
            result = _result(evidence, ReplacementOutcome.CONFIRMED, observed_at=resolved_at)
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.resolve(
                    handoff_id=resolved.handoff_id, result=result, resolved_at=resolved_at
                )
            assert conn.total_changes == before, "a rejected replay must make zero DML"
        finally:
            conn.close()

    def test_resolve_replay_rejects_appended_fill_after_filled_instead(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, "terminal-replay-fill-appended", ReplacementOutcome.FILLED_INSTEAD
            )
            conn.execute(
                "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
                "filled_at) VALUES (?, ?, ?, 'sell', ?, ?, ?)",
                (
                    "fill-terminal-replay-fill-appended-extra",
                    evidence["target_client_order_id"],
                    evidence["symbol"],
                    1.0,
                    20.0,
                    EVALUATED_AT.isoformat(),
                ),
            )
            conn.commit()
            resolved_at = EVALUATED_AT + timedelta(seconds=2)
            result = _result(evidence, ReplacementOutcome.FILLED_INSTEAD, observed_at=resolved_at)
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.resolve(
                    handoff_id=resolved.handoff_id, result=result, resolved_at=resolved_at
                )
            assert conn.total_changes == before, "a rejected replay must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_terminal_oto_companion_parent_link_drift(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, "terminal-companion-parent", ReplacementOutcome.CONFIRMED
            )
            _mutate_immutable_field(
                conn,
                table="oto_expected_child_protective_limits",
                set_clause="parent_client_order_id = 'tb-target-forged'",
                where_clause="expected_child_spec_id = (SELECT identity_source_id FROM "
                "close_reservations WHERE close_reservation_id = ?)",
                params=(evidence["protective_close_reservation_id"],),
                bypass_check_constraints=True,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before, "a rejected terminal get() must make zero DML"
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "set_clause",
        [
            "originating_contingent_authorization_id = 'cpa-forged'",
            "trigger_key = 'trg-forged'",
        ],
    )
    def test_get_rejects_terminal_old_provenance_link_drift(self, tmp_path, set_clause):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn,
                f"terminal-old-provenance-{set_clause.split()[0]}",
                ReplacementOutcome.CONFIRMED,
            )
            _mutate_immutable_field(
                conn,
                table="close_reservations",
                set_clause=set_clause,
                where_clause="close_reservation_id = ?",
                params=(evidence["protective_close_reservation_id"],),
                bypass_check_constraints=True,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before, "a rejected terminal get() must make zero DML"
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "set_clause",
        ["protection_mode = 'manual'", "parent_entry_reservation_id = 'er-forged'"],
    )
    def test_get_rejects_terminal_protective_stop_authority_drift(self, tmp_path, set_clause):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, f"terminal-stop-{set_clause.split()[0]}", ReplacementOutcome.CONFIRMED
            )
            _mutate_immutable_field(
                conn,
                table="protective_stops",
                set_clause=set_clause,
                where_clause="protective_stop_id = ?",
                params=(evidence["protective_stop_id"],),
                bypass_check_constraints=True,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before, "a rejected terminal get() must make zero DML"
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "set_clause",
        [
            "expected_client_order_id = 'tb-entry-forged'",
            "client_order_id_scheme = 'legacy'",
            "client_order_id_scheme_version = 2",
            "identity_source_id = 'trg-forged'",
            "claimed_at = 0",
        ],
    )
    def test_terminal_parent_entry_provenance_drift_rejected_by_get_and_replay(
        self, tmp_path, set_clause
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn,
                f"terminal-parent-provenance-{set_clause.split()[0]}",
                ReplacementOutcome.CONFIRMED,
            )
            _mutate_immutable_field(
                conn,
                table="entry_reservations",
                set_clause=set_clause,
                where_clause="entry_reservation_id = ?",
                params=(evidence["entry_reservation_id"],),
                bypass_check_constraints=True,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before
            result = _result(
                evidence,
                ReplacementOutcome.CONFIRMED,
                observed_at=EVALUATED_AT + timedelta(seconds=2),
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.resolve(
                    handoff_id=resolved.handoff_id,
                    result=result,
                    resolved_at=EVALUATED_AT + timedelta(seconds=2),
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "set_clause",
        [
            "max_attributed_quantity_reached = 99",
            "actual_avg_entry_price = 2501",
            "price_scale = 3",
            "opened_at = '2026-08-09T15:01:00+00:00'",
            "opening_entry_reservation_id = 'er-forged'",
            "opening_fill_id = 'fill-forged'",
        ],
    )
    def test_terminal_episode_drift_rejected_by_get_and_replay(self, tmp_path, set_clause):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, f"terminal-episode-{set_clause.split()[0]}", ReplacementOutcome.CONFIRMED
            )
            _mutate_immutable_field(
                conn,
                table="position_episodes",
                set_clause=set_clause,
                where_clause="position_episode_id = ?",
                params=(evidence["position_episode_id"],),
                bypass_check_constraints=True,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before
            result = _result(
                evidence,
                ReplacementOutcome.CONFIRMED,
                observed_at=EVALUATED_AT + timedelta(seconds=2),
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.resolve(
                    handoff_id=resolved.handoff_id,
                    result=result,
                    resolved_at=EVALUATED_AT + timedelta(seconds=2),
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    @pytest.mark.parametrize("drift", ["append", "quantity", "price", "symbol", "side"])
    def test_terminal_parent_fill_drift_rejected_by_get_and_replay(self, tmp_path, drift):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, f"terminal-parent-fill-{drift}", ReplacementOutcome.CONFIRMED
            )
            if drift == "append":
                conn.execute(
                    "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
                    "filled_at) VALUES (?, ?, ?, 'buy', ?, 25.0, ?)",
                    (
                        f"fill-parent-extra-{drift}",
                        evidence["parent_entry_client_order_id"],
                        evidence["symbol"],
                        1.0,
                        EVALUATED_AT.isoformat(),
                    ),
                )
                conn.commit()
            else:
                value = {
                    "quantity": "quantity = 99.0",
                    "price": "price = 26.0",
                    "symbol": "symbol = 'QQQ'",
                    "side": "side = 'sell'",
                }[drift]
                _mutate_immutable_field(
                    conn,
                    table="fills",
                    set_clause=value,
                    where_clause="client_order_id = ?",
                    params=(evidence["parent_entry_client_order_id"],),
                    bypass_check_constraints=True,
                )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before
            result = _result(
                evidence,
                ReplacementOutcome.CONFIRMED,
                observed_at=EVALUATED_AT + timedelta(seconds=2),
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.resolve(
                    handoff_id=resolved.handoff_id,
                    result=result,
                    resolved_at=EVALUATED_AT + timedelta(seconds=2),
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    @pytest.mark.parametrize(
        ("outcome", "reservation_key", "set_clause"),
        [
            pytest.param(
                ReplacementOutcome.CONFIRMED,
                "protective_close_reservation_id",
                "released_quantity = 99",
                id="confirmed-old-released-counter",
            ),
            pytest.param(
                ReplacementOutcome.REJECTED_NO_CHANGE,
                "strategy_exit_close_reservation_id",
                "granted_quantity = 99.5",
                id="aborted-exit-real-granted-counter",
            ),
            pytest.param(
                ReplacementOutcome.FILLED_INSTEAD,
                "protective_close_reservation_id",
                "filled_quantity = 99",
                id="filled-instead-old-filled-counter",
            ),
        ],
    )
    def test_terminal_counter_drift_rejected_by_get_and_replay(
        self, tmp_path, outcome, reservation_key, set_clause
    ):
        """v8 terminal projections remain authoritative on every read/replay."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = self._seed_and_resolve(
                conn, f"terminal-counter-{outcome.value}", outcome
            )
            reservation_id = (
                evidence[reservation_key]
                if reservation_key in evidence
                else getattr(prepared.record, reservation_key)
            )
            _mutate_immutable_field(
                conn,
                table="close_reservations",
                set_clause=set_clause,
                where_clause="close_reservation_id = ?",
                params=(reservation_id,),
                bypass_check_constraints=True,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before, "a rejected terminal get() must make zero DML"

            resolved_at = EVALUATED_AT + timedelta(seconds=2)
            result = _result(evidence, outcome, observed_at=resolved_at)
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.resolve(
                    handoff_id=resolved.handoff_id, result=result, resolved_at=resolved_at
                )
            assert conn.total_changes == before, "a rejected replay must make zero DML"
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


# ---------------------------------------------------------------------------
# Task 5C4B1: PREPARED -> AMBIGUOUS quarantine authority. Exactly three
# sanctioned target/reservation/stop/episode profiles ("submitted",
# "canceled", "filled"), zero release/counter DML on either the superseded
# protective or the new strategy-exit close reservation, and the same depth
# of referenced-graph authentication the C3 terminal path performs for
# CONFIRMED/ABORTED/FILLED_INSTEAD -- proven with real-SQLite mutations
# applied strictly after a real AMBIGUOUS resolve(), never mocked.
# ---------------------------------------------------------------------------

_AMBIGUOUS_PROFILES = [
    pytest.param("submitted", OrderStatus.SUBMITTED, id="submitted"),
    pytest.param("canceled", OrderStatus.CANCELED, id="canceled"),
    pytest.param("filled", OrderStatus.FILLED, id="filled"),
]

_AMBIGUOUS_SYMBOL_CASES = [
    pytest.param(
        {
            "strategy_id": "spy_mean_reversion",
            "symbol": "SPY",
            "target_order_type": "stop",
            "target_time_in_force": "day",
            "limit_price_scaled": None,
            "parent_entry_time_in_force": "day",
        },
        id="SPY-day-stop",
    ),
    pytest.param(
        {
            "strategy_id": "btc_mean_reversion",
            "symbol": "BTC/USD",
            "target_order_type": "stop_limit",
            "target_time_in_force": "gtc",
            "limit_price_scaled": 1950,
            "parent_entry_time_in_force": "gtc",
        },
        id="BTCUSD-gtc-stop-limit",
    ),
]


def _seed_prepare_and_stage_ambiguous(conn, suffix, profile, **seed_overrides):
    evidence = _seed_baseline(conn, suffix=suffix, **seed_overrides)
    store = _store(conn, evidence=evidence)
    prepared = store.prepare(**_prepare_kwargs(evidence))
    _stage_ambiguous_projection(conn, evidence, prepared, profile)
    return evidence, store, prepared


_AMBIGUOUS_GRAPH_DRIFT_SCENARIOS = [
    pytest.param(
        "orders",
        "client_order_id",
        "target_client_order_id",
        "canonical_identity = 'forged-target-identity'",
        id="target-canonical-identity",
    ),
    pytest.param(
        "orders",
        "client_order_id",
        "replacement_client_order_id",
        "canonical_identity = 'forged-replacement-identity'",
        id="replacement-canonical-identity",
    ),
    pytest.param(
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "filled_avg_price = 26.0",
        id="parent-fill-price",
    ),
    pytest.param(
        "orders",
        "client_order_id",
        "parent_entry_client_order_id",
        "canonical_identity = 'forged-parent-identity'",
        id="parent-canonical-identity",
    ),
    pytest.param(
        "close_reservations",
        "close_reservation_id",
        "protective_close_reservation_id",
        "release_reason = 'operator_abandonment'",
        id="old-release-reason",
    ),
    pytest.param(
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "released_at = '2026-08-09T15:01:03+00:00'",
        id="exit-released-at",
    ),
    pytest.param(
        "close_reservations",
        "close_reservation_id",
        "strategy_exit_close_reservation_id",
        "quantity_scale = 4",
        id="exit-quantity-scale",
    ),
    pytest.param(
        "protective_stops",
        "protective_stop_id",
        "protective_stop_id",
        "covered_quantity = 1",
        id="stop-covered-quantity",
    ),
    pytest.param(
        "position_episodes",
        "position_episode_id",
        "position_episode_id",
        "strategy_id = 'someone_else'",
        id="episode-strategy",
    ),
    pytest.param(
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "authorized_quantity = authorized_quantity + 1",
        id="cpa-authorized-quantity",
    ),
    pytest.param(
        "contingent_protective_authorizations",
        "contingent_authorization_id",
        "contingent_authorization_id",
        "state = 'TERMINAL'",
        id="cpa-state",
    ),
    pytest.param(
        "oto_children",
        "child_client_order_id",
        "target_client_order_id",
        "child_client_order_id = 'tb-target-forged'",
        id="oto-child-identity",
    ),
]


class TestAmbiguousQuarantineAuthority:
    """PREPARED -> AMBIGUOUS only for exactly three sanctioned profiles;
    zero release/counter DML; complete referenced-graph authentication
    mirroring C3's terminal depth; exact-replay/replay-conflict/
    chronology/attack coverage. All five committed symbols are exercised
    elsewhere in this file's DAY/STOP + GTC/STOP_LIMIT matrices -- here
    every scenario runs against both the DAY-equity and the BTC/USD
    GTC/STOP_LIMIT shape."""

    @pytest.mark.parametrize(("profile", "target_status"), _AMBIGUOUS_PROFILES)
    @pytest.mark.parametrize("symbol_kwargs", _AMBIGUOUS_SYMBOL_CASES)
    def test_resolve_accepts_sanctioned_profile_with_zero_release_dml(
        self, tmp_path, symbol_kwargs, profile, target_status
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            suffix = f"ambiguous-{profile}-{symbol_kwargs['symbol'].replace('/', '')}"
            evidence, store, prepared = _seed_prepare_and_stage_ambiguous(
                conn, suffix, profile, **symbol_kwargs
            )
            resolved_at = EVALUATED_AT + timedelta(seconds=1)
            result = _result(
                evidence,
                ReplacementOutcome.AMBIGUOUS,
                observed_at=resolved_at,
                target_status=target_status,
            )
            before = conn.total_changes
            resolved = store.resolve(
                handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
            )
            assert resolved.state == "AMBIGUOUS"
            assert resolved.canonical_ambiguity_reconciliation_json is None
            assert conn.total_changes == before + 1, (
                "AMBIGUOUS must make exactly one DML (the handoff's own transition) "
                "and zero release/counter DML on either reservation"
            )

            for reservation_id in (
                evidence["protective_close_reservation_id"],
                prepared.record.strategy_exit_close_reservation_id,
            ):
                reservation = conn.execute(
                    "SELECT release_reason, released_at FROM close_reservations "
                    "WHERE close_reservation_id=?",
                    (reservation_id,),
                ).fetchone()
                assert reservation["release_reason"] is None
                assert reservation["released_at"] is None

            fetched = store.get(resolved.handoff_id)
            assert fetched == resolved
            restarted_store = _store(conn, evidence=evidence)
            assert restarted_store.get(resolved.handoff_id) == resolved

            before = conn.total_changes
            replayed = store.resolve(
                handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
            )
            assert replayed == resolved
            assert conn.total_changes == before, "an exact replay must make zero DML"
        finally:
            conn.close()

    def test_resolve_ambiguous_replay_rejects_changed_outcome_time_or_evidence(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = _seed_prepare_and_stage_ambiguous(
                conn, "ambiguous-replay-conflict", "submitted"
            )
            resolved_at = EVALUATED_AT + timedelta(seconds=1)
            result = _result(
                evidence,
                ReplacementOutcome.AMBIGUOUS,
                observed_at=resolved_at,
                target_status=OrderStatus.SUBMITTED,
            )
            store.resolve(
                handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffReplayConflictError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id,
                    result=_result(
                        evidence, ReplacementOutcome.REJECTED_NO_CHANGE, observed_at=resolved_at
                    ),
                    resolved_at=resolved_at,
                )
            assert conn.total_changes == before, "changed outcome must make zero DML"

            with pytest.raises(ProtectiveExitHandoffReplayConflictError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id,
                    result=result,
                    resolved_at=resolved_at + timedelta(seconds=1),
                )
            assert conn.total_changes == before, "changed resolved_at must make zero DML"

            hostile_evidence = result.model_copy(
                update={
                    "reconciliation_evidence": result.reconciliation_evidence.model_copy(
                        update={"reason": "different-reason"}
                    )
                }
            )
            with pytest.raises(ProtectiveExitHandoffReplayConflictError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id,
                    result=hostile_evidence,
                    resolved_at=resolved_at,
                )
            assert conn.total_changes == before, "changed evidence must make zero DML"
        finally:
            conn.close()

    def test_resolve_confirmed_handoff_cannot_become_ambiguous(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="ambiguous-vs-confirmed")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            _stage_confirmed_projection(conn, evidence, prepared)
            resolved_at = EVALUATED_AT + timedelta(seconds=1)
            confirmed = store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=_result(evidence, ReplacementOutcome.CONFIRMED, observed_at=resolved_at),
                resolved_at=resolved_at,
            )
            assert confirmed.state == "CONFIRMED"

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffReplayConflictError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id,
                    result=_result(
                        evidence,
                        ReplacementOutcome.AMBIGUOUS,
                        observed_at=resolved_at,
                        target_status=OrderStatus.SUBMITTED,
                    ),
                    resolved_at=resolved_at,
                )
            assert conn.total_changes == before, "a terminal row must never become AMBIGUOUS"
        finally:
            conn.close()

    def test_resolve_ambiguous_rejects_prepared_time_equality(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = _seed_prepare_and_stage_ambiguous(
                conn, "ambiguous-time-equality", "submitted"
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id,
                    result=_result(
                        evidence,
                        ReplacementOutcome.AMBIGUOUS,
                        observed_at=EVALUATED_AT,
                        target_status=OrderStatus.SUBMITTED,
                    ),
                    resolved_at=EVALUATED_AT,
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_resolve_ambiguous_rejects_observed_at_outside_window(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = _seed_prepare_and_stage_ambiguous(
                conn, "ambiguous-observed-window", "submitted"
            )
            resolved_at = EVALUATED_AT + timedelta(seconds=1)
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id,
                    result=_result(
                        evidence,
                        ReplacementOutcome.AMBIGUOUS,
                        observed_at=resolved_at + timedelta(seconds=1),
                        target_status=OrderStatus.SUBMITTED,
                    ),
                    resolved_at=resolved_at,
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    @pytest.mark.parametrize(
        ("leg", "field", "value"),
        [
            ("target", "client_order_id", "tb-other-target"),
            ("target", "broker_order_id", "broker-other-target"),
            ("target", "symbol", "QQQ"),
            ("target", "order_type", OrderType.STOP),
            ("target", "time_in_force", TimeInForce.DAY),
            ("target", "quantity", 99.0),
            ("target", "stop_price", 19.99),
            ("target", "limit_price", 19.49),
            ("target", "status", OrderStatus.FILLED),
            ("replacement", "client_order_id", "tb-other-replacement"),
            ("replacement", "broker_order_id", "broker-other-replacement"),
            ("replacement", "order_type", OrderType.STOP),
            ("replacement", "time_in_force", TimeInForce.DAY),
            ("replacement", "quantity", 99.0),
            ("replacement", "status", OrderStatus.PENDING_SUBMIT),
        ],
    )
    def test_resolve_ambiguous_rejects_hostile_handler_evidence_without_dml(
        self, tmp_path, leg, field, value
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = _seed_prepare_and_stage_ambiguous(
                conn,
                f"ambiguous-hostile-{leg}-{field}",
                "submitted",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                limit_price_scaled=1950,
                parent_entry_time_in_force="gtc",
            )
            resolved_at = EVALUATED_AT + timedelta(seconds=1)
            clean = _result(
                evidence,
                ReplacementOutcome.AMBIGUOUS,
                observed_at=resolved_at,
                target_status=OrderStatus.SUBMITTED,
            )
            order = clean.target_order if leg == "target" else clean.replacement_order
            assert order is not None
            hostile_order = order.model_copy(update={field: value})
            hostile = clean.model_copy(
                update={"target_order" if leg == "target" else "replacement_order": hostile_order}
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id, result=hostile, resolved_at=resolved_at
                )
            assert conn.total_changes == before
            assert (
                conn.execute(
                    "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                    (prepared.record.handoff_id,),
                ).fetchone()["state"]
                == "PREPARED"
            )
        finally:
            conn.close()

    def test_resolve_ambiguous_trigger_failure_rolls_back(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = _seed_prepare_and_stage_ambiguous(
                conn, "ambiguous-trigger-rollback", "submitted"
            )
            conn.execute(
                "CREATE TRIGGER force_ambiguous_handoff_failure BEFORE UPDATE ON "
                "protective_exit_handoffs "
                "BEGIN SELECT RAISE(ABORT, 'forced ambiguous failure'); END"
            )
            conn.commit()
            resolved_at = EVALUATED_AT + timedelta(seconds=1)
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id,
                    result=_result(
                        evidence,
                        ReplacementOutcome.AMBIGUOUS,
                        observed_at=resolved_at,
                        target_status=OrderStatus.SUBMITTED,
                    ),
                    resolved_at=resolved_at,
                )
            assert conn.total_changes == before
            assert (
                conn.execute(
                    "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                    (prepared.record.handoff_id,),
                ).fetchone()["state"]
                == "PREPARED"
            )
        finally:
            conn.close()

    @pytest.mark.parametrize(
        ("table", "pk_column", "id_key", "set_clause"), _AMBIGUOUS_GRAPH_DRIFT_SCENARIOS
    )
    def test_get_rejects_ambiguous_referenced_graph_drift(
        self, tmp_path, table, pk_column, id_key, set_clause
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = _seed_prepare_and_stage_ambiguous(
                conn, f"ambiguous-drift-{id_key}-{table}", "submitted"
            )
            resolved_at = EVALUATED_AT + timedelta(seconds=1)
            resolved = store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=_result(
                    evidence,
                    ReplacementOutcome.AMBIGUOUS,
                    observed_at=resolved_at,
                    target_status=OrderStatus.SUBMITTED,
                ),
                resolved_at=resolved_at,
            )
            ids = TestGetReferencedGraphAuthority._ids(evidence, prepared)
            _mutate_immutable_field(
                conn,
                table=table,
                set_clause=set_clause,
                where_clause=f"{pk_column} = ?",
                params=(ids[id_key],),
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before, "a rejected ambiguous get() must make zero DML"
        finally:
            conn.close()

    def test_get_rejects_ambiguous_filled_profile_fill_aggregate_drift(self, tmp_path):
        """The "filled" quarantine profile's own SELL fill authority --
        recomputed every call, mirroring FILLED_INSTEAD's own equivalent
        (test_get_rejects_appended_fill_after_filled_instead)."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = _seed_prepare_and_stage_ambiguous(
                conn, "ambiguous-filled-fill-drift", "filled"
            )
            resolved_at = EVALUATED_AT + timedelta(seconds=1)
            resolved = store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=_result(
                    evidence,
                    ReplacementOutcome.AMBIGUOUS,
                    observed_at=resolved_at,
                    target_status=OrderStatus.FILLED,
                ),
                resolved_at=resolved_at,
            )
            assert resolved.state == "AMBIGUOUS"
            conn.execute(
                "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
                "filled_at) VALUES (?, ?, ?, 'sell', ?, ?, ?)",
                (
                    "fill-ambiguous-filled-appended",
                    evidence["target_client_order_id"],
                    evidence["symbol"],
                    1.0,
                    20.0,
                    EVALUATED_AT.isoformat(),
                ),
            )
            conn.commit()
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.get(resolved.handoff_id)
            assert conn.total_changes == before
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# Task 5C4B2: AMBIGUOUS -> exactly one terminal outcome reconciliation.
# `reconcile_ambiguity()` never withdraws/submits/ingests anything itself --
# every fixture below stages the exact already-durable target/replacement
# projection a real handler-side reconciliation would have already
# journaled, mirroring `_stage_confirmed_projection`/
# `_stage_ambiguous_projection` above.
# ---------------------------------------------------------------------------


def _stage_replacement_terminal(conn, replacement_client_order_id: str, status: str) -> None:
    conn.execute(
        "UPDATE orders SET status=? WHERE client_order_id=?",
        (status, replacement_client_order_id),
    )
    conn.commit()


def _ambiguity_result(
    evidence: dict,
    outcome: ReplacementOutcome,
    *,
    observed_at: datetime,
    replacement_status: OrderStatus = OrderStatus.CANCELED,
) -> AmbiguityReconciliationResult:
    if outcome is ReplacementOutcome.CONFIRMED:
        target = _target_order(evidence, status=OrderStatus.CANCELED)
        replacement = _replacement_order(evidence, status=OrderStatus.SUBMITTED)
    elif outcome is ReplacementOutcome.FILLED_INSTEAD:
        # No timestamp overrides here: reconcile_ambiguity()'s FILLED_INSTEAD
        # path is staged with raw SQL (_stage_ambiguous_projection), never
        # ExecutionLifecycleStore, so the durable orders.submitted_at/
        # updated_at columns stay NULL -- this evidence must match exactly
        # (task-5c4-high-review.md Important 1).
        target = _target_order(evidence, status=OrderStatus.FILLED).model_copy(
            update={
                "filled_quantity": evidence["quantity_units"],
                "filled_avg_price": 20.0,
            }
        )
        replacement = _replacement_order(evidence, status=replacement_status).model_copy(
            update={"broker_order_id": "broker-replacement"}
        )
    else:
        target = _target_order(evidence, status=OrderStatus.SUBMITTED)
        replacement = _replacement_order(evidence, status=replacement_status).model_copy(
            update={"broker_order_id": "broker-replacement"}
        )
    return AmbiguityReconciliationResult(
        outcome=outcome,
        target_order=target,
        replacement_order=replacement,
        observed_at=observed_at,
        reconciliation_evidence=ReplacementReconciliationEvidence(
            reason=f"ambiguity-{outcome.value.lower()}",
            target_client_order_id=target.client_order_id,
            target_status=target.status,
            replacement_client_order_id=replacement.client_order_id,
            replacement_status=replacement.status,
        ),
    )


def _seed_reconcile_fixture(conn, suffix, outcome, **seed_overrides):
    """Seeds baseline evidence, prepares, stages the AMBIGUOUS profile whose
    durable target/reservation/stop/episode shape the requested terminal
    `outcome` requires, resolves to AMBIGUOUS, and (for ABORTED/
    FILLED_INSTEAD) stages the replacement's own already-durable terminal
    zero-fill outcome -- exactly the evidence a real handler-side
    reconciliation would already have journaled before calling
    `reconcile_ambiguity()`."""
    profile = {
        ReplacementOutcome.CONFIRMED: "canceled",
        ReplacementOutcome.REJECTED_NO_CHANGE: "submitted",
        ReplacementOutcome.FILLED_INSTEAD: "filled",
    }[outcome]
    ambiguous_target_status = {
        ReplacementOutcome.CONFIRMED: OrderStatus.CANCELED,
        ReplacementOutcome.REJECTED_NO_CHANGE: OrderStatus.SUBMITTED,
        ReplacementOutcome.FILLED_INSTEAD: OrderStatus.FILLED,
    }[outcome]
    evidence, store, prepared = _seed_prepare_and_stage_ambiguous(
        conn, suffix, profile, **seed_overrides
    )
    ambiguous_resolved_at = EVALUATED_AT + timedelta(seconds=1)
    resolved = store.resolve(
        handoff_id=prepared.record.handoff_id,
        result=_result(
            evidence,
            ReplacementOutcome.AMBIGUOUS,
            observed_at=ambiguous_resolved_at,
            target_status=ambiguous_target_status,
        ),
        resolved_at=ambiguous_resolved_at,
    )
    assert resolved.state == "AMBIGUOUS"
    if outcome is not ReplacementOutcome.CONFIRMED:
        _stage_replacement_terminal(conn, evidence["replacement_client_order_id"], "canceled")
    return evidence, store, resolved, ambiguous_resolved_at


_RECONCILE_SYMBOL_CASES = _AMBIGUOUS_SYMBOL_CASES

_RECONCILE_OUTCOME_CASES = [
    pytest.param(ReplacementOutcome.CONFIRMED, "CONFIRMED", id="confirmed"),
    pytest.param(ReplacementOutcome.REJECTED_NO_CHANGE, "ABORTED", id="aborted"),
    pytest.param(ReplacementOutcome.FILLED_INSTEAD, "FILLED_INSTEAD", id="filled-instead"),
]


class TestReconcileAmbiguity:
    @pytest.mark.parametrize(("outcome", "expected_state"), _RECONCILE_OUTCOME_CASES)
    @pytest.mark.parametrize("symbol_kwargs", _RECONCILE_SYMBOL_CASES)
    def test_reconciles_ambiguous_to_exactly_one_terminal_outcome(
        self, tmp_path, symbol_kwargs, outcome, expected_state
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            suffix = f"reconcile-{outcome.value}-{symbol_kwargs['symbol'].replace('/', '')}"
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, suffix, outcome, **symbol_kwargs
            )
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            reconciliation = _ambiguity_result(
                evidence, outcome, observed_at=reconciled_at - timedelta(milliseconds=1)
            )
            reconciled = store.reconcile_ambiguity(
                handoff_id=resolved.handoff_id,
                reconciliation=reconciliation,
                reconciled_at=reconciled_at,
            )
            assert reconciled.state == expected_state
            assert reconciled.ambiguity_reconciled_at == reconciled_at
            assert reconciled.canonical_ambiguity_reconciliation_json is not None
            # the original C3 resolved_at/reconciliation_json (written by the
            # AMBIGUOUS transition) must remain byte-for-byte untouched.
            assert reconciled.resolved_at == ambiguous_resolved_at
            assert reconciled.canonical_reconciliation_json is not None

            if outcome is ReplacementOutcome.CONFIRMED:
                released_id = evidence["protective_close_reservation_id"]
                live_id = resolved.strategy_exit_close_reservation_id
                expected_reason = "protective_exit_handoff_confirmed_supersession"
                expected_live_state = "SUBMITTED"
            elif outcome is ReplacementOutcome.REJECTED_NO_CHANGE:
                released_id = resolved.strategy_exit_close_reservation_id
                live_id = evidence["protective_close_reservation_id"]
                expected_reason = "protective_exit_handoff_aborted_abandonment"
                expected_live_state = "SUBMITTED"
            else:
                released_id = resolved.strategy_exit_close_reservation_id
                live_id = evidence["protective_close_reservation_id"]
                expected_reason = "protective_exit_handoff_filled_instead_abandonment"
                expected_live_state = "FILLED"

            released_row = _row_dict(
                conn,
                "SELECT * FROM close_reservations WHERE close_reservation_id=?",
                (released_id,),
            )
            assert released_row["state"] == "RELEASED"
            assert released_row["release_reason"] == expected_reason
            assert released_row["released_at"] == reconciled_at.isoformat()
            assert released_row["released_quantity"] == released_row["granted_quantity"]
            assert released_row["remaining_quantity"] == 0

            live_row = _row_dict(
                conn,
                "SELECT * FROM close_reservations WHERE close_reservation_id=?",
                (live_id,),
            )
            assert live_row["state"] == expected_live_state
            assert live_row["release_reason"] is None
            assert live_row["released_at"] is None

            fetched = store.get(reconciled.handoff_id)
            assert fetched == reconciled
            restarted_store = _store(conn, evidence=evidence)
            assert restarted_store.get(reconciled.handoff_id) == reconciled
        finally:
            conn.close()

    def test_get_rejects_corrupted_original_reconciliation_after_full_reconciliation(
        self, tmp_path
    ):
        """Independent-review remediation (Finding 3): once a handoff has
        been fully reconciled via `reconcile_ambiguity()`, `get()`'s
        terminal proof binds against the *effective* (later, ambiguity-
        reconciliation) pair -- but the original AMBIGUOUS-transition
        `reconciliation_json`/`resolved_at` pair the row still durably
        carries must remain independently authenticated too, exactly as
        rigorously as a bare AMBIGUOUS row's own `reconciliation_json` is.
        Corrupting only that original payload (post-reconciliation, with
        the later `ambiguity_reconciliation_json` left byte-for-byte
        intact) must still fail closed, never silently accepted merely
        because the effective pair happens to still parse cleanly."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            suffix = "reconcile-corrupt-original-json"
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, suffix, ReplacementOutcome.CONFIRMED
            )
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            reconciliation = _ambiguity_result(
                evidence,
                ReplacementOutcome.CONFIRMED,
                observed_at=reconciled_at - timedelta(milliseconds=1),
            )
            reconciled = store.reconcile_ambiguity(
                handoff_id=resolved.handoff_id,
                reconciliation=reconciliation,
                reconciled_at=reconciled_at,
            )
            _mutate_immutable_field(
                conn,
                table="protective_exit_handoffs",
                set_clause="reconciliation_json = "
                "replace(reconciliation_json, '\"reason\"', '\"reasonx\"')",
                where_clause="handoff_id=?",
                params=(reconciled.handoff_id,),
            )
            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.get(reconciled.handoff_id)
        finally:
            conn.close()

    def test_get_rejects_canonical_but_misbound_original_reconciliation(self, tmp_path):
        """Independent re-review remediation (P2, second pass): the prior
        Finding 3 fix only proved the original AMBIGUOUS-transition
        `reconciliation_json` is duplicate-key-safe, exact canonical
        JSON -- it never bound that payload's own parsed fields to this
        handoff's own immutable identity or to the sanctioned AMBIGUOUS-
        shape status vocabulary. A *different*, still byte-for-byte
        canonical payload -- built through the identical real
        `build_protective_exit_reconciliation_content` writer, but naming
        an unrelated `target_status` no genuine AMBIGUOUS transition could
        ever have recorded ('rejected' is a valid `OrderStatus` value but
        never one of the three sanctioned AMBIGUOUS profiles: submitted/
        canceled/filled) -- must still fail closed."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            suffix = "reconcile-misbound-original-json"
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, suffix, ReplacementOutcome.CONFIRMED
            )
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            reconciliation = _ambiguity_result(
                evidence,
                ReplacementOutcome.CONFIRMED,
                observed_at=reconciled_at - timedelta(milliseconds=1),
            )
            reconciled = store.reconcile_ambiguity(
                handoff_id=resolved.handoff_id,
                reconciliation=reconciliation,
                reconciled_at=reconciled_at,
            )
            forged_original_json = build_protective_exit_reconciliation_content(
                reason="forged-but-canonical original observation",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="rejected",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            _mutate_immutable_field(
                conn,
                table="protective_exit_handoffs",
                set_clause="reconciliation_json = ?",
                where_clause="handoff_id=?",
                params=(forged_original_json, reconciled.handoff_id),
            )
            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.get(reconciled.handoff_id)
        finally:
            conn.close()

    def _misbind_later_ambiguity_payload(
        self, conn, *, outcome: ReplacementOutcome, suffix: str, **forged_overrides
    ) -> str:
        """Reconciles a genuine AMBIGUOUS-derived ABORTED/FILLED_INSTEAD
        handoff, then rewrites its own later `ambiguity_reconciliation_json`
        to a *different*, still byte-for-byte canonical payload -- built
        through the identical real `build_protective_exit_reconciliation_
        content` writer, differing only in whichever field(s)
        `forged_overrides` names. Returns the handoff_id."""
        evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
            conn, suffix, outcome
        )
        reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
        reconciliation = _ambiguity_result(
            evidence,
            outcome,
            observed_at=reconciled_at - timedelta(milliseconds=1),
            replacement_status=OrderStatus.CANCELED,
        )
        reconciled = store.reconcile_ambiguity(
            handoff_id=resolved.handoff_id,
            reconciliation=reconciliation,
            reconciled_at=reconciled_at,
        )
        genuine = json.loads(
            conn.execute(
                "SELECT ambiguity_reconciliation_json FROM protective_exit_handoffs "
                "WHERE handoff_id=?",
                (reconciled.handoff_id,),
            ).fetchone()["ambiguity_reconciliation_json"]
        )
        forged_fields = dict(genuine, **forged_overrides)
        forged_later_json = build_protective_exit_reconciliation_content(
            reason=forged_fields["reason"],
            target_client_order_id=forged_fields["target_client_order_id"],
            target_status=forged_fields["target_status"],
            replacement_client_order_id=forged_fields["replacement_client_order_id"],
            replacement_status=forged_fields["replacement_status"],
        )
        _mutate_immutable_field(
            conn,
            table="protective_exit_handoffs",
            set_clause="ambiguity_reconciliation_json = ?",
            where_clause="handoff_id=?",
            params=(forged_later_json, reconciled.handoff_id),
        )
        return reconciled.handoff_id

    def test_get_rejects_canonical_but_misbound_later_replacement_identity_aborted(self, tmp_path):
        """Independent re-review remediation (P2, third pass): for an
        AMBIGUOUS-derived ABORTED outcome, the later `ambiguity_
        reconciliation_json`'s own `replacement_client_order_id`/
        `replacement_status` were never bound to this handoff's own
        identity or live replacement row -- only CONFIRMED's own branch
        did. A different, still canonical payload naming an unrelated
        replacement identity must still fail closed."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            handoff_id = self._misbind_later_ambiguity_payload(
                conn,
                outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
                suffix="reconcile-misbound-later-replacement-identity-aborted",
                replacement_client_order_id="tb-unrelated-replacement-forged",
            )
            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                _store(conn).get(handoff_id)
        finally:
            conn.close()

    def test_get_rejects_canonical_but_misbound_later_replacement_status_aborted(self, tmp_path):
        """Independent re-review remediation (P2, third pass): a canonical
        later payload naming a valid `OrderStatus` ('submitted') that no
        genuine AMBIGUOUS-derived ABORTED reconciliation could ever record
        (only the broker's own zero-fill terminal statuses -- canceled/
        rejected/expired -- are ever sanctioned) must still fail closed."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            handoff_id = self._misbind_later_ambiguity_payload(
                conn,
                outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
                suffix="reconcile-misbound-later-replacement-status-aborted",
                replacement_status="submitted",
            )
            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                _store(conn).get(handoff_id)
        finally:
            conn.close()

    def test_get_rejects_canonical_but_misbound_later_replacement_identity_filled_instead(
        self, tmp_path
    ):
        """Independent re-review remediation (P2, third pass): identical
        gap for AMBIGUOUS-derived FILLED_INSTEAD -- a different, still
        canonical later payload naming an unrelated replacement identity
        must still fail closed."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            handoff_id = self._misbind_later_ambiguity_payload(
                conn,
                outcome=ReplacementOutcome.FILLED_INSTEAD,
                suffix="reconcile-misbound-later-replacement-identity-filled-instead",
                replacement_client_order_id="tb-unrelated-replacement-forged",
            )
            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                _store(conn).get(handoff_id)
        finally:
            conn.close()

    def test_get_rejects_canonical_but_misbound_later_replacement_status_filled_instead(
        self, tmp_path
    ):
        """Independent re-review remediation (P2, third pass): a canonical
        later payload naming a valid `OrderStatus` ('submitted') no
        genuine AMBIGUOUS-derived FILLED_INSTEAD reconciliation could ever
        record must still fail closed."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            handoff_id = self._misbind_later_ambiguity_payload(
                conn,
                outcome=ReplacementOutcome.FILLED_INSTEAD,
                suffix="reconcile-misbound-later-replacement-status-filled-instead",
                replacement_status="submitted",
            )
            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                _store(conn).get(handoff_id)
        finally:
            conn.close()

    def test_rejects_missing_handoff(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            store = _store(conn)
            with pytest.raises(ProtectiveExitHandoffNotFoundError):
                store.reconcile_ambiguity(
                    handoff_id="does-not-exist",
                    reconciliation=_ambiguity_result(
                        _seed_baseline(conn, suffix="reconcile-missing"),
                        ReplacementOutcome.CONFIRMED,
                        observed_at=EVALUATED_AT + timedelta(seconds=1),
                    ),
                    reconciled_at=EVALUATED_AT + timedelta(seconds=2),
                )
        finally:
            conn.close()

    def test_rejects_prepared_handoff(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="reconcile-prepared")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.reconcile_ambiguity(
                    handoff_id=prepared.record.handoff_id,
                    reconciliation=_ambiguity_result(
                        evidence,
                        ReplacementOutcome.CONFIRMED,
                        observed_at=EVALUATED_AT + timedelta(seconds=1),
                    ),
                    reconciled_at=EVALUATED_AT + timedelta(seconds=2),
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_rejects_c3_terminal_handoff_without_ambiguity_fields(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="reconcile-c3-terminal")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            _stage_confirmed_projection(conn, evidence, prepared)
            resolved_at = EVALUATED_AT + timedelta(seconds=1)
            confirmed = store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=_result(evidence, ReplacementOutcome.CONFIRMED, observed_at=resolved_at),
                resolved_at=resolved_at,
            )
            assert confirmed.state == "CONFIRMED"
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffReplayConflictError):
                store.reconcile_ambiguity(
                    handoff_id=confirmed.handoff_id,
                    reconciliation=_ambiguity_result(
                        evidence,
                        ReplacementOutcome.CONFIRMED,
                        observed_at=resolved_at + timedelta(seconds=1),
                    ),
                    reconciled_at=resolved_at + timedelta(seconds=2),
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_rejects_observed_at_at_or_before_original_resolved_at(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-chronology-observed", ReplacementOutcome.CONFIRMED
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=_ambiguity_result(
                        evidence, ReplacementOutcome.CONFIRMED, observed_at=ambiguous_resolved_at
                    ),
                    reconciled_at=ambiguous_resolved_at + timedelta(seconds=1),
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_rejects_reconciled_at_before_observed_at(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-chronology-reconciled", ReplacementOutcome.CONFIRMED
            )
            observed_at = ambiguous_resolved_at + timedelta(seconds=2)
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=_ambiguity_result(
                        evidence, ReplacementOutcome.CONFIRMED, observed_at=observed_at
                    ),
                    reconciled_at=observed_at - timedelta(seconds=1),
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_rejects_non_utc_reconciled_at(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-naive-time", ReplacementOutcome.CONFIRMED
            )
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=_ambiguity_result(
                        evidence,
                        ReplacementOutcome.CONFIRMED,
                        observed_at=ambiguous_resolved_at + timedelta(seconds=1),
                    ),
                    reconciled_at=(ambiguous_resolved_at + timedelta(seconds=2)).replace(
                        tzinfo=None
                    ),
                )
        finally:
            conn.close()

    def test_rejects_non_exact_reconciliation_type(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-hostile-dto-type", ReplacementOutcome.CONFIRMED
            )
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation="not-a-reconciliation",  # type: ignore[arg-type]
                    reconciled_at=ambiguous_resolved_at + timedelta(seconds=1),
                )
        finally:
            conn.close()

    @pytest.mark.parametrize(
        ("leg", "field", "value"),
        [
            ("target", "client_order_id", "tb-other-target"),
            ("target", "broker_order_id", "broker-other-target"),
            ("target", "symbol", "QQQ"),
            ("target", "quantity", 99.0),
            ("target", "stop_price", 19.99),
            ("replacement", "client_order_id", "tb-other-replacement"),
            ("replacement", "broker_order_id", "broker-other-replacement"),
            ("replacement", "quantity", 99.0),
        ],
    )
    def test_rejects_hostile_evidence_without_dml(self, tmp_path, leg, field, value):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, f"reconcile-hostile-{leg}-{field}", ReplacementOutcome.CONFIRMED
            )
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            clean = _ambiguity_result(
                evidence, ReplacementOutcome.CONFIRMED, observed_at=reconciled_at
            )
            order = clean.target_order if leg == "target" else clean.replacement_order
            hostile_order = order.model_copy(update={field: value})
            hostile = clean.model_copy(
                update={"target_order" if leg == "target" else "replacement_order": hostile_order}
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=hostile,
                    reconciled_at=reconciled_at,
                )
            assert conn.total_changes == before
            assert (
                conn.execute(
                    "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                    (resolved.handoff_id,),
                ).fetchone()["state"]
                == "AMBIGUOUS"
            )
        finally:
            conn.close()

    def test_rejects_wrong_replacement_identity_without_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-wrong-replacement-identity", ReplacementOutcome.CONFIRMED
            )
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            clean = _ambiguity_result(
                evidence, ReplacementOutcome.CONFIRMED, observed_at=reconciled_at
            )
            hostile = clean.model_copy(
                update={
                    "replacement_order": clean.replacement_order.model_copy(
                        update={
                            "client_order_id": "tb-not-the-real-replacement",
                            "broker_order_id": "broker-not-the-real-replacement",
                        }
                    ),
                    "reconciliation_evidence": clean.reconciliation_evidence.model_copy(
                        update={"replacement_client_order_id": "tb-not-the-real-replacement"}
                    ),
                }
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=hostile,
                    reconciled_at=reconciled_at,
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_graph_drift_leaves_handoff_ambiguous_with_zero_dml(self, tmp_path):
        """A durable target/replacement that authenticates cleanly but whose
        stop/episode/reservation graph no longer matches the requested
        outcome's sanctioned shape must be refused by the v9 transition
        trigger itself -- never partially applied."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-graph-drift", ReplacementOutcome.REJECTED_NO_CHANGE
            )
            # ABORTED requires the protective stop to still be ACTIVE; force
            # it SUPERSEDED first so the trigger's own graph predicate fails.
            conn.execute(
                "UPDATE protective_stops SET state='SUPERSEDED', covered_quantity=0 "
                "WHERE protective_stop_id=?",
                (evidence["protective_stop_id"],),
            )
            conn.commit()
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=_ambiguity_result(
                        evidence,
                        ReplacementOutcome.REJECTED_NO_CHANGE,
                        observed_at=reconciled_at,
                    ),
                    reconciled_at=reconciled_at,
                )
            assert conn.total_changes == before
            assert (
                conn.execute(
                    "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                    (resolved.handoff_id,),
                ).fetchone()["state"]
                == "AMBIGUOUS"
            )
        finally:
            conn.close()

    def test_filled_instead_without_durable_lifecycle_fill_leaves_ambiguous(self, tmp_path):
        """`reconcile_ambiguity()` never ingests a fill itself -- the caller's
        real lifecycle ingestion must already be durable before FILLED_INSTEAD
        is authoritative, exactly like `resolve()`'s own FILLED_INSTEAD path
        (see `test_resolve_filled_instead_requires_lifecycle_then_replays`).
        A target that reads FILLED on the `orders` row but has no matching
        `fills` row fails the terminal graph's own fill-aggregate check, and
        the whole transaction -- including any v8 release DML already issued
        -- must roll back rather than leave a partially applied row."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-filled-no-lifecycle", ReplacementOutcome.FILLED_INSTEAD
            )
            conn.execute(
                "DELETE FROM fills WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            conn.commit()
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            with pytest.raises(ProtectiveExitHandoffError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=_ambiguity_result(
                        evidence,
                        ReplacementOutcome.FILLED_INSTEAD,
                        observed_at=reconciled_at,
                    ),
                    reconciled_at=reconciled_at,
                )
            row = _row_dict(
                conn,
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id=?",
                (resolved.handoff_id,),
            )
            assert row["state"] == "AMBIGUOUS"
            assert row["ambiguity_reconciled_at"] is None
            assert row["ambiguity_reconciliation_json"] is None
            released_row = _row_dict(
                conn,
                "SELECT * FROM close_reservations WHERE close_reservation_id=?",
                (resolved.strategy_exit_close_reservation_id,),
            )
            assert released_row["state"] != "RELEASED"
        finally:
            conn.close()

    # -- task-5c4-high-review.md Important 1: exact durable submitted_at/
    # updated_at authentication for target and replacement, at the initial
    # AMBIGUOUS resolve(), reconcile_ambiguity(), and reconcile_ambiguity()
    # replay boundaries. ------------------------------------------------

    def test_resolve_rejects_ambiguous_target_timestamp_mismatch(self, tmp_path):
        """A handler cannot satisfy `resolve()`'s initial AMBIGUOUS
        transition by supplying a target_order whose submitted_at/
        updated_at disagree with the exact freshly journaled durable
        order row."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-ambiguous-ts-mismatch")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            evidence["replacement_client_order_id"] = prepared.record.replacement_client_order_id
            resolved_at = EVALUATED_AT + timedelta(seconds=1)
            clean = _result(
                evidence,
                ReplacementOutcome.AMBIGUOUS,
                observed_at=resolved_at - timedelta(milliseconds=1),
            )
            fake_time = EVALUATED_AT + timedelta(milliseconds=5)
            hostile = ReplacementResult(
                outcome=clean.outcome,
                target_order=clean.target_order.model_copy(
                    update={"submitted_at": fake_time, "updated_at": fake_time}
                ),
                replacement_order=clean.replacement_order,
                observed_at=clean.observed_at,
                reconciliation_evidence=clean.reconciliation_evidence,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.resolve(
                    handoff_id=prepared.record.handoff_id, result=hostile, resolved_at=resolved_at
                )
            assert conn.total_changes == before
            row = _row_dict(
                conn,
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                (prepared.record.handoff_id,),
            )
            assert row["state"] == "PREPARED"
        finally:
            conn.close()

    def test_reconcile_ambiguity_rejects_target_timestamp_mismatch(self, tmp_path):
        """The durable target order's own submitted_at/updated_at must
        match the caller-supplied reconciliation evidence exactly -- a
        handler cannot satisfy chronology with fabricated target
        timestamps rather than the durably journaled ones
        (task-5c4-high-review.md Important 1, real-SQLite repro)."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-target-ts-mismatch", ReplacementOutcome.CONFIRMED
            )
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            observed_at = reconciled_at - timedelta(milliseconds=1)
            clean = _ambiguity_result(
                evidence, ReplacementOutcome.CONFIRMED, observed_at=observed_at
            )
            fake_time = EVALUATED_AT + timedelta(milliseconds=123)
            hostile = AmbiguityReconciliationResult(
                outcome=clean.outcome,
                target_order=clean.target_order.model_copy(
                    update={"submitted_at": fake_time, "updated_at": fake_time}
                ),
                replacement_order=clean.replacement_order,
                observed_at=clean.observed_at,
                reconciliation_evidence=clean.reconciliation_evidence,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=hostile,
                    reconciled_at=reconciled_at,
                )
            assert conn.total_changes == before
            row = _row_dict(
                conn,
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                (resolved.handoff_id,),
            )
            assert row["state"] == "AMBIGUOUS"
        finally:
            conn.close()

    def test_reconcile_ambiguity_rejects_replacement_timestamp_mismatch(self, tmp_path):
        """Same authentication, for the required replacement_order rather
        than the target."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-replacement-ts-mismatch", ReplacementOutcome.CONFIRMED
            )
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            observed_at = reconciled_at - timedelta(milliseconds=1)
            clean = _ambiguity_result(
                evidence, ReplacementOutcome.CONFIRMED, observed_at=observed_at
            )
            fake_time = EVALUATED_AT + timedelta(milliseconds=77)
            hostile = AmbiguityReconciliationResult(
                outcome=clean.outcome,
                target_order=clean.target_order,
                replacement_order=clean.replacement_order.model_copy(
                    update={"submitted_at": fake_time, "updated_at": fake_time}
                ),
                observed_at=clean.observed_at,
                reconciliation_evidence=clean.reconciliation_evidence,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=hostile,
                    reconciled_at=reconciled_at,
                )
            assert conn.total_changes == before
            row = _row_dict(
                conn,
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                (resolved.handoff_id,),
            )
            assert row["state"] == "AMBIGUOUS"
        finally:
            conn.close()

    def test_reconcile_ambiguity_replay_rejects_target_timestamp_mismatch(self, tmp_path):
        """An exact replay call (same handoff_id/state/reconciled_at/
        reconciliation JSON) must still authenticate the supplied target's
        submitted_at/updated_at against the durable row on every call, not
        only the first."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-replay-ts-mismatch", ReplacementOutcome.CONFIRMED
            )
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            observed_at = reconciled_at - timedelta(milliseconds=1)
            clean = _ambiguity_result(
                evidence, ReplacementOutcome.CONFIRMED, observed_at=observed_at
            )
            reconciled = store.reconcile_ambiguity(
                handoff_id=resolved.handoff_id, reconciliation=clean, reconciled_at=reconciled_at
            )
            assert reconciled.state == "CONFIRMED"
            fake_time = EVALUATED_AT + timedelta(milliseconds=9)
            hostile = AmbiguityReconciliationResult(
                outcome=clean.outcome,
                target_order=clean.target_order.model_copy(
                    update={"submitted_at": fake_time, "updated_at": fake_time}
                ),
                replacement_order=clean.replacement_order,
                observed_at=clean.observed_at,
                reconciliation_evidence=clean.reconciliation_evidence,
            )
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffTargetEvidenceMismatchError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=hostile,
                    reconciled_at=reconciled_at,
                )
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_reconcile_ambiguity_accepts_exact_matching_nonnull_timestamps(self, tmp_path):
        """Positive control: when the durable target/replacement rows carry
        real, non-null submitted_at/updated_at that exactly match the
        supplied evidence, reconciliation still succeeds."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-ts-exact-match", ReplacementOutcome.CONFIRMED
            )
            stamped = EVALUATED_AT + timedelta(milliseconds=250)
            conn.execute(
                "UPDATE orders SET submitted_at=?, updated_at=? WHERE client_order_id IN (?, ?)",
                (
                    stamped.isoformat(),
                    stamped.isoformat(),
                    evidence["target_client_order_id"],
                    evidence["replacement_client_order_id"],
                ),
            )
            conn.commit()
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            observed_at = reconciled_at - timedelta(milliseconds=1)
            clean = _ambiguity_result(
                evidence, ReplacementOutcome.CONFIRMED, observed_at=observed_at
            )
            matching = AmbiguityReconciliationResult(
                outcome=clean.outcome,
                target_order=clean.target_order.model_copy(
                    update={"submitted_at": stamped, "updated_at": stamped}
                ),
                replacement_order=clean.replacement_order.model_copy(
                    update={"submitted_at": stamped, "updated_at": stamped}
                ),
                observed_at=clean.observed_at,
                reconciliation_evidence=clean.reconciliation_evidence,
            )
            reconciled = store.reconcile_ambiguity(
                handoff_id=resolved.handoff_id,
                reconciliation=matching,
                reconciled_at=reconciled_at,
            )
            assert reconciled.state == "CONFIRMED"
        finally:
            conn.close()

    def test_trigger_failure_rolls_back(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-trigger-rollback", ReplacementOutcome.CONFIRMED
            )
            conn.execute(
                "CREATE TRIGGER force_reconcile_ambiguity_failure BEFORE UPDATE ON "
                "protective_exit_handoffs "
                "BEGIN SELECT RAISE(ABORT, 'forced reconcile failure'); END"
            )
            conn.commit()
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=_ambiguity_result(
                        evidence, ReplacementOutcome.CONFIRMED, observed_at=reconciled_at
                    ),
                    reconciled_at=reconciled_at,
                )
            assert conn.total_changes == before
            assert (
                conn.execute(
                    "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                    (resolved.handoff_id,),
                ).fetchone()["state"]
                == "AMBIGUOUS"
            )
        finally:
            conn.close()

    def test_exact_replay_is_zero_dml(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-exact-replay", ReplacementOutcome.CONFIRMED
            )
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            reconciliation = _ambiguity_result(
                evidence,
                ReplacementOutcome.CONFIRMED,
                observed_at=reconciled_at - timedelta(milliseconds=1),
            )
            first = store.reconcile_ambiguity(
                handoff_id=resolved.handoff_id,
                reconciliation=reconciliation,
                reconciled_at=reconciled_at,
            )
            before = conn.total_changes
            replayed = store.reconcile_ambiguity(
                handoff_id=resolved.handoff_id,
                reconciliation=reconciliation,
                reconciled_at=reconciled_at,
            )
            assert replayed == first
            assert conn.total_changes == before, "an exact replay must make zero DML"
        finally:
            conn.close()

    def test_replay_rejects_changed_outcome_time_or_evidence(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, resolved, ambiguous_resolved_at = _seed_reconcile_fixture(
                conn, "reconcile-replay-conflict", ReplacementOutcome.CONFIRMED
            )
            reconciled_at = ambiguous_resolved_at + timedelta(seconds=1)
            reconciliation = _ambiguity_result(
                evidence,
                ReplacementOutcome.CONFIRMED,
                observed_at=reconciled_at - timedelta(milliseconds=1),
            )
            store.reconcile_ambiguity(
                handoff_id=resolved.handoff_id,
                reconciliation=reconciliation,
                reconciled_at=reconciled_at,
            )

            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffReplayConflictError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=reconciliation,
                    reconciled_at=reconciled_at + timedelta(seconds=1),
                )
            assert conn.total_changes == before, "changed reconciled_at must make zero DML"

            hostile_evidence = reconciliation.model_copy(
                update={
                    "reconciliation_evidence": reconciliation.reconciliation_evidence.model_copy(
                        update={"reason": "different-reason"}
                    )
                }
            )
            with pytest.raises(ProtectiveExitHandoffReplayConflictError):
                store.reconcile_ambiguity(
                    handoff_id=resolved.handoff_id,
                    reconciliation=hostile_evidence,
                    reconciled_at=reconciled_at,
                )
            assert conn.total_changes == before, "changed evidence must make zero DML"
        finally:
            conn.close()

    def test_no_handler_lifecycle_or_broker_execution_surface_referenced(self):
        import tradebot.execution.admission.protective_exit_handoff_store as mod

        source = inspect.getsource(mod)
        assert "submit_order" not in source
        assert "cancel_order" not in source
        assert "ExecutionHandler" not in source
        modules = set()
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                modules.add(node.module)
        assert "tradebot.execution.handler" not in modules
        assert "tradebot.execution.admission.execution_lifecycle_store" not in modules
        assert "tradebot.backtest" not in modules


# ---------------------------------------------------------------------------
# Task 5D Slice A: the select-only EXIT_LONG trigger -> still-live protective
# target resolver. Real SQLite, the existing production-shaped `_seed_baseline`
# graph -- no new state-machine matrix duplicated here.
# ---------------------------------------------------------------------------


class _ExplodingBroker(BrokerInterface):
    """Every method raises -- `resolve_live_target_for_exit` must be provably
    select-only and must never touch the broker at all."""

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise AssertionError("resolve_live_target_for_exit must never touch the broker")

    def get_account(self) -> AccountInfo:
        raise AssertionError("resolve_live_target_for_exit must never touch the broker")

    def get_positions(self) -> list[Position]:
        raise AssertionError("resolve_live_target_for_exit must never touch the broker")

    def submit_order(self, order: Order) -> Order:
        raise AssertionError("resolve_live_target_for_exit must never touch the broker")

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError("resolve_live_target_for_exit must never touch the broker")

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise AssertionError("resolve_live_target_for_exit must never touch the broker")

    def list_open_orders(self) -> list[Order]:
        raise AssertionError("resolve_live_target_for_exit must never touch the broker")

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise AssertionError("resolve_live_target_for_exit must never touch the broker")

    def query_order_history(self, query):  # pragma: no cover - unused
        raise AssertionError("resolve_live_target_for_exit must never touch the broker")


class TestResolveLiveTargetForExit:
    def test_fresh_graph_resolves_the_exact_live_target(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-fresh")
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            resolved = store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])

            assert type(resolved) is ResolvedLiveTargetForExit
            assert resolved.trigger_key == evidence["exit_trigger_key"]
            assert (
                resolved.protective_close_reservation_id
                == evidence["protective_close_reservation_id"]
            )
            assert resolved.position_episode_id == evidence["position_episode_id"]
            assert resolved.strategy_id == evidence["strategy_id"]
            assert resolved.symbol == evidence["symbol"]
            assert resolved.existing_handoff is None
            assert type(resolved.target) is Order
            assert resolved.target == _target_order(evidence)
        finally:
            conn.close()

    def test_explicit_divergent_config_snapshot_resolves_genuinely_different_terms(self, tmp_path):
        """Independent-review remediation (Finding 2, fourth pass): proves
        `resolve_live_target_for_exit`'s own `expected_order_type`/
        `expected_time_in_force` resolution (the fresh-OTO/live-target
        path) genuinely consumes `ProtectiveExitHandoffStore`'s own
        `config_dir` rather than silently re-resolving against the
        committed default -- a config_dir remapping SPY to crypto resolves
        BTC/USD's own real production terms (STOP_LIMIT/GTC) even though
        this graph's own durable target order row still carries the
        default equity terms (STOP/DAY), so the divergent snapshot must
        disagree while the default snapshot still resolves cleanly."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-fresh-config-snapshot")

            divergent_config_dir = tmp_path / "divergent_config"
            divergent_config_dir.mkdir()
            divergent_settings_yaml = (
                "environment: paper\n"
                "timezone: UTC\n"
                "symbols:\n"
                "  - symbol: SPY\n"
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

            divergent_store = ProtectiveExitHandoffStore(
                conn, _ExplodingBroker(), config_dir=divergent_config_dir
            )
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                divergent_store.resolve_live_target_for_exit(
                    trigger_key=evidence["exit_trigger_key"]
                )

            default_store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            resolved = default_store.resolve_live_target_for_exit(
                trigger_key=evidence["exit_trigger_key"]
            )
            assert resolved.target == _target_order(evidence)
        finally:
            conn.close()

    def test_resolution_is_select_only_and_never_mutates(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-select-only")
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            statements: list[str] = []
            conn.set_trace_callback(statements.append)
            before = conn.total_changes
            try:
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            finally:
                conn.set_trace_callback(None)
            after = conn.total_changes

            assert after == before, "resolve_live_target_for_exit must make zero DML"
            dml_prefixes = ("INSERT ", "UPDATE ", "DELETE ", "REPLACE ", "BEGIN", "COMMIT")
            assert [
                statement
                for statement in statements
                if statement.lstrip().upper().startswith(dml_prefixes)
            ] == []
        finally:
            conn.close()

    def test_unknown_trigger_key_raises_not_found(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffNotFoundError):
                store.resolve_live_target_for_exit(trigger_key="trg-never-seeded")
        finally:
            conn.close()

    def test_malformed_trigger_key_raises_validation_error(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.resolve_live_target_for_exit(trigger_key="   ")
        finally:
            conn.close()

    def test_non_exit_long_envelope_action_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn, suffix="resolve-exit-short", envelope_action="exit_short"
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
        finally:
            conn.close()

    def test_zero_candidate_graph_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn, suffix="resolve-zero-candidates", protective_stop_state="SUPERSEDED"
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
        finally:
            conn.close()

    def test_two_candidate_graphs_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            first = _seed_baseline(conn, suffix="resolve-dup-a")
            second = _seed_baseline(
                conn,
                suffix="resolve-dup-b",
                strategy_id=first["strategy_id"],
                symbol=first["symbol"],
                decision_time_iso="2026-08-09T16:00:00+00:00",
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.resolve_live_target_for_exit(trigger_key=second["exit_trigger_key"])
        finally:
            conn.close()

    def test_protective_stop_disagreeing_with_close_reservation_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-stop-mismatch")
            conn.execute(
                "UPDATE protective_stops SET covered_quantity = covered_quantity + 1 "
                "WHERE protective_stop_id = ?",
                (evidence["protective_stop_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
        finally:
            conn.close()

    def test_target_order_disagreeing_with_protective_stop_economics_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-target-mismatch")
            conn.execute(
                "UPDATE orders SET stop_price = stop_price + 1.0 WHERE client_order_id = ?",
                (evidence["target_client_order_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
        finally:
            conn.close()

    def test_parent_entry_reservation_disagreeing_with_graph_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-parent-mismatch")
            conn.execute(
                "UPDATE entry_reservations SET quantity_scale = quantity_scale + 1 "
                "WHERE entry_reservation_id = ?",
                (evidence["entry_reservation_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
        finally:
            conn.close()

    def test_contingent_authorization_disagreeing_with_graph_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-cpa-mismatch")
            conn.execute(
                "UPDATE contingent_protective_authorizations SET parent_client_order_id = ? "
                "WHERE contingent_authorization_id = ?",
                (evidence["target_client_order_id"], evidence["contingent_authorization_id"]),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
        finally:
            conn.close()

    def test_oto_expected_child_disagreeing_with_graph_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-oto-mismatch")
            conn.execute(
                "UPDATE oto_expected_children SET max_quantity = max_quantity + 1 "
                "WHERE expected_child_spec_id = (SELECT expected_child_spec_id FROM oto_children "
                "WHERE child_client_order_id = ?)",
                (evidence["target_client_order_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
        finally:
            conn.close()

    def test_malformed_envelope_economic_expiry_raises_integrity_error(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-malformed-time")
            conn.execute(
                "UPDATE trigger_signal_envelopes SET economic_expiry_at = 'not-a-time' "
                "WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
        finally:
            conn.close()

    def test_prepared_handoff_replays_the_same_still_live_target(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-prepared-replay")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))

            resolved = ProtectiveExitHandoffStore(
                conn, _ExplodingBroker()
            ).resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])

            assert resolved.existing_handoff is not None
            assert resolved.existing_handoff.handoff_id == prepared.record.handoff_id
            assert resolved.existing_handoff.state == "PREPARED"
            assert (
                resolved.protective_close_reservation_id
                == evidence["protective_close_reservation_id"]
            )
            assert resolved.position_episode_id == evidence["position_episode_id"]
            assert type(resolved.target) is Order
            assert resolved.target == _target_order(evidence)
        finally:
            conn.close()

    def test_confirmed_terminal_handoff_returns_no_target(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-confirmed-terminal")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            resolved_at = EVALUATED_AT + timedelta(seconds=3)
            _stage_confirmed_projection(conn, evidence, prepared)
            store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=_result(evidence, ReplacementOutcome.CONFIRMED, observed_at=resolved_at),
                resolved_at=resolved_at,
            )

            resolved = ProtectiveExitHandoffStore(
                conn, _ExplodingBroker()
            ).resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])

            assert resolved.existing_handoff is not None
            assert resolved.existing_handoff.state == "CONFIRMED"
            assert resolved.target is None
        finally:
            conn.close()

    def test_ambiguous_handoff_returns_no_target(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-ambiguous-terminal")
            store = _store(conn, evidence=evidence)
            prepared = store.prepare(**_prepare_kwargs(evidence))
            _stage_ambiguous_projection(conn, evidence, prepared, "submitted")
            store.resolve(
                handoff_id=prepared.record.handoff_id,
                result=_result(evidence, ReplacementOutcome.AMBIGUOUS, observed_at=EVALUATED_AT),
                resolved_at=EVALUATED_AT + timedelta(seconds=1),
            )

            resolved = ProtectiveExitHandoffStore(
                conn, _ExplodingBroker()
            ).resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])

            assert resolved.existing_handoff is not None
            assert resolved.existing_handoff.state == "AMBIGUOUS"
            assert resolved.target is None
        finally:
            conn.close()

    def test_wrong_trigger_to_handoff_relation_is_a_replay_conflict(self, tmp_path):
        """The strategy-exit close reservation linking a trigger_key to its
        prepared handoff is immutable, so the only way this durable link can
        end up disagreeing with its own trigger's envelope identity is a
        corrupted envelope row. `get()`'s own pre-existing referenced-graph
        authority proof (task 5C) already re-authenticates the strategy-exit
        reservation's envelope against the persisted handoff's frozen
        strategy/symbol snapshot and fails closed first -- an unrelated or
        mismatched handoff can never surface as an alternative live-target
        candidate for this trigger_key."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-wrong-link")
            store = _store(conn, evidence=evidence)
            store.prepare(**_prepare_kwargs(evidence))

            conn.execute(
                "UPDATE trigger_signal_envelopes SET strategy_id = 'btc_mean_reversion', "
                "symbol = 'BTC/USD' WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            )
            conn.commit()

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                ProtectiveExitHandoffStore(conn, _ExplodingBroker()).resolve_live_target_for_exit(
                    trigger_key=evidence["exit_trigger_key"]
                )
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # Task 5D Slice A remediation (task5d-slice-a-high-review.md).
    #
    # I1 -- fresh resolution must authenticate the complete live authority
    # graph (exact zero-fill/zero-release close/entry/CPA/episode
    # counters, target canonical identity, and zero-fill target
    # economics), never merely a SUBMITTED/remaining>0 state check on one
    # row. Each of these mutations was accepted by the rejected candidate
    # and must now be a typed, zero-DML rejection.
    # -----------------------------------------------------------------

    def test_partial_close_reservation_release_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-cr-partial-release")
            conn.execute(
                "UPDATE close_reservations SET released_quantity = 1, "
                "remaining_quantity = granted_quantity - 1 WHERE close_reservation_id = ?",
                (evidence["protective_close_reservation_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_cpa_partial_release_and_conversion_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-cpa-partial-release")
            conn.execute(
                "UPDATE contingent_protective_authorizations SET released_quantity = 1, "
                "activated_quantity = authorized_quantity - 1, "
                "converted_quantity = authorized_quantity - 1 "
                "WHERE contingent_authorization_id = ?",
                (evidence["contingent_authorization_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_entry_reservation_partial_release_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-entry-partial-release")
            conn.execute(
                "UPDATE entry_reservations SET filled_quantity = original_quantity - 1, "
                "released_quantity = 1 WHERE entry_reservation_id = ?",
                (evidence["entry_reservation_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_episode_max_attributed_quantity_understated_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-episode-counter-drift")
            conn.execute(
                "UPDATE position_episodes SET max_attributed_quantity_reached = "
                "max_attributed_quantity_reached - 1 WHERE position_episode_id = ?",
                (evidence["position_episode_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_target_canonical_identity_drift_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-target-canonical-drift")
            conn.execute(
                "UPDATE orders SET canonical_identity = 'wrong|stop_child' "
                "WHERE client_order_id = ?",
                (evidence["target_client_order_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_target_nonnull_filled_avg_price_at_zero_fill_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-target-filled-avg-price")
            conn.execute(
                "UPDATE orders SET filled_avg_price = 500.0 WHERE client_order_id = ?",
                (evidence["target_client_order_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            assert conn.total_changes == before
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # I2 -- the resolver must require the exact production order-type/TIF
    # pair the committed instrument config resolves for the symbol
    # (equities: DAY STOP; BTC/USD: GTC STOP_LIMIT), never merely internal
    # agreement between the target order and its own (possibly corrupted)
    # protective_stops row.
    # -----------------------------------------------------------------

    def test_equity_stop_limit_shape_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="resolve-equity-wrong-shape",
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                target_order_type="stop_limit",
                target_time_in_force="day",
                limit_price_scaled=1950,
                parent_entry_time_in_force="day",
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_crypto_plain_stop_shape_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="resolve-crypto-wrong-shape",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop",
                target_time_in_force="gtc",
                limit_price_scaled=None,
                parent_entry_time_in_force="gtc",
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_equity_day_stop_positive_for_all_equity_symbols(self, tmp_path):
        """SPY/QQQ/GLD/USO all resolve config market_type=equity -> DAY STOP."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            for symbol in ("SPY", "QQQ", "GLD", "USO"):
                evidence = _seed_baseline(
                    conn,
                    suffix=f"resolve-equity-positive-{symbol.lower()}",
                    strategy_id=f"{symbol.lower()}_mean_reversion",
                    symbol=symbol,
                    target_order_type="stop",
                    target_time_in_force="day",
                    limit_price_scaled=None,
                    parent_entry_time_in_force="day",
                )
                store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
                resolved = store.resolve_live_target_for_exit(
                    trigger_key=evidence["exit_trigger_key"]
                )
                assert type(resolved.target) is Order
                assert resolved.target.order_type == OrderType.STOP
                assert resolved.target.time_in_force == TimeInForce.DAY
        finally:
            conn.close()

    def test_btc_usd_gtc_stop_limit_positive(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="resolve-btc-positive",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                limit_price_scaled=1950,
                parent_entry_time_in_force="gtc",
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            resolved = store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            assert type(resolved.target) is Order
            assert resolved.target.order_type == OrderType.STOP_LIMIT
            assert resolved.target.time_in_force == TimeInForce.GTC
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # Task 5D Slice A remediation (task5d-slice-a-high-review.md), second
    # pass -- fresh resolution must durably bind a FILLED parent entry
    # order's own `orders.limit_price` exactly to its own
    # `entry_reservations.max_limit_price` at `price_scale`, the same
    # authority PREPARED's own `_verify_referenced_graph_authority` already
    # requires -- never merely trusted because it is internally
    # self-consistent with its own `filled_avg_price` (price improvement).
    # -----------------------------------------------------------------

    def test_parent_entry_limit_price_disagreeing_with_max_limit_price_rejected(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-parent-limit-drift")
            conn.execute(
                "UPDATE orders SET limit_price = limit_price + 0.01 WHERE client_order_id = ?",
                (evidence["parent_entry_client_order_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            before = conn.total_changes
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            assert conn.total_changes == before
        finally:
            conn.close()

    def test_parent_entry_exact_limit_price_match_positive(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="resolve-parent-limit-exact")
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            resolved = store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            assert type(resolved.target) is Order
        finally:
            conn.close()

    def test_parent_entry_price_improved_fill_within_max_limit_price_positive(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(
                conn,
                suffix="resolve-parent-price-improved",
                parent_entry_filled_avg_price=24.87,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            resolved = store.resolve_live_target_for_exit(trigger_key=evidence["exit_trigger_key"])
            assert type(resolved.target) is Order
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# Task 9 Critical remediation: find_protective_fill_closed_episode must bind
# the exact current EXIT_LONG trigger (strategy/symbol/decision_time) to the
# exact protective-fill closure it claims resolves it -- never any
# historical closure for the same strategy/symbol, and never mask a
# currently OPEN but malformed/ineligible graph.
# ---------------------------------------------------------------------------


def _exit_bar(*, symbol: str, decision_time: datetime, price: float = 100.0) -> Bar:
    """A real `Bar` for `find_protective_fill_closed_episode`'s own
    `source_bar` authority proof -- any consistent OHLCV content; only
    `.end` (must equal the trigger's own envelope `decision_time`) and the
    resulting `build_bar_identity(...)` (must equal the envelope's own
    persisted `source_bar_identity`) are ever checked."""
    timeframe = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)
    return Bar(
        symbol=symbol,
        timeframe=timeframe,
        start=decision_time - timedelta(minutes=15),
        end=decision_time,
        open=price,
        high=price + 1.0,
        low=price - 1.0,
        close=price,
        volume=1000.0,
    )


def _close_episode_via_ingest(conn, evidence: dict, *, bar: Bar) -> None:
    """Genuinely closes `evidence`'s own OPEN protective-stop graph by
    driving one real SELL fill through `ExecutionLifecycleStore.
    ingest_execution_batch` -- the identical production seam
    `AdmissionExecutionGateway.advance()` itself uses -- so the resulting
    `execution_batches`/`close_reservations`/`protective_stops`/
    `position_episodes`/`orders`/`fills` rows are the real thing, never a
    hand-rolled approximation (Task 9 remediation: a positive fixture must
    use genuine production ingestion; direct SQL fabrication is reserved
    for negative corruption only, see `_corrupt_closure_via_sql`)."""
    price = evidence["stop_price_scaled"] / (10 ** evidence["price_scale"])
    quantity_units = evidence["quantity_units"]
    order = Order(
        client_order_id=evidence["target_client_order_id"],
        symbol=evidence["symbol"],
        side=OrderSide.SELL,
        quantity=quantity_units,
        order_type=OrderType(evidence["target_order_type"]),
        time_in_force=TimeInForce(evidence["target_time_in_force"]),
        status=OrderStatus.FILLED,
        stop_price=evidence["stop_price_scaled"] / (10 ** evidence["price_scale"]),
        limit_price=(
            None
            if evidence["limit_price_scaled"] is None
            else evidence["limit_price_scaled"] / (10 ** evidence["price_scale"])
        ),
        broker_order_id=evidence["target_broker_order_id"],
        filled_quantity=quantity_units,
        filled_avg_price=price,
        # Independent-review remediation (Important 4): the closing fill
        # must fall at or after the episode's own opened_at/opening-fill
        # time (`_seed_baseline` sets both to this exact bar's own
        # decision_time/`bar.end`) -- `bar.start` would predate the
        # episode's own claimed opening, an artifact of this fixture's
        # simplified single-bar timeline, never a real production shape.
        submitted_at=bar.end,
        updated_at=bar.end,
    )
    fill = Fill(
        fill_id=f"fill-protective-{evidence['target_client_order_id']}",
        client_order_id=evidence["target_client_order_id"],
        symbol=evidence["symbol"],
        side=OrderSide.SELL,
        quantity=quantity_units,
        price=price,
        filled_at=bar.end,
    )
    ExecutionLifecycleStore(conn).ingest_execution_batch(
        orders=(order,),
        fills=(fill,),
        event_at=bar.end,
        protection_expires_at=bar.end + timedelta(days=1),
    )


def _seed_and_close_via_ingest(conn, *, suffix: str, **seed_overrides) -> tuple[dict, Bar]:
    """Seeds one OPEN baseline graph and genuinely closes it via
    `_close_episode_via_ingest`, returning both the evidence dict and the
    exact `Bar` whose `.end`/content identity the closure is now bound to
    -- the one `source_bar` a caller must supply to
    `find_protective_fill_closed_episode` to accept it."""
    decision_time_iso = seed_overrides.pop("decision_time_iso", DECISION_TIME_ISO)
    symbol = seed_overrides.get("symbol", "SPY")
    decision_time = datetime.fromisoformat(decision_time_iso)
    bar = _exit_bar(symbol=symbol, decision_time=decision_time)
    evidence = _seed_baseline(
        conn,
        suffix=suffix,
        decision_time_iso=decision_time_iso,
        exit_source_bar_identity=build_bar_identity(bar),
        canonical_exit_envelope=True,
        canonical_entry_envelope=True,
        **seed_overrides,
    )
    _close_episode_via_ingest(conn, evidence, bar=bar)
    return evidence, bar


def _corrupt_closure_via_sql(
    conn, evidence: dict, *, closed_at_iso: str, fill_price: float | None = None
) -> None:
    """Direct-SQL closure fabrication -- reserved for negative/corruption
    tests only (Task 9 remediation: a genuine positive closure must use
    `_close_episode_via_ingest`). Produces a `position_episodes`/
    `close_reservations`/`protective_stops`/`orders` graph that *looks*
    closed but was never routed through any real `execution_batches`
    receipt -- exactly the "no batch" corruption this module's own
    identity-bound discovery must reject."""
    price = (
        evidence["stop_price_scaled"] / (10 ** evidence["price_scale"])
        if fill_price is None
        else fill_price
    )
    quantity_units = evidence["quantity_units"]
    fill_id = f"fill-protective-{evidence['target_client_order_id']}-{closed_at_iso}"
    conn.execute(
        "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, filled_at) "
        "VALUES (?, ?, ?, 'sell', ?, ?, ?)",
        (
            fill_id,
            evidence["target_client_order_id"],
            evidence["symbol"],
            quantity_units,
            price,
            closed_at_iso,
        ),
    )
    conn.execute(
        "UPDATE orders SET status='filled', filled_quantity=?, filled_avg_price=?, updated_at=? "
        "WHERE client_order_id=?",
        (quantity_units, price, closed_at_iso, evidence["target_client_order_id"]),
    )
    conn.execute(
        "UPDATE close_reservations SET state='FILLED', filled_quantity=?, remaining_quantity=0 "
        "WHERE close_reservation_id=?",
        (evidence["quantity"], evidence["protective_close_reservation_id"]),
    )
    conn.execute(
        "UPDATE protective_stops SET state='SUPERSEDED', covered_quantity=0, updated_at=? "
        "WHERE protective_stop_id=?",
        (closed_at_iso, evidence["protective_stop_id"]),
    )
    conn.execute(
        "UPDATE position_episodes SET state='CLOSED', closed_at=? WHERE position_episode_id=?",
        (closed_at_iso, evidence["position_episode_id"]),
    )
    conn.commit()


class TestFindProtectiveFillClosedEpisode:
    # -----------------------------------------------------------------
    # Positives: genuine same-bar closures, equity (SPY, plain STOP) and
    # crypto (BTC/USD, STOP_LIMIT) -- driven entirely through the real
    # ExecutionLifecycleStore.ingest_execution_batch production seam.
    # -----------------------------------------------------------------

    def test_same_bar_spy_stop_closure_is_returned(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-spy-same-bar")
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            found = store.find_protective_fill_closed_episode(
                trigger_key=evidence["exit_trigger_key"], source_bar=bar
            )

            assert found == evidence["position_episode_id"]
        finally:
            conn.close()

    def test_same_bar_btc_stop_limit_closure_is_returned(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-btc-same-bar",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                limit_price_scaled=1950,
                parent_entry_time_in_force="gtc",
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            found = store.find_protective_fill_closed_episode(
                trigger_key=evidence["exit_trigger_key"], source_bar=bar
            )

            assert found == evidence["position_episode_id"]
        finally:
            conn.close()

    def test_is_select_only_and_never_mutates(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-select-only")
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            statements: list[str] = []
            conn.set_trace_callback(statements.append)
            before = conn.total_changes
            try:
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
            finally:
                conn.set_trace_callback(None)

            assert (
                conn.total_changes == before
            ), "find_protective_fill_closed_episode must be SELECT-only"
            dml_prefixes = ("INSERT ", "UPDATE ", "DELETE ", "REPLACE ", "BEGIN", "COMMIT")
            assert [
                statement
                for statement in statements
                if statement.lstrip().upper().startswith(dml_prefixes)
            ] == []
        finally:
            conn.close()

    def test_no_closure_at_all_returns_none(self, tmp_path):
        """The live/never-closed baseline graph (protective stop still
        ACTIVE, target order still unfilled) -- the ordinary "genuinely no
        live target and nothing closed it either" case."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            decision_time = datetime.fromisoformat(DECISION_TIME_ISO)
            bar = _exit_bar(symbol="SPY", decision_time=decision_time)
            evidence = _seed_baseline(
                conn, suffix="ffc-no-closure", exit_source_bar_identity=build_bar_identity(bar)
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            found = store.find_protective_fill_closed_episode(
                trigger_key=evidence["exit_trigger_key"], source_bar=bar
            )

            assert found is None
        finally:
            conn.close()

    def test_no_execution_batch_evidence_returns_none(self, tmp_path):
        """A `position_episodes`/`close_reservations`/`protective_stops`
        graph that merely *looks* closed, fabricated by direct SQL (never
        routed through a real `ingest_execution_batch` call), leaves no
        `execution_batches` receipt behind -- this method's own identity-
        bound discovery must never accept it."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            decision_time = datetime.fromisoformat(DECISION_TIME_ISO)
            bar = _exit_bar(symbol="SPY", decision_time=decision_time)
            evidence = _seed_baseline(
                conn,
                suffix="ffc-no-batch",
                exit_source_bar_identity=build_bar_identity(bar),
            )
            _corrupt_closure_via_sql(conn, evidence, closed_at_iso=DECISION_TIME_ISO)
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            found = store.find_protective_fill_closed_episode(
                trigger_key=evidence["exit_trigger_key"], source_bar=bar
            )

            assert found is None
        finally:
            conn.close()

    def test_many_days_later_closure_with_no_intervening_signal_is_returned(self, tmp_path):
        """Independent-review remediation (Critical 1): the arbitrary
        one-bar `protection_expires_at` causality window is removed --
        causality is instead proven through the signal-series chain itself.
        A genuine first EXIT_LONG dispatched against its own real opening
        ENTER's protective-fill closure, with no intervening ENTER/EXIT
        signal of any kind in between, must still resolve no matter how many
        bars later it is dispatched (here, 30 days) -- never only the
        one-bar case `test_one_bar_later_closure_is_returned` already
        proves. The caller's own fresh `BrokerEvidenceAdapter` snapshot
        (`AdmissionExecutionGateway._route_exit_long`) is the actual
        remaining backstop against genuine staleness, not a local time
        window."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-07-10T15:00:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn, suffix="ffc-many-days-later", decision_time_iso=closed_decision_time_iso
            )
            later_decision_time = closed_bar.end + timedelta(days=30)
            later_bar = _exit_bar(symbol="SPY", decision_time=later_decision_time)
            later_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                later_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=later_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=later_decision_time,
                bar=later_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            found = store.find_protective_fill_closed_episode(
                trigger_key=later_trigger_key, source_bar=later_bar
            )

            assert found == closed_evidence["position_episode_id"]
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # Phase 9 Packet B follow-up remediation: a genuinely closed episode
    # whose own strategy-signal EXIT_LONG dispatches one further bar later
    # (never only the identical bar) must still be recognized -- bounded
    # by the closing batch's own durable protection_expires_at window, the
    # same evidence-backed bound test_thirty_day_stale_closure_returns_none
    # above proves an unrelated historical closure never satisfies.
    # -----------------------------------------------------------------

    @staticmethod
    def _insert_canonical_exit_envelope(
        conn,
        *,
        trigger_key: str,
        strategy_id: str,
        symbol: str,
        decision_time: datetime,
        bar: Bar,
        action: str = "exit_long",
    ) -> None:
        """A standalone, genuinely canonical `triggers`/
        `trigger_signal_envelopes` pair -- the same payload construction
        `_seed_baseline`'s own `canonical_exit_envelope=True` path uses
        (required for `SignalEnvelopeAdapter` to accept it), without that
        fixture's own bundled OPEN episode/entry/protection graph this
        module's own later-bar tests have no evidence for. `action`
        defaults to `exit_long`; a caller needing a genuinely canonical
        intervening `enter_long` envelope passes it explicitly."""
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES (?, ?, 'strategy_signal', ?)",
            (f"trg-id-{trigger_key}", trigger_key, decision_time.isoformat()),
        )
        payload_obj = {
            "schema_version": 1,
            "strategy_id": strategy_id,
            "symbol": symbol,
            "timeframe": {"amount": 15, "unit": "minute", "anchor": "calendar"},
            "action": action,
            "decision_time": decision_time.isoformat(),
            "reason": f"canonical-envelope-{trigger_key}",
        }
        payload_json = json.dumps(payload_obj, sort_keys=True, separators=(",", ":"))
        payload_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
        conn.execute(
            "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
            "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
            "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
            "VALUES (?, 1, ?, ?, ?, ?, '15minute:calendar', ?, ?, ?, "
            "(SELECT policy_hash FROM risk_policy_snapshots LIMIT 1), ?, ?)",
            (
                trigger_key,
                strategy_id,
                symbol,
                action,
                decision_time.isoformat(),
                build_bar_identity(bar),
                payload_json,
                payload_hash,
                (decision_time + timedelta(days=1)).isoformat(),
                decision_time.isoformat(),
            ),
        )

    @staticmethod
    def _seed_strategy_exit_close_reservation(
        conn,
        *,
        trigger_key: str,
        position_episode_id: str,
        strategy_id: str,
        symbol: str,
        created_at_iso: str,
    ) -> str:
        """A minimal, schema-valid `close_reservations` row in the exact
        real initial shape `Phase7BCloseReservationStore`'s own INSERT
        produces (phase7b_close_reservation_store.py) -- `trigger_key`
        bound to the requesting EXIT's own trigger_key at creation, `state`
        the real initial `RESERVED` -- fabricated directly for this exact
        targeted regression rather than replaying the full prepare()/
        replace_protection()/resolve() sequence this test has no
        broker/handler evidence for. `parent_entry_reservation_id`/
        `supersedes_close_reservation_id` are this episode's own real,
        already-seeded rows (never fabricated IDs), so no foreign-key
        reference is ever dangling. Returns the new close_reservation_id
        so a caller may further transition it through the real
        `Phase7BCloseReservationStore.release_close_reservation()` API --
        never a further direct-SQL state mutation, since `close_
        reservations` is governed by its own real state-transition
        trigger this fixture must not attempt to bypass."""
        parent_entry_reservation_id = conn.execute(
            "SELECT opening_entry_reservation_id FROM position_episodes "
            "WHERE position_episode_id = ?",
            (position_episode_id,),
        ).fetchone()["opening_entry_reservation_id"]
        supersedes_close_reservation_id = conn.execute(
            "SELECT close_reservation_id FROM close_reservations "
            "WHERE position_episode_id = ? AND reservation_kind = 'protective_stop'",
            (position_episode_id,),
        ).fetchone()["close_reservation_id"]
        close_reservation_id = f"cr-strategy-exit-{trigger_key}"
        expires_at_iso = (datetime.fromisoformat(created_at_iso) + timedelta(days=1)).isoformat()
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, parent_entry_reservation_id, reservation_kind, "
            "strategy_id, symbol, quantity_scale, price_scale, requested_quantity, "
            "granted_quantity, remaining_quantity, state, created_at, expires_at, "
            "supersedes_close_reservation_id) "
            "VALUES (?, ?, ?, ?, 'strategy_exit', ?, ?, 0, 2, 100, 100, 100, 'RESERVED', "
            "?, ?, ?)",
            (
                close_reservation_id,
                trigger_key,
                position_episode_id,
                parent_entry_reservation_id,
                strategy_id,
                symbol,
                created_at_iso,
                expires_at_iso,
                supersedes_close_reservation_id,
            ),
        )
        return close_reservation_id

    def test_one_bar_later_closure_is_returned(self, tmp_path):
        """The exact production defect an independent read-only
        investigator reproduced: the protective stop closes the episode on
        bar N: the strategy's own stale local state does not notice and
        dispatch its own EXIT_LONG until bar N+1. This must still resolve
        to the genuine closure -- never the None a caller would otherwise
        (incorrectly) treat as an unresolvable hard failure."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn, suffix="ffc-one-bar-later", decision_time_iso=closed_decision_time_iso
            )
            later_decision_time = closed_bar.end + timedelta(minutes=15)
            later_bar = _exit_bar(symbol="SPY", decision_time=later_decision_time)
            later_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                later_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=later_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=later_decision_time,
                bar=later_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            found = store.find_protective_fill_closed_episode(
                trigger_key=later_trigger_key, source_bar=later_bar
            )

            assert found == closed_evidence["position_episode_id"]
        finally:
            conn.close()

    def test_closure_after_decision_time_returns_none(self, tmp_path):
        """A closure that happened *after* the EXIT_LONG's own decision_time
        can never resolve it -- a forward-dated closure is never sanctioned
        evidence, regardless of how close in time it is."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            exit_decision_time = datetime.fromisoformat("2026-08-09T14:45:00+00:00")
            exit_bar = _exit_bar(symbol="SPY", decision_time=exit_decision_time)
            evidence = _seed_baseline(
                conn,
                suffix="ffc-future-closure",
                decision_time_iso=exit_decision_time.isoformat(),
                exit_source_bar_identity=build_bar_identity(exit_bar),
                canonical_exit_envelope=True,
            )
            later_closure_bar = _exit_bar(
                symbol="SPY", decision_time=exit_decision_time + timedelta(minutes=15)
            )
            _close_episode_via_ingest(conn, evidence, bar=later_closure_bar)
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            found = store.find_protective_fill_closed_episode(
                trigger_key=evidence["exit_trigger_key"], source_bar=exit_bar
            )

            assert found is None
        finally:
            conn.close()

    def test_two_closed_episodes_selects_most_recent_and_resolves(self, tmp_path):
        """Two distinct genuine protective-fill closures for the identical
        strategy/symbol: only the more recent one can possibly be causally
        connected to a fresh EXIT_LONG (an older one always has the newer
        one's own opening ENTER as an intervening signal, see
        `test_intervening_entry_reservation_between_closure_and_decision_
        time_raises` and the dedicated intervening-signal tests below) --
        candidate discovery must select that newer episode outright rather
        than raising merely because an older, unrelated closure also
        exists for this strategy/symbol."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence_a, bar_a = _seed_and_close_via_ingest(
                conn, suffix="ffc-multi-a", decision_time_iso="2026-08-09T14:30:00+00:00"
            )
            evidence_b, bar_b = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-multi-b",
                strategy_id=evidence_a["strategy_id"],
                symbol=evidence_a["symbol"],
                decision_time_iso="2026-08-09T14:45:00+00:00",
            )
            assert bar_a.end < bar_b.end

            fresh_decision_time = bar_b.end + timedelta(days=30)
            fresh_bar = _exit_bar(symbol=evidence_a["symbol"], decision_time=fresh_decision_time)
            fresh_trigger_key = build_trigger_key_for_signal(
                evidence_a["strategy_id"], evidence_a["symbol"], "exit_long", fresh_decision_time
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=fresh_trigger_key,
                strategy_id=evidence_a["strategy_id"],
                symbol=evidence_a["symbol"],
                decision_time=fresh_decision_time,
                bar=fresh_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            found = store.find_protective_fill_closed_episode(
                trigger_key=fresh_trigger_key, source_bar=fresh_bar
            )

            assert found == evidence_b["position_episode_id"]
        finally:
            conn.close()

    def test_intervening_entry_reservation_between_closure_and_decision_time_raises(self, tmp_path):
        """A genuinely new `entry_reservations` row admitted for the
        identical strategy/symbol strictly after the protective-fill
        closure and at or before the current EXIT_LONG's own decision_time
        is real ambiguity: the strategy's own confused EXIT_LONG could
        equally be reacting to that newer attempt. Once a candidate closure
        has already been uniquely identified, this must raise -- never be
        silently treated as `None`."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-intervening-entry",
                decision_time_iso=closed_decision_time_iso,
            )
            later_decision_time = closed_bar.end + timedelta(minutes=15)
            later_bar = _exit_bar(symbol="SPY", decision_time=later_decision_time)
            later_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                later_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=later_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=later_decision_time,
                bar=later_bar,
            )
            # A genuinely new entry admission for the identical strategy/
            # symbol, reserved strictly between the protective-fill closure
            # and the later EXIT_LONG's own decision_time -- a minimal,
            # schema-valid `RESERVED` entry_reservations row (the same
            # unclaimed shape `_seed_stray_entry_reservation` uses
            # elsewhere), never a full episode/protection graph this
            # scenario has no evidence for. Its own trigger is genuinely
            # canonical (deterministic trigger_key plus a real envelope) --
            # the orphan-trigger remediation's own candidate-universe scan
            # now classifies any envelope-less `strategy_signal` trigger as
            # a hard failure in its own right, so this stray reservation's
            # trigger must carry real evidence to isolate the
            # entry_reservations-specific check this test targets.
            intervening_created_at = closed_bar.end + timedelta(minutes=1)
            intervening_bar = _exit_bar(symbol="SPY", decision_time=intervening_created_at)
            intervening_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "enter_long",
                intervening_created_at,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=intervening_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=intervening_created_at,
                bar=intervening_bar,
                action="enter_long",
            )
            _seed_stray_entry_reservation(
                conn,
                trigger_key=intervening_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                created_at_iso=intervening_created_at.isoformat(),
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=later_trigger_key, source_bar=later_bar
                )
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # Independent-review remediation (Critical 1): no intervening ENTER
    # strategy-signal envelope of any kind may exist between the opening
    # ENTER/protective closure and the current EXIT (including one whose
    # own admission was later REJECTED, since the envelope itself is
    # durably recorded at signal-intake time regardless of the eventual
    # admission verdict), and no cross-timeframe or corrupted opening-ENTER
    # envelope evidence. An intervening EXIT strategy-signal envelope
    # dispatched at or before this exact closure's own closure_event_at is
    # equally a hard failure -- it could have been dispatched against a
    # still-live episode. An intervening EXIT dispatched strictly after
    # closure_event_at is skipped rather than hard-failed only once no
    # close_reservations row exists at its own trigger_key (in any
    # state/episode) and no orders row exists at its own deterministic
    # SELL-side identity (Phase 9 remediation, real outer_oos production
    # failure, hardened after an independent review found "timing alone"
    # unsound: `position_episodes` has no one-OPEN-per-strategy/symbol
    # constraint, so an earlier, independently-OPEN episode for the
    # identical strategy/symbol can still be closed by a genuinely
    # admitted such EXIT, invisible to the ENTER scan above -- see
    # `test_intervening_persisted_close_reservation_in_overlapping_
    # episode_still_raises`). This is a rejection of two specific,
    # candidate-linked persisted records, never a claim of exhaustively
    # proven historical inertness -- a candidate with neither record is a
    # harmless stale
    # duplicate of the exact same closure, never genuine competing
    # evidence, and must not itself hard-fail a later, equally legitimate
    # duplicate.
    # -----------------------------------------------------------------

    def test_intervening_rejected_enter_long_signal_raises(self, tmp_path):
        """An ENTER_LONG strategy-signal envelope recorded strictly between
        the opening ENTER and the current EXIT_LONG's own decision_time --
        even one whose own admission was later REJECTED, leaving no
        downstream reservation/order -- is still real intervening evidence:
        the strategy's own confused EXIT_LONG could equally be reacting to
        that later attempt. Once a candidate closure has already been
        uniquely identified, this must raise -- never be silently treated
        as `None`."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-intervening-enter-signal",
                decision_time_iso=closed_decision_time_iso,
            )
            later_decision_time = closed_bar.end + timedelta(days=1)
            later_bar = _exit_bar(symbol="SPY", decision_time=later_decision_time)
            later_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                later_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=later_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=later_decision_time,
                bar=later_bar,
            )
            # A rejected ENTER_LONG's own durable envelope, recorded at
            # signal-intake time strictly between the opening ENTER and the
            # later EXIT_LONG's own decision_time -- zero downstream
            # reservation/order (the REJECTED shape), but the envelope
            # itself is still intervening evidence this check must catch.
            # Genuinely canonical (not a hand-rolled '{}' payload): the
            # candidate-universe scan now authenticates every candidate
            # through SignalEnvelopeAdapter before ever reaching the
            # interval comparison this test targets.
            intervening_decision_time = closed_bar.end + timedelta(hours=1)
            intervening_bar = _exit_bar(symbol="SPY", decision_time=intervening_decision_time)
            intervening_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "enter_long",
                intervening_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=intervening_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=intervening_decision_time,
                bar=intervening_bar,
                action="enter_long",
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=later_trigger_key, source_bar=later_bar
                )
        finally:
            conn.close()

    def test_intervening_enter_long_signal_raises_typed_causal_origin(self, tmp_path):
        """The exact intervening-strategy-signal-trigger branch (an
        ENTER_LONG/EXIT_LONG candidate envelope found strictly between the
        selected candidate closure's opening ENTER and this EXIT's own
        decision_time) must raise the narrow
        `ProtectiveExitHandoffInterveningStrategySignalMismatchError`
        subtype, still catchable as the plain base
        `ProtectiveExitHandoffRelationshipMismatchError`, carrying a
        `causal_origin` with exact structured fields sufficient for later
        causal binding without parsing the message, and a fixed
        `reason_code`."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-intervening-typed-origin",
                decision_time_iso=closed_decision_time_iso,
            )
            later_decision_time = closed_bar.end + timedelta(days=1)
            later_bar = _exit_bar(symbol="SPY", decision_time=later_decision_time)
            later_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                later_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=later_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=later_decision_time,
                bar=later_bar,
            )
            intervening_decision_time = closed_bar.end + timedelta(hours=1)
            intervening_bar = _exit_bar(symbol="SPY", decision_time=intervening_decision_time)
            intervening_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "enter_long",
                intervening_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=intervening_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=intervening_decision_time,
                bar=intervening_bar,
                action="enter_long",
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            expected_episode_id = closed_evidence["position_episode_id"]
            expected_entry_trigger_key = closed_evidence["entry_trigger_key"]
            expected_close_reservation_id = closed_evidence["protective_close_reservation_id"]
            expected_target_client_order_id = closed_evidence["target_client_order_id"]

            with pytest.raises(
                ProtectiveExitHandoffInterveningStrategySignalMismatchError
            ) as exc_info:
                store.find_protective_fill_closed_episode(
                    trigger_key=later_trigger_key, source_bar=later_bar
                )

            # Still catchable as the plain base type -- every existing
            # caller that only knows about
            # ProtectiveExitHandoffRelationshipMismatchError behaves
            # identically.
            assert isinstance(exc_info.value, ProtectiveExitHandoffRelationshipMismatchError)
            assert str(exc_info.value) == (
                f"trigger_key {later_trigger_key!r}: an intervening strategy-signal trigger "
                f"{intervening_trigger_key!r} exists between the opening ENTER and this "
                "EXIT_LONG's own decision_time"
            )

            origin = exc_info.value.causal_origin
            assert isinstance(origin, InterveningStrategySignalCausalOrigin)
            assert origin.exit_trigger_key == later_trigger_key
            assert origin.intervening_trigger_key == intervening_trigger_key
            assert origin.position_episode_id == expected_episode_id
            assert origin.opening_entry_trigger_key == expected_entry_trigger_key
            assert origin.protective_close_reservation_id == expected_close_reservation_id
            assert origin.protective_close_order_id == expected_target_client_order_id
            assert origin.closure_event_at == closed_bar.end
            assert origin.exit_decision_time == later_decision_time
            assert origin.reason_code == "INTERVENING_STRATEGY_SIGNAL_TRIGGER"
        finally:
            conn.close()

    def test_repeated_post_closure_duplicate_exit_signals_still_resolve(self, tmp_path):
        """Real outer_oos production regression: a strategy that re-emits
        its own EXIT_LONG signal on every subsequent bar (a level-triggered
        "I believe we should be flat" signal, rather than one fired only on
        the edge) keeps dispatching fresh, distinct EXIT_LONG triggers for
        several bars after a protective stop has already closed the
        episode, before the caller's own broker-evidence check ever gets a
        chance to short-circuit later bars. Every one of those triggers,
        including the first, is dispatched *after* this exact closure's own
        closure_event_at, so none of them could ever have found a live
        target to admit against (this strategy/symbol can hold only one
        OPEN position_episode at a time, and any admitted -- or rejected --
        ENTER_LONG reactivation in between is still an unconditional hard
        failure via the unchanged ENTER_LONG branch of this exact same
        check). Each earlier duplicate is therefore provably inert, and the
        latest EXIT_LONG must still resolve to the genuine closure -- the
        exact production shape that previously raised
        `ProtectiveExitHandoffRelationshipMismatchError` and crashed the
        outer_oos backtest stage after 1,150 saved runs."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-second-exit",
                decision_time_iso=closed_decision_time_iso,
            )
            first_exit_decision_time = closed_bar.end + timedelta(hours=1)
            first_exit_bar = _exit_bar(symbol="SPY", decision_time=first_exit_decision_time)
            first_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                first_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=first_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=first_exit_decision_time,
                bar=first_exit_bar,
            )
            second_exit_decision_time = closed_bar.end + timedelta(hours=2)
            second_exit_bar = _exit_bar(symbol="SPY", decision_time=second_exit_decision_time)
            second_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                second_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=second_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=second_exit_decision_time,
                bar=second_exit_bar,
            )
            third_exit_decision_time = closed_bar.end + timedelta(days=1)
            third_exit_bar = _exit_bar(symbol="SPY", decision_time=third_exit_decision_time)
            third_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                third_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=third_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=third_exit_decision_time,
                bar=third_exit_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            found = store.find_protective_fill_closed_episode(
                trigger_key=third_exit_trigger_key, source_bar=third_exit_bar
            )

            assert found == closed_evidence["position_episode_id"]
        finally:
            conn.close()

    @pytest.mark.parametrize("intervening_offset", [timedelta(minutes=30), timedelta(hours=1)])
    def test_intervening_exit_at_or_before_closure_still_raises(self, tmp_path, intervening_offset):
        """An intervening EXIT_LONG dispatched at or before this exact
        closure's own closure_event_at -- unlike the strictly-later
        duplicates `test_repeated_post_closure_duplicate_exit_signals_
        still_resolve` proves are harmless -- could genuinely have been
        dispatched while the episode was still live and attempted to admit
        against it. This exact boundary (never merely "any distinct EXIT
        anywhere in the interval") must remain a hard failure: real
        ambiguity, not a duplicate of already-settled evidence. Parametrized
        over an intervening offset of 30 minutes (strictly before the 1-hour
        closure) and exactly 1 hour (equal to the closure) to prove both the
        before and at-closure boundaries still raise."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_time_iso = "2026-08-09T14:00:00+00:00"
            entry_decision_time = datetime.fromisoformat(entry_decision_time_iso)
            evidence = _seed_baseline(
                conn,
                suffix="ffc-pre-closure-intervening-exit",
                decision_time_iso=entry_decision_time_iso,
                parent_entry_decision_time_iso=entry_decision_time_iso,
                exit_source_bar_identity=build_bar_identity(
                    _exit_bar(symbol="SPY", decision_time=entry_decision_time)
                ),
                canonical_entry_envelope=True,
                canonical_exit_envelope=True,
            )
            closure_bar = _exit_bar(
                symbol="SPY", decision_time=entry_decision_time + timedelta(hours=1)
            )
            _close_episode_via_ingest(conn, evidence, bar=closure_bar)

            intervening_decision_time = entry_decision_time + intervening_offset
            intervening_bar = _exit_bar(symbol="SPY", decision_time=intervening_decision_time)
            intervening_trigger_key = build_trigger_key_for_signal(
                evidence["strategy_id"], evidence["symbol"], "exit_long", intervening_decision_time
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=intervening_trigger_key,
                strategy_id=evidence["strategy_id"],
                symbol=evidence["symbol"],
                decision_time=intervening_decision_time,
                bar=intervening_bar,
            )

            later_decision_time = closure_bar.end + timedelta(days=1)
            later_bar = _exit_bar(symbol="SPY", decision_time=later_decision_time)
            later_trigger_key = build_trigger_key_for_signal(
                evidence["strategy_id"], evidence["symbol"], "exit_long", later_decision_time
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=later_trigger_key,
                strategy_id=evidence["strategy_id"],
                symbol=evidence["symbol"],
                decision_time=later_decision_time,
                bar=later_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=later_trigger_key, source_bar=later_bar
                )
        finally:
            conn.close()

    def _seed_concurrent_e1_and_protectively_closed_e2(self, conn):
        """Codex Ultra remediation fixture: `position_episodes` carries
        only `UNIQUE(symbol, strategy_id, opened_at)` (schema.py), never a
        one-OPEN-per-strategy/symbol constraint. E1 opens first (t0) and
        stays OPEN; E2, for the identical strategy/symbol, opens later
        (t1 > t0) and is genuinely closed via a real protective-stop fill
        (`_seed_and_close_via_ingest`, the same production
        `ExecutionLifecycleStore.ingest_execution_batch` seam every
        positive closure test in this module already uses). E2 becomes
        this call's own selected candidate closure; E1's own opening ENTER
        (t0) predates E2's own opening ENTER (t1), so it can never fall
        inside the `(t1, y.decision_time]` intervening-ENTER scan. Returns
        `(evidence_e1, evidence_e2, bar_e2)`."""
        e1_decision_time_iso = "2026-08-09T13:00:00+00:00"
        e1_decision_time = datetime.fromisoformat(e1_decision_time_iso)
        evidence_e1 = _seed_baseline(
            conn,
            suffix="ffc-e1-concurrent",
            decision_time_iso=e1_decision_time_iso,
            exit_source_bar_identity=build_bar_identity(
                _exit_bar(symbol="SPY", decision_time=e1_decision_time)
            ),
            canonical_entry_envelope=True,
            canonical_exit_envelope=True,
        )
        e2_decision_time_iso = "2026-08-09T14:45:00+00:00"
        evidence_e2, bar_e2 = _seed_and_close_via_ingest(
            conn,
            suffix="ffc-e2-concurrent",
            decision_time_iso=e2_decision_time_iso,
        )
        return evidence_e1, evidence_e2, bar_e2

    def _assert_intervening_persisted_close_reservation_blocks_y(
        self, tmp_path, *, release_reservation
    ):
        """Models a persisted, candidate-linked `close_reservations` row
        for `x` in an overlapping-episode fixture (E1 opened before E2,
        stays OPEN while E2 opens/closes protectively) -- it never runs
        `resolve_live_target_for_exit`, routes `x` through ordinary
        admission, submits anything to a broker, or produces a fill for
        `x`. The direct `position_episodes` CLOSED update below exists
        solely to satisfy `y`'s own current-flat precondition (the
        `open_row` guard in `find_protective_fill_closed_episode`) for
        this call; it is not evidence of how `x` itself closed E1."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence_e1, _evidence_e2, bar_e2 = self._seed_concurrent_e1_and_protectively_closed_e2(
                conn
            )

            x_decision_time = bar_e2.end + timedelta(hours=1)
            x_bar = _exit_bar(symbol="SPY", decision_time=x_decision_time)
            x_trigger_key = build_trigger_key_for_signal(
                evidence_e1["strategy_id"], evidence_e1["symbol"], "exit_long", x_decision_time
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=x_trigger_key,
                strategy_id=evidence_e1["strategy_id"],
                symbol=evidence_e1["symbol"],
                decision_time=x_decision_time,
                bar=x_bar,
            )
            close_reservation_id = self._seed_strategy_exit_close_reservation(
                conn,
                trigger_key=x_trigger_key,
                position_episode_id=evidence_e1["position_episode_id"],
                strategy_id=evidence_e1["strategy_id"],
                symbol=evidence_e1["symbol"],
                created_at_iso=x_decision_time.isoformat(),
            )
            if release_reservation:
                # The one sanctioned RESERVED->terminal transition a direct
                # application caller may invoke at all
                # (`Phase7BCloseReservationStore.release_close_reservation`,
                # phase7b_close_reservation_store.py) -- committed first so
                # this call's own `Phase7BUnitOfWork` opens a clean
                # transaction on this exact connection, never one nested
                # inside this fixture's own still-open write.
                conn.commit()
                Phase7BCloseReservationStore(conn, _ExplodingBroker()).release_close_reservation(
                    close_reservation_id
                )
            # This direct update exists only to satisfy y's own
            # current-flat precondition (the `open_row` guard in
            # find_protective_fill_closed_episode) so the intervening scan
            # below is actually reached -- it does not represent x being
            # ordinarily admitted, routed, broker-submitted, or filled. E1
            # is never itself eligible as a protective-fill candidate
            # regardless (it was never closed via a protective stop, only
            # via this direct update), mirroring `_corrupt_closure_via_
            # sql`'s own direct-SQL convention for a state this module has
            # no full prepare()/resolve()/broker replay evidence for.
            conn.execute(
                "UPDATE position_episodes SET state = 'CLOSED', closed_at = ? "
                "WHERE position_episode_id = ?",
                (x_decision_time.isoformat(), evidence_e1["position_episode_id"]),
            )

            y_decision_time = x_decision_time + timedelta(days=1)
            y_bar = _exit_bar(symbol="SPY", decision_time=y_decision_time)
            y_trigger_key = build_trigger_key_for_signal(
                evidence_e1["strategy_id"], evidence_e1["symbol"], "exit_long", y_decision_time
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=y_trigger_key,
                strategy_id=evidence_e1["strategy_id"],
                symbol=evidence_e1["symbol"],
                decision_time=y_decision_time,
                bar=y_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=y_trigger_key, source_bar=y_bar
                )
        finally:
            conn.close()

    def test_intervening_persisted_close_reservation_in_overlapping_episode_still_raises(
        self, tmp_path
    ):
        """Models persisted, candidate-linked close authority directly: a
        `close_reservations` row (`trigger_key` bound to `x`, in its own
        real initial `RESERVED` state) is seeded for an earlier,
        independently-still-OPEN episode E1 in an overlapping-episode
        fixture (E2, opened later for the identical strategy/symbol, is
        the one genuinely closed via a real protective-stop fill and
        becomes this call's own selected candidate closure). This does not
        claim `x` was ordinarily admitted, routed to a broker, submitted,
        or filled, nor that `resolve_live_target_for_exit` ever ran for it
        -- only that a persisted `close_reservations` row exists at `x`'s
        own trigger_key. The old "timing after this one closure alone is
        enough" skip could never see this, since E1's own opening ENTER
        predates E2's and so never falls inside the ENTER scan's own
        interval. A later, distinct EXIT_LONG `y` must still hard-fail."""
        self._assert_intervening_persisted_close_reservation_blocks_y(
            tmp_path, release_reservation=False
        )

    def test_intervening_released_close_reservation_in_overlapping_episode_still_raises(
        self, tmp_path
    ):
        """The identical fixture as
        `test_intervening_persisted_close_reservation_in_overlapping_
        episode_still_raises`, except `x`'s own close_reservations row has
        already reached the terminal `RELEASED` state through the one
        sanctioned RESERVED->RELEASED transition a direct caller may
        invoke (`Phase7BCloseReservationStore.release_close_reservation`,
        `release_reason='operator_abandonment'`) -- proving the presence
        check still blocks even a reservation that was itself later
        abandoned, never scoped to only 'live'/unclaimed states."""
        self._assert_intervening_persisted_close_reservation_blocks_y(
            tmp_path, release_reservation=True
        )

    def test_intervening_stray_sell_identity_order_still_raises(self, tmp_path):
        """Isolated proof of the direct-SELL-order check on its own,
        independent of any close_reservations row: a stray `orders` row at
        this exact candidate's own deterministic SELL-side
        `canonical_identity`, modeling an incomplete/corrupt graph (an
        order present with no matching close_reservations row at all) --
        constructed directly via the same `INSERT INTO orders
        (client_order_id, canonical_identity, strategy_id, symbol, side,
        ...)` column shape `Phase7BCloseReservationStore`'s own claim step
        uses (phase7b_close_reservation_store.py), never a claim that this
        order was legitimately admitted, claimed, routed, or executed.
        Still blocks the timing skip even though this candidate has no
        close_reservations row of its own at all, proving the check does
        not depend solely on close_reservations -- a stray order at a
        candidate's own identity can never evade detection merely because
        its own reservation row is absent."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-stray-order-no-reservation",
                decision_time_iso=closed_decision_time_iso,
            )

            z_decision_time = closed_bar.end + timedelta(hours=1)
            z_bar = _exit_bar(symbol="SPY", decision_time=z_decision_time)
            z_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                z_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=z_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=z_decision_time,
                bar=z_bar,
            )
            z_canonical_identity = build_canonical_identity(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                OrderSide.SELL,
                z_decision_time,
            )
            conn.execute(
                """
                INSERT INTO orders (
                    client_order_id, canonical_identity, strategy_id, symbol, side,
                    quantity, order_type, time_in_force, status, limit_price, stop_price,
                    broker_order_id, filled_quantity, filled_avg_price, submitted_at,
                    updated_at, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'market', ?, 'pending_submit', NULL, NULL, NULL, 0,
                          NULL, NULL, ?, ?)
                """,
                (
                    f"tb-stray-{z_trigger_key}",
                    z_canonical_identity,
                    closed_evidence["strategy_id"],
                    closed_evidence["symbol"],
                    OrderSide.SELL.value,
                    100.0,
                    "day",
                    z_decision_time.isoformat(),
                    z_decision_time.isoformat(),
                ),
            )

            y_decision_time = z_decision_time + timedelta(days=1)
            y_bar = _exit_bar(symbol="SPY", decision_time=y_decision_time)
            y_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                y_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=y_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=y_decision_time,
                bar=y_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=y_trigger_key, source_bar=y_bar
                )
        finally:
            conn.close()

    def test_intervening_exit_strictly_after_closure_with_risk_decision_authority_still_raises(
        self, tmp_path
    ):
        """P1 remediation: the pre-fix shortcut excused a strictly-later
        EXIT_LONG the instant it found no `close_reservations` row and no
        stray SELL-side order at that candidate's own identity, ignoring
        every other downstream authority domain
        `build_zero_downstream_authority_index` already sweeps. A genuine,
        independent `risk_decisions` row at this exact candidate's own
        trigger_key -- real downstream risk-evaluation authority -- is
        neither of those two narrow shapes, so the old shortcut would have
        wrongly excused it. It must still block a later, distinct
        EXIT_LONG."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-risk-decision-authority",
                decision_time_iso=closed_decision_time_iso,
            )

            z_decision_time = closed_bar.end + timedelta(hours=1)
            z_bar = _exit_bar(symbol="SPY", decision_time=z_decision_time)
            z_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                z_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=z_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=z_decision_time,
                bar=z_bar,
            )
            conn.execute(
                "INSERT INTO risk_decisions (trigger_key, state, latest_evaluation_id, "
                "updated_at) VALUES (?, 'FINAL_POLICY_REJECTED', 'eval-lingering-authority', ?)",
                (z_trigger_key, z_decision_time.isoformat()),
            )

            y_decision_time = z_decision_time + timedelta(days=1)
            y_bar = _exit_bar(symbol="SPY", decision_time=y_decision_time)
            y_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                y_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=y_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=y_decision_time,
                bar=y_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffInterveningStrategySignalMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=y_trigger_key, source_bar=y_bar
                )
        finally:
            conn.close()

    def test_intervening_exit_strictly_after_closure_with_execution_plan_authority_still_raises(
        self, tmp_path
    ):
        """Same shape as the `risk_decisions` proof above, for the
        `execution_plans` domain -- a real, independent `plans/verdicts`
        authority the old close_reservations/stray-order shortcut could
        never see."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-execution-plan-authority",
                decision_time_iso=closed_decision_time_iso,
            )

            z_decision_time = closed_bar.end + timedelta(hours=1)
            z_bar = _exit_bar(symbol="SPY", decision_time=z_decision_time)
            z_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                z_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=z_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=z_decision_time,
                bar=z_bar,
            )
            conn.execute(
                "INSERT INTO execution_plans (plan_id, trigger_key, created_at, state) "
                "VALUES (?, ?, ?, 'ACTIVE')",
                (f"plan-{z_trigger_key}", z_trigger_key, z_decision_time.isoformat()),
            )

            y_decision_time = z_decision_time + timedelta(days=1)
            y_bar = _exit_bar(symbol="SPY", decision_time=y_decision_time)
            y_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                y_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=y_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=y_decision_time,
                bar=y_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffInterveningStrategySignalMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=y_trigger_key, source_bar=y_bar
                )
        finally:
            conn.close()

    def test_intervening_exit_strictly_after_closure_with_admission_verdict_authority_still_raises(  # noqa: E501
        self, tmp_path
    ):
        """Same shape, for the `admission_verdicts`/`risk_evaluation_
        attempts` domain -- a real, independent verdict (even a REJECTED
        one, e.g. from a stray duplicated evaluation attempt at this exact
        candidate's own trigger_key) is genuine downstream authority the
        old shortcut could never see, and must still block a later,
        distinct EXIT_LONG."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-admission-verdict-authority",
                decision_time_iso=closed_decision_time_iso,
            )

            z_decision_time = closed_bar.end + timedelta(hours=1)
            z_bar = _exit_bar(symbol="SPY", decision_time=z_decision_time)
            z_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                z_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=z_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=z_decision_time,
                bar=z_bar,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=z_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                outcome="REJECTED",
                evaluated_at_iso=z_decision_time.isoformat(),
            )

            y_decision_time = z_decision_time + timedelta(days=1)
            y_bar = _exit_bar(symbol="SPY", decision_time=y_decision_time)
            y_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                y_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=y_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=y_decision_time,
                bar=y_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffInterveningStrategySignalMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=y_trigger_key, source_bar=y_bar
                )
        finally:
            conn.close()

    def test_intervening_exit_strictly_after_closure_with_operator_action_authority_still_raises(
        self, tmp_path
    ):
        """Same shape, for the `operator_actions` domain -- an operator
        action targeting this exact candidate's own real `triggers.
        trigger_id` primary key is genuine, independent authority the old
        shortcut could never see, and must still block a later, distinct
        EXIT_LONG."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-operator-action-authority",
                decision_time_iso=closed_decision_time_iso,
            )

            z_decision_time = closed_bar.end + timedelta(hours=1)
            z_bar = _exit_bar(symbol="SPY", decision_time=z_decision_time)
            z_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                z_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=z_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=z_decision_time,
                bar=z_bar,
            )
            conn.execute(
                "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
                "target_id, justification, operator, performed_at) "
                "VALUES (?, 'CLEAR_INTEGRITY_BLOCK', 'triggers', ?, 'hostile fixture', "
                "'hostile-operator', ?)",
                (f"op-{z_trigger_key}", f"trg-id-{z_trigger_key}", z_decision_time.isoformat()),
            )

            y_decision_time = z_decision_time + timedelta(days=1)
            y_bar = _exit_bar(symbol="SPY", decision_time=y_decision_time)
            y_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                y_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=y_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=y_decision_time,
                bar=y_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffInterveningStrategySignalMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=y_trigger_key, source_bar=y_bar
                )
        finally:
            conn.close()

    def test_intervening_exit_strictly_after_closure_with_archive_authority_still_raises(
        self, tmp_path
    ):
        """Same shape, for the `migration_anomaly_archive` domain -- an
        archived-quarantine row recorded against this exact candidate's own
        deterministic `entry_reservation_id` is genuine, independent
        authority the old shortcut could never see, and must still block a
        later, distinct EXIT_LONG."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-archive-authority",
                decision_time_iso=closed_decision_time_iso,
            )

            z_decision_time = closed_bar.end + timedelta(hours=1)
            z_bar = _exit_bar(symbol="SPY", decision_time=z_decision_time)
            z_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                z_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=z_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=z_decision_time,
                bar=z_bar,
            )
            z_entry_reservation_id = build_entry_reservation_id(z_trigger_key)
            conn.execute(
                "INSERT INTO migration_anomaly_archive (archive_id, original_table, "
                "original_primary_key, original_row_json, migration_version, "
                "validator_version, anomaly_reason, transformation_applied, "
                "canonical_evidence_hash, captured_at) "
                "VALUES (?, 'entry_reservations', ?, '{}', 'phase_7b_v1', '1', "
                "'trigger_relationship_unresolvable', 'ARCHIVED_IDENTITY_UNRESOLVABLE', "
                "'hostile-archive-hash', ?)",
                (
                    f"archive-{z_trigger_key}",
                    z_entry_reservation_id,
                    _epoch_us(z_decision_time),
                ),
            )

            y_decision_time = z_decision_time + timedelta(days=1)
            y_bar = _exit_bar(symbol="SPY", decision_time=y_decision_time)
            y_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                y_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=y_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=y_decision_time,
                bar=y_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffInterveningStrategySignalMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=y_trigger_key, source_bar=y_bar
                )
        finally:
            conn.close()

    def test_second_distinct_exit_resolves_via_a_fresh_rejected_reentry_not_this_method(
        self, tmp_path
    ):
        """Codex Ultra remediation: the actual safe sequence for a strategy
        that tracks signal-only episode state and never consumes execution
        outcomes is never "reuse the first EXIT_LONG's own already-consumed
        protective-fill closure" (the prior, now-reverted unsafe patch) --
        it is a *fresh* ENTER_LONG reactivation that is itself genuinely
        REJECTED with zero downstream descendants. This method must
        continue to hard-fail on the second, distinct EXIT_LONG exactly as
        `test_second_distinct_exit_after_genuine_closure_raises` proves,
        even once that fresh REJECTED reentry exists between the first and
        second EXIT_LONG -- `AdmissionExecutionGateway._route_exit_long`
        never resolves the second EXIT_LONG through this method at all in
        that case; it resolves through `ProtectiveExitHandoffStore.
        has_entry_never_admitted_for_exit` instead (checked first, Codex
        Ultra remediation), which correctly finds the fresh ENTER_LONG as
        the single latest prior signal and returns `True` for the identical
        trigger_key this method still hard-fails on."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-second-exit-fresh-reentry",
                decision_time_iso=closed_decision_time_iso,
            )
            first_exit_decision_time = closed_bar.end + timedelta(hours=1)
            first_exit_bar = _exit_bar(symbol="SPY", decision_time=first_exit_decision_time)
            first_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                first_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=first_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=first_exit_decision_time,
                bar=first_exit_bar,
            )

            second_entry_decision_time = closed_bar.end + timedelta(hours=2)
            second_entry_bar = _exit_bar(symbol="SPY", decision_time=second_entry_decision_time)
            second_entry_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "enter_long",
                second_entry_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=second_entry_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=second_entry_decision_time,
                bar=second_entry_bar,
                action="enter_long",
            )
            _seed_admission_verdict(
                conn,
                trigger_key=second_entry_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                outcome="REJECTED",
                evaluated_at_iso=second_entry_decision_time.isoformat(),
            )

            second_exit_decision_time = closed_bar.end + timedelta(hours=3)
            second_exit_bar = _exit_bar(symbol="SPY", decision_time=second_exit_decision_time)
            second_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                second_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=second_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=second_exit_decision_time,
                bar=second_exit_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=second_exit_trigger_key, source_bar=second_exit_bar
                )

            assert (
                store.has_entry_never_admitted_for_exit(trigger_key=second_exit_trigger_key) is True
            )
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "table, column, tampered_value",
        [
            ("trigger_signal_envelopes", "timeframe", "60minute:calendar"),
            ("trigger_signal_envelopes", "strategy_id", "unrelated_strategy"),
            ("trigger_signal_envelopes", "symbol", "QQQ"),
            ("trigger_signal_envelopes", "action", "exit_short"),
            ("triggers", "trigger_type", "kill_switch"),
        ],
    )
    def test_intervening_exit_with_tampered_raw_discriminator_still_hard_fails(
        self, tmp_path, table, column, tampered_value
    ):
        """Independent-review remediation (Important 1): the intervening
        strategy-signal scan must never prefilter candidates by their own
        raw strategy_id/symbol/timeframe/action (`trigger_signal_
        envelopes`) or trigger_type (`triggers`) columns -- every one of
        these is exactly a causal discriminator a tampered intervening
        envelope could evade a raw SQL WHERE clause through while its own
        canonical payload_json/payload_hash stay genuinely valid for the
        *original*, untampered identity (schema-invalid once its own raw
        column disagrees with its own payload). A first EXIT recorded at
        +1h whose own raw column disagrees with its own still-canonical
        15-minute payload must still be discovered and authenticated --
        and, since authentication of a self-inconsistent row can never
        succeed, must hard-fail -- rather than being silently excluded so
        a second, distinct EXIT dispatched +1d later can reuse the
        closure."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix=f"ffc-evade-{column}",
                decision_time_iso=closed_decision_time_iso,
            )
            first_exit_decision_time = closed_bar.end + timedelta(hours=1)
            first_exit_bar = _exit_bar(symbol="SPY", decision_time=first_exit_decision_time)
            first_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                first_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=first_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=first_exit_decision_time,
                bar=first_exit_bar,
            )
            # Tamper exactly one raw discriminator column -- payload_json/
            # payload_hash are left untouched, still genuinely canonical
            # for the *original* strategy_id/symbol/timeframe/action, so
            # this row is now internally self-inconsistent (raw column
            # disagrees with its own payload) rather than a genuine,
            # differently-identified signal.
            conn.execute(
                f"UPDATE {table} SET {column} = ? WHERE trigger_key = ?",  # noqa: S608
                (tampered_value, first_exit_trigger_key),
            )
            second_exit_decision_time = closed_bar.end + timedelta(days=1)
            second_exit_bar = _exit_bar(symbol="SPY", decision_time=second_exit_decision_time)
            second_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                second_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=second_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=second_exit_decision_time,
                bar=second_exit_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=second_exit_trigger_key, source_bar=second_exit_bar
                )
        finally:
            conn.close()

    def test_orphaned_intervening_strategy_signal_trigger_cannot_hide_from_causal_chain(
        self, tmp_path
    ):
        """Independent-review remediation (Important, orphan-trigger
        finding): the candidate universe must never be limited to rows
        still present in `trigger_signal_envelopes` alone -- a genuine
        `triggers` row survives deleting its own envelope row (permitted;
        no cascade or trigger prevents it), which previously hid a first
        EXIT entirely from the intervening scan. A canonical first EXIT
        recorded at +1h whose own `trigger_signal_envelopes` row is later
        deleted -- its own `triggers` row, still genuinely
        `trigger_type='strategy_signal'`, survives untouched -- must still
        be discovered and, since it can no longer be authenticated at all,
        must hard-fail rather than silently vanish so a second, distinct
        EXIT dispatched +1d later can reuse the closure."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-orphaned-trigger",
                decision_time_iso=closed_decision_time_iso,
            )
            first_exit_decision_time = closed_bar.end + timedelta(hours=1)
            first_exit_bar = _exit_bar(symbol="SPY", decision_time=first_exit_decision_time)
            first_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                first_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=first_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=first_exit_decision_time,
                bar=first_exit_bar,
            )
            # Delete only the envelope row -- the triggers row (still
            # genuinely trigger_type='strategy_signal') survives, exactly
            # the orphan this fallback must never treat as absent.
            conn.execute(
                "DELETE FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (first_exit_trigger_key,),
            )
            second_exit_decision_time = closed_bar.end + timedelta(days=1)
            second_exit_bar = _exit_bar(symbol="SPY", decision_time=second_exit_decision_time)
            second_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                second_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=second_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=second_exit_decision_time,
                bar=second_exit_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=second_exit_trigger_key, source_bar=second_exit_bar
                )
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "trigger_type, column",
        [
            ("protective_stop_breach", "source_signal_key"),
            ("daily_loss_breach", "control_epoch_id"),
            ("drawdown_breach", "control_epoch_id"),
            ("kill_switch", "control_epoch_id"),
            ("kill_switch", "source_signal_key"),
            ("startup_protection_sweep", "source_signal_key"),
        ],
    )
    def test_orphaned_intervening_trigger_disguised_as_non_strategy_family_still_hard_fails(
        self, tmp_path, trigger_type, column
    ):
        """Independent-review remediation (Important, orphan-
        classification finding): a coarse "trigger_type != 'strategy_
        signal' and any one of source_signal_key/control_epoch_id/
        liquidation_batch_id is non-NULL" classifier is itself evadable --
        an orphaned strategy-signal trigger (its own envelope deleted) can
        be relabeled with any non-strategy trigger_type and have a
        plausible-looking identity value planted in one of those columns
        (here, a genuine, already-existing trigger_key reused from
        elsewhere in this exact graph -- the opening ENTER's own) without
        that value ever resolving to real evidence in the table its own
        family actually owns (`position_episodes` for
        `protective_stop_breach`; `control_epochs`/`control_epoch_
        causation_evidence` for the control families; nothing at all for
        `startup_protection_sweep`, which has no writer or identity
        scheme anywhere in this repository). Candidate classification
        must instead exactly reconstruct each family's own authoritative
        identity and reject anything that does not reproduce it, never
        merely check that *a* value is present."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix=f"ffc-disguise-{trigger_type}-{column}",
                decision_time_iso=closed_decision_time_iso,
            )
            first_exit_decision_time = closed_bar.end + timedelta(hours=1)
            first_exit_bar = _exit_bar(symbol="SPY", decision_time=first_exit_decision_time)
            first_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                first_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=first_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=first_exit_decision_time,
                bar=first_exit_bar,
            )
            conn.execute(
                "DELETE FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (first_exit_trigger_key,),
            )
            conn.commit()
            # Disguise: relabel the surviving orphaned trigger as a non-
            # strategy family and plant a real, already-existing
            # trigger_key (the genuine opening ENTER's own) in one
            # identity column -- a value that will never resolve against
            # that family's own real evidence table. control_epoch_id is
            # itself a real foreign key into control_epochs, so it must be
            # toggled off (only between commits -- SQLite ignores the
            # pragma mid-transaction) to plant a value with no genuine
            # control_epochs row behind it at all.
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute(
                f"UPDATE triggers SET trigger_type = ?, {column} = ? "  # noqa: S608
                "WHERE trigger_key = ?",
                (trigger_type, closed_evidence["entry_trigger_key"], first_exit_trigger_key),
            )
            conn.commit()
            conn.execute("PRAGMA foreign_keys = ON")
            second_exit_decision_time = closed_bar.end + timedelta(days=1)
            second_exit_bar = _exit_bar(symbol="SPY", decision_time=second_exit_decision_time)
            second_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                second_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=second_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=second_exit_decision_time,
                bar=second_exit_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=second_exit_trigger_key, source_bar=second_exit_bar
                )
        finally:
            conn.close()

    def test_genuine_kill_switch_trigger_via_real_writer_still_hard_fails(self, tmp_path):
        """Decisive final remediation contract: a genuine `risk_decisions`
        row is not, after all, sufficient proof that an envelope-less
        `triggers` row's own `trigger_type` is authentic, because
        `AdmissionStore.t1_decision_and_initial_reservation` is *also*
        the one real production seam that records a `risk_decisions` row
        for a genuine `strategy_signal` trigger (`risk_context_service.py`
        calls this exact primitive with `trigger_type='strategy_signal'`
        for every real admission decision) -- and `risk_decisions` itself
        carries no independent, immutable record of which `trigger_type`
        it was originally decided for; it is keyed by `trigger_key` alone
        and says nothing about the mutable `triggers.trigger_type`
        column sitting beside it. A once-genuine `strategy_signal`
        trigger's own envelope can be deleted and its `trigger_type`
        column silently relabeled to `kill_switch` while its own
        already-durable `risk_decisions` row survives untouched --
        `risk_decisions` existence can never distinguish that from a
        genuinely-intended `kill_switch` activation. There is no
        immutable trigger-type binding anywhere in this schema for any
        of `daily_loss_breach`/`drawdown_breach`/`kill_switch`/
        `startup_protection_sweep` -- every envelope-less candidate of
        those families is now an unconditional hard failure, even one
        driven through this exact real writer, exactly as this test's own
        prior (now-superseded) name once asserted the opposite."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn, suffix="ffc-genuine-kill-switch"
            )
            conn.commit()

            admission_store = AdmissionStore(db_path=tmp_path / "handoff.sqlite3")
            admission_store.t1_decision_and_initial_reservation(
                trigger_key="trg-genuine-kill-switch-example",
                trigger_type="kill_switch",
                decision_state="FINAL_IGNORED",
            )

            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=closed_evidence["exit_trigger_key"], source_bar=closed_bar
                )
        finally:
            conn.close()

    def test_relabeled_strategy_signal_decision_disguised_as_kill_switch_still_hard_fails(
        self, tmp_path
    ):
        """Decisive final remediation contract -- exact repro: a canonical
        first EXIT's own envelope is genuine, and its own `risk_decisions`
        row is *also* genuine, created through the identical real public
        `AdmissionStore.t1_decision_and_initial_reservation` primitive
        used with `trigger_type='strategy_signal'` (exactly how every
        real admission decision's own `risk_decisions` row gets written
        in production). Deleting only the envelope and relabeling the
        surviving `triggers` row's `trigger_type` to `kill_switch` (its
        three identity columns already NULL, needing no further change)
        leaves a candidate that satisfies the now-removed "all-NULL plus
        a genuine risk_decisions row" shape perfectly -- proving that
        shape was never sufficient: nothing immutably binds a
        `risk_decisions` row to the specific `trigger_type` it was first
        decided for. A second, distinct EXIT dispatched a day later must
        never be allowed to reuse the original closure through this
        alias."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-relabeled-strategy-decision",
                decision_time_iso=closed_decision_time_iso,
            )
            first_exit_decision_time = closed_bar.end + timedelta(hours=1)
            first_exit_bar = _exit_bar(symbol="SPY", decision_time=first_exit_decision_time)
            first_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                first_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=first_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=first_exit_decision_time,
                bar=first_exit_bar,
            )
            conn.commit()

            # A genuine risk_decisions row for this exact trigger_key,
            # created through the real public T1 primitive with the
            # authentic trigger_type it was actually decided under.
            admission_store = AdmissionStore(db_path=tmp_path / "handoff.sqlite3")
            admission_store.t1_decision_and_initial_reservation(
                trigger_key=first_exit_trigger_key,
                trigger_type="strategy_signal",
                decision_state="FINAL_IGNORED",
            )

            # Delete only the envelope, then relabel the surviving
            # triggers row -- its own source_signal_key/control_epoch_id/
            # liquidation_batch_id are already NULL (T1 never sets them).
            conn.execute(
                "DELETE FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (first_exit_trigger_key,),
            )
            conn.execute(
                "UPDATE triggers SET trigger_type = 'kill_switch' WHERE trigger_key = ?",
                (first_exit_trigger_key,),
            )
            conn.commit()

            second_exit_decision_time = closed_bar.end + timedelta(days=1)
            second_exit_bar = _exit_bar(symbol="SPY", decision_time=second_exit_decision_time)
            second_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                second_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=second_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=second_exit_decision_time,
                bar=second_exit_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=second_exit_trigger_key, source_bar=second_exit_bar
                )
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "trigger_type", ["kill_switch", "daily_loss_breach", "drawdown_breach"]
    )
    def test_orphaned_intervening_trigger_disguised_with_bare_control_epoch_alias_still_hard_fails(
        self, tmp_path, trigger_type
    ):
        """Independent-review remediation (Important, bare-control-epoch-
        alias finding): a `control_epoch_id` alone -- even one that
        genuinely, authentically resolves to a real `control_epochs` row
        with real causation evidence -- is not reconstructible on its own,
        because nothing in `control_epochs`/`control_epoch_causation_
        evidence` ties a specific trigger_key back to a specific epoch
        (only `liquidation_batch_members`, keyed by
        `(liquidation_batch_id, trigger_key)`, does that anywhere in this
        schema). An orphaned strategy-signal trigger (its own envelope
        deleted) relabeled with a non-strategy trigger_type and repointed
        at a genuinely real, unrelated control epoch for that exact
        family -- for `kill_switch`, minted through the real
        `Phase7DCapitalControlStore.activate_kill_switch` writer, exactly
        as production would -- but with no `liquidation_batch_id`, must
        still hard-fail: nothing reciprocally binds this exact
        trigger_key to that epoch, however authentic the epoch itself
        is."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix=f"ffc-bare-epoch-{trigger_type}",
                decision_time_iso=closed_decision_time_iso,
            )
            first_exit_decision_time = closed_bar.end + timedelta(hours=1)
            first_exit_bar = _exit_bar(symbol="SPY", decision_time=first_exit_decision_time)
            first_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                first_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=first_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=first_exit_decision_time,
                bar=first_exit_bar,
            )
            conn.execute(
                "DELETE FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (first_exit_trigger_key,),
            )
            conn.commit()

            # A genuinely real, fully authentic control epoch for
            # `trigger_type` -- for kill_switch, minted through the real
            # production writer exactly as the independent review's own
            # repro specifies -- but never linked to any liquidation
            # batch/member, so no trigger_key is ever reciprocally bound
            # to it.
            activated_at = closed_bar.end - timedelta(days=1)
            if trigger_type == "kill_switch":
                Phase7DCapitalControlStore(conn).activate_kill_switch(
                    activated_at=activated_at,
                    activated_by="test-operator",
                    reason="bare-control-epoch-alias-red-test",
                )
            else:
                control_epoch_id = build_control_epoch_id(trigger_type, activated_at)
                conn.execute(
                    "INSERT INTO control_epochs (control_epoch_id, control_type, "
                    "activated_at, activated_by) VALUES (?, ?, ?, ?)",
                    (control_epoch_id, trigger_type, activated_at.isoformat(), "test-operator"),
                )
                evidence_obj = {
                    "schema_version": 1,
                    "cause_type": trigger_type,
                    "reason": "bare-control-epoch-alias-red-test",
                }
                evidence_json = json.dumps(evidence_obj, sort_keys=True, separators=(",", ":"))
                evidence_hash = hashlib.sha256(evidence_json.encode("utf-8")).hexdigest()
                conn.execute(
                    "INSERT INTO control_epoch_causation_evidence (control_epoch_id, "
                    "cause_type, evidence_json, evidence_hash, recorded_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (
                        control_epoch_id,
                        trigger_type,
                        evidence_json,
                        evidence_hash,
                        activated_at.isoformat(),
                    ),
                )
            conn.commit()

            genuine_control_epoch_id = conn.execute(
                "SELECT control_epoch_id FROM control_epochs WHERE control_type = ? "
                "ORDER BY activated_at DESC LIMIT 1",
                (trigger_type,),
            ).fetchone()["control_epoch_id"]

            # Disguise: relabel the surviving orphaned trigger with the
            # genuine epoch's own real id -- no liquidation_batch_id.
            conn.execute(
                "UPDATE triggers SET trigger_type = ?, control_epoch_id = ? "
                "WHERE trigger_key = ?",
                (trigger_type, genuine_control_epoch_id, first_exit_trigger_key),
            )
            conn.commit()

            second_exit_decision_time = closed_bar.end + timedelta(days=1)
            second_exit_bar = _exit_bar(symbol="SPY", decision_time=second_exit_decision_time)
            second_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                second_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=second_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=second_exit_decision_time,
                bar=second_exit_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=second_exit_trigger_key, source_bar=second_exit_bar
                )
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "trigger_type", ["kill_switch", "daily_loss_breach", "drawdown_breach"]
    )
    def test_id_bearing_control_family_candidate_with_full_liquidation_chain_still_hard_fails(
        self, tmp_path, trigger_type
    ):
        """Decisive final remediation contract: this repository has no
        production writer or identity contract for an ID-bearing control-
        family trigger at all -- `kill_switch` liquidation is explicitly
        forbidden (`_CONTROL_TYPES_REQUIRING_LIQUIDATION` in `phase7d_
        capital_control_store.py` names only `daily_loss_breach`/
        `drawdown_breach`), and no production code anywhere ever writes a
        `liquidation_batch_members` row binding a specific trigger_key to
        anything. Even a fully self-consistent, reciprocally-bound
        control_epoch_id/liquidation_batch_id/liquidation_batch_members
        graph -- exactly the shape a prior remediation round mistakenly
        accepted -- must hard-fail for every control-family type: the
        only accepted shape is the real, documented public T1 one (all
        three identity columns NULL plus a genuine `risk_decisions` row),
        never a speculative reconstruction of an unproven identity
        contract."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix=f"ffc-full-chain-{trigger_type}",
                decision_time_iso=closed_decision_time_iso,
            )
            first_exit_decision_time = closed_bar.end + timedelta(hours=1)
            first_exit_bar = _exit_bar(symbol="SPY", decision_time=first_exit_decision_time)
            first_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                first_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=first_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=first_exit_decision_time,
                bar=first_exit_bar,
            )
            conn.execute(
                "DELETE FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (first_exit_trigger_key,),
            )
            conn.commit()

            activated_at = closed_bar.end - timedelta(days=1)
            if trigger_type == "kill_switch":
                Phase7DCapitalControlStore(conn).activate_kill_switch(
                    activated_at=activated_at,
                    activated_by="test-operator",
                    reason="full-liquidation-chain-red-test",
                )
            else:
                control_epoch_id = build_control_epoch_id(trigger_type, activated_at)
                conn.execute(
                    "INSERT INTO control_epochs (control_epoch_id, control_type, "
                    "activated_at, activated_by) VALUES (?, ?, ?, ?)",
                    (control_epoch_id, trigger_type, activated_at.isoformat(), "test-operator"),
                )
                evidence_obj = {
                    "schema_version": 1,
                    "cause_type": trigger_type,
                    "reason": "full-liquidation-chain-red-test",
                }
                evidence_json = json.dumps(evidence_obj, sort_keys=True, separators=(",", ":"))
                evidence_hash = hashlib.sha256(evidence_json.encode("utf-8")).hexdigest()
                conn.execute(
                    "INSERT INTO control_epoch_causation_evidence (control_epoch_id, "
                    "cause_type, evidence_json, evidence_hash, recorded_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (
                        control_epoch_id,
                        trigger_type,
                        evidence_json,
                        evidence_hash,
                        activated_at.isoformat(),
                    ),
                )
            conn.commit()

            genuine_control_epoch_id = conn.execute(
                "SELECT control_epoch_id FROM control_epochs WHERE control_type = ? "
                "ORDER BY activated_at DESC LIMIT 1",
                (trigger_type,),
            ).fetchone()["control_epoch_id"]

            # A fully self-consistent, reciprocally-bound liquidation
            # batch/member graph -- exactly what would previously satisfy
            # every check the prior classifier round applied. No
            # production writer anywhere ever creates this shape for
            # `kill_switch` at all (liquidation is structurally forbidden
            # for it); for daily_loss_breach/drawdown_breach it also has
            # no real writer today. Still constructed here to prove the
            # classifier no longer accepts it regardless of internal
            # self-consistency.
            liquidation_batch_id = build_liquidation_batch_id(genuine_control_epoch_id)
            conn.execute(
                "INSERT INTO liquidation_batches (liquidation_batch_id, control_epoch_id, "
                "created_at, state) VALUES (?, ?, ?, 'OPEN')",
                (liquidation_batch_id, genuine_control_epoch_id, activated_at.isoformat()),
            )
            conn.execute(
                "INSERT INTO liquidation_batch_members (liquidation_batch_id, trigger_key, "
                "symbol, strategy_id) VALUES (?, ?, ?, ?)",
                (
                    liquidation_batch_id,
                    first_exit_trigger_key,
                    closed_evidence["symbol"],
                    closed_evidence["strategy_id"],
                ),
            )
            conn.commit()

            # Disguise: relabel the surviving orphaned trigger with the
            # genuine epoch/batch identity, now fully reciprocally bound.
            conn.execute(
                "UPDATE triggers SET trigger_type = ?, control_epoch_id = ?, "
                "liquidation_batch_id = ? WHERE trigger_key = ?",
                (
                    trigger_type,
                    genuine_control_epoch_id,
                    liquidation_batch_id,
                    first_exit_trigger_key,
                ),
            )
            conn.commit()

            second_exit_decision_time = closed_bar.end + timedelta(days=1)
            second_exit_bar = _exit_bar(symbol="SPY", decision_time=second_exit_decision_time)
            second_exit_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                second_exit_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=second_exit_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=second_exit_decision_time,
                bar=second_exit_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=second_exit_trigger_key, source_bar=second_exit_bar
                )
        finally:
            conn.close()

    def test_cross_timeframe_opening_entry_raises(self, tmp_path):
        """The opening ENTER's own persisted timeframe must agree exactly
        with the current EXIT_LONG's own timeframe -- a closure whose
        opening ENTER was recorded on a different timeframe series must
        never be treated as the same causal chain."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-cross-timeframe",
                decision_time_iso=closed_decision_time_iso,
            )
            # Rebuild the opening ENTER's own envelope as a fully
            # self-consistent (still SignalEnvelopeAdapter-valid) 60-minute
            # payload/hash -- a legitimately different, internally coherent
            # timeframe series, never a torn raw-column-vs-payload
            # mismatch (which would instead surface as a payload integrity
            # failure, not the cross-timeframe relationship this test
            # targets).
            entry_row = conn.execute(
                "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (closed_evidence["entry_trigger_key"],),
            ).fetchone()
            mismatched_payload_obj = {
                "schema_version": 1,
                "strategy_id": closed_evidence["strategy_id"],
                "symbol": closed_evidence["symbol"],
                "timeframe": {"amount": 60, "unit": "minute", "anchor": "calendar"},
                "action": "enter_long",
                "decision_time": entry_row["decision_time"],
                "reason": "cross-timeframe-opening-entry",
            }
            mismatched_payload_json = json.dumps(
                mismatched_payload_obj, sort_keys=True, separators=(",", ":")
            )
            mismatched_payload_hash = hashlib.sha256(
                mismatched_payload_json.encode("utf-8")
            ).hexdigest()
            conn.execute(
                "UPDATE trigger_signal_envelopes SET timeframe = '60minute:calendar', "
                "payload_json = ?, payload_hash = ? WHERE trigger_key = ?",
                (
                    mismatched_payload_json,
                    mismatched_payload_hash,
                    closed_evidence["entry_trigger_key"],
                ),
            )
            conn.commit()
            later_decision_time = closed_bar.end + timedelta(hours=1)
            later_bar = _exit_bar(symbol="SPY", decision_time=later_decision_time)
            later_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                later_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=later_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=later_decision_time,
                bar=later_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=later_trigger_key, source_bar=later_bar
                )
        finally:
            conn.close()

    def test_corrupted_opening_entry_envelope_payload_hash_raises(self, tmp_path):
        """The opening ENTER's own envelope is authenticated through the
        same authoritative `SignalEnvelopeAdapter` production admission
        already trusts -- a tampered `payload_hash` that no longer agrees
        with the recomputed SHA-256 over `payload_json` must raise, never
        be silently accepted because the surrounding row shape still looks
        plausible."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-corrupt-entry-hash",
                decision_time_iso=closed_decision_time_iso,
            )
            conn.execute(
                "UPDATE trigger_signal_envelopes SET payload_hash = 'deadbeef' "
                "WHERE trigger_key = ?",
                (closed_evidence["entry_trigger_key"],),
            )
            conn.commit()
            later_decision_time = closed_bar.end + timedelta(hours=1)
            later_bar = _exit_bar(symbol="SPY", decision_time=later_decision_time)
            later_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                later_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=later_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=later_decision_time,
                bar=later_bar,
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=later_trigger_key, source_bar=later_bar
                )
        finally:
            conn.close()

    def test_corrupted_opening_entry_risk_policy_snapshot_raises(self, tmp_path):
        """Independent-review remediation (Important 2): the opening
        ENTER's own risk-policy evidence must be independently
        authenticated through the same `RiskPolicyAdapter` production
        admission already trusts for the EXIT -- entry and exit may
        legitimately reference different policy snapshots, so the EXIT's
        own (untouched, still-valid) policy check can never stand in for
        the ENTER's own. Repointing the ENTER's own envelope `policy_hash`
        at a new risk_policy_snapshots row whose hash column looks
        genuinely shaped but whose own `canonical_policy_json` content
        does not reproduce it (the identical corruption shape
        `test_policy_snapshot_content_corrupted_with_unchanged_hash_
        raises` already proves for the EXIT) must raise, never be
        silently accepted because `SignalEnvelopeAdapter`'s own envelope-
        shape check already passed."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn, suffix="ffc-corrupt-entry-policy"
            )
            malformed_policy_hash = hashlib.sha256(b"malformed-entry-policy").hexdigest()
            conn.execute(
                "INSERT INTO risk_policy_snapshots (policy_hash, schema_version, "
                "canonical_policy_json, evaluator_version, first_recorded_at) "
                "VALUES (?, 1, '{}', 1, ?)",
                (malformed_policy_hash, DECISION_TIME_ISO),
            )
            conn.execute(
                "UPDATE trigger_signal_envelopes SET policy_hash = ? WHERE trigger_key = ?",
                (malformed_policy_hash, closed_evidence["entry_trigger_key"]),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=closed_evidence["exit_trigger_key"], source_bar=closed_bar
                )
        finally:
            conn.close()

    def test_same_timestamp_intervening_entry_reservation_at_closure_boundary_raises(
        self, tmp_path
    ):
        """Independent-review remediation (Critical 2): a genuinely new
        `entry_reservations` row created at exactly the protective-fill
        closure's own `event_at` -- not merely strictly after it -- is
        still real ambiguity this fallback must never ignore on an
        equality technicality. Only the already-authenticated parent
        opening-ENTER reservation itself is ever excused by identity."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            closed_decision_time_iso = "2026-08-09T14:45:00+00:00"
            closed_evidence, closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-same-ts-intervening-entry",
                decision_time_iso=closed_decision_time_iso,
            )
            later_decision_time = closed_bar.end + timedelta(hours=1)
            later_bar = _exit_bar(symbol="SPY", decision_time=later_decision_time)
            later_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "exit_long",
                later_decision_time,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=later_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=later_decision_time,
                bar=later_bar,
            )
            # The stray reservation itself is created at exactly the
            # closure's own event_at (closed_bar.end) -- the boundary
            # itself, never strictly after it. Its own backing trigger
            # needs a genuinely canonical envelope (the orphan-trigger
            # remediation's own candidate-universe scan now hard-fails any
            # envelope-less `strategy_signal` trigger in its own right,
            # regardless of timing) at a decision_time one minute later,
            # to avoid colliding with this graph's own real opening ENTER
            # or its placeholder EXIT envelope -- both already occupy the
            # deterministic identity for decision_time == closed_bar.end
            # exactly.
            intervening_created_at = closed_bar.end + timedelta(minutes=1)
            intervening_bar = _exit_bar(symbol="SPY", decision_time=intervening_created_at)
            intervening_trigger_key = build_trigger_key_for_signal(
                closed_evidence["strategy_id"],
                closed_evidence["symbol"],
                "enter_long",
                intervening_created_at,
            )
            self._insert_canonical_exit_envelope(
                conn,
                trigger_key=intervening_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time=intervening_created_at,
                bar=intervening_bar,
                action="enter_long",
            )
            _seed_stray_entry_reservation(
                conn,
                trigger_key=intervening_trigger_key,
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                created_at_iso=closed_bar.end.isoformat(),
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=later_trigger_key, source_bar=later_bar
                )
        finally:
            conn.close()

    def test_pre_opening_protective_fill_raises(self, tmp_path):
        """Independent-review remediation (Important 4): every closing
        protective fill must be at or after the episode's own `opened_at`
        (equivalently, the opening fill's own `filled_at`) -- a fill dated
        before the position was ever opened is a chronology violation that
        must raise, never be silently accepted merely because it is
        otherwise well-formed."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-pre-opening-fill")
            pre_opening_at = (
                datetime.fromisoformat(DECISION_TIME_ISO) - timedelta(days=1)
            ).isoformat()
            conn.execute(
                "UPDATE fills SET filled_at = ? WHERE client_order_id = ?",
                (pre_opening_at, evidence["target_client_order_id"]),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_pre_target_submission_protective_fill_raises(self, tmp_path):
        """Independent-review remediation (Important 4): every closing
        protective fill must be at or after its own target order's
        `submitted_at` -- a fill dated before the protective target order
        was ever submitted is a chronology violation that must raise."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-pre-submission-fill")
            # The genuine closing fill is dated `bar.end`
            # (`_close_episode_via_ingest`'s own fixture default) -- moving
            # the target order's own `submitted_at` strictly later than that
            # fill puts the fill before its own order was ever submitted.
            after_fill_submission_at = (bar.end + timedelta(minutes=5)).isoformat()
            conn.execute(
                "UPDATE orders SET submitted_at = ? WHERE client_order_id = ?",
                (after_fill_submission_at, evidence["target_client_order_id"]),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_older_closed_episode_with_current_malformed_open_graph_returns_none(self, tmp_path):
        """CRITICAL finding's second concern: an older genuine closure must
        not be returned when the strategy/symbol currently carries an OPEN
        (but ineligible/malformed) episode -- that OPEN episode's own
        graph problem must surface as the original hard failure, never be
        silently masked as an already-resolved outcome."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            stale_decision_time_iso = "2026-07-10T15:00:00+00:00"
            closed_evidence, _closed_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-older-closed",
                decision_time_iso=stale_decision_time_iso,
            )
            # A second, currently OPEN episode for the identical
            # strategy/symbol whose own protective stop is malformed
            # (SUPERSEDED with a live episode is never a sanctioned shape) --
            # resolve_live_target_for_exit's own strict candidate query would
            # find zero rows for it too, exactly the ambiguity this method
            # must never paper over.
            open_decision_time = datetime.fromisoformat(DECISION_TIME_ISO)
            open_bar = _exit_bar(symbol=closed_evidence["symbol"], decision_time=open_decision_time)
            open_evidence = _seed_baseline(
                conn,
                suffix="ffc-open-malformed",
                strategy_id=closed_evidence["strategy_id"],
                symbol=closed_evidence["symbol"],
                decision_time_iso=DECISION_TIME_ISO,
                exit_source_bar_identity=build_bar_identity(open_bar),
                position_episode_state="OPEN",
                protective_stop_state="SUPERSEDED",
            )
            assert open_evidence["strategy_id"] == closed_evidence["strategy_id"]
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            found = store.find_protective_fill_closed_episode(
                trigger_key=open_evidence["exit_trigger_key"], source_bar=open_bar
            )

            assert found is None
        finally:
            conn.close()

    def test_wrong_strategy_symbol_closure_returns_none(self, tmp_path):
        """A genuine same-timestamp protective-fill closure for a different
        strategy_id/symbol must never satisfy this trigger's own linkage."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            _other_evidence, _other_bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-wrong-identity-other",
                strategy_id="qqq_mean_reversion",
                symbol="QQQ",
            )
            this_decision_time = datetime.fromisoformat(DECISION_TIME_ISO)
            this_bar = _exit_bar(symbol="SPY", decision_time=this_decision_time)
            this_evidence = _seed_baseline(
                conn,
                suffix="ffc-wrong-identity-this",
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                exit_source_bar_identity=build_bar_identity(this_bar),
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            found = store.find_protective_fill_closed_episode(
                trigger_key=this_evidence["exit_trigger_key"], source_bar=this_bar
            )

            assert found is None
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # source_bar authority: wrong content identity, wrong time, wrong type.
    # -----------------------------------------------------------------

    def test_wrong_bar_identity_raises(self, tmp_path):
        """A `source_bar` whose `.end` matches the envelope's own
        decision_time but whose own OHLCV content -- and therefore its own
        `build_bar_identity(...)` -- disagrees with the envelope's
        persisted `source_bar_identity` must never be silently accepted.
        This is a distinct relationship-mismatch branch from the
        intervening-strategy-signal-trigger one, so it must stay the plain
        base `ProtectiveExitHandoffRelationshipMismatchError` -- never the
        narrow `ProtectiveExitHandoffInterveningStrategySignalMismatchError`
        subtype."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            decision_time = datetime.fromisoformat(DECISION_TIME_ISO)
            seeded_bar = _exit_bar(symbol="SPY", decision_time=decision_time, price=100.0)
            evidence = _seed_baseline(
                conn,
                suffix="ffc-wrong-bar-identity",
                exit_source_bar_identity=build_bar_identity(seeded_bar),
            )
            wrong_bar = _exit_bar(symbol="SPY", decision_time=decision_time, price=250.0)
            assert wrong_bar.end == seeded_bar.end
            assert build_bar_identity(wrong_bar) != build_bar_identity(seeded_bar)
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError) as exc_info:
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=wrong_bar
                )
            assert not isinstance(
                exc_info.value, ProtectiveExitHandoffInterveningStrategySignalMismatchError
            )
        finally:
            conn.close()

    def test_wrong_decision_time_raises(self, tmp_path):
        """A `source_bar` whose `.end` disagrees with the envelope's own
        `decision_time` (a caller confused about which bar it is even
        evaluating) must never be silently accepted -- not even by a
        single second."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            decision_time = datetime.fromisoformat(DECISION_TIME_ISO)
            seeded_bar = _exit_bar(symbol="SPY", decision_time=decision_time)
            evidence = _seed_baseline(
                conn,
                suffix="ffc-wrong-decision-time",
                exit_source_bar_identity=build_bar_identity(seeded_bar),
            )
            wrong_bar = _exit_bar(symbol="SPY", decision_time=decision_time + timedelta(seconds=1))
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=wrong_bar
                )
        finally:
            conn.close()

    def test_non_bar_source_bar_raises_validation_error(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            decision_time = datetime.fromisoformat(DECISION_TIME_ISO)
            bar = _exit_bar(symbol="SPY", decision_time=decision_time)
            evidence = _seed_baseline(
                conn, suffix="ffc-non-bar", exit_source_bar_identity=build_bar_identity(bar)
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar="not-a-bar"
                )
        finally:
            conn.close()

    def test_unknown_trigger_key_raises_not_found(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            bar = _exit_bar(symbol="SPY", decision_time=datetime.fromisoformat(DECISION_TIME_ISO))
            with pytest.raises(ProtectiveExitHandoffNotFoundError):
                store.find_protective_fill_closed_episode(
                    trigger_key="trg-never-seeded", source_bar=bar
                )
        finally:
            conn.close()

    def test_malformed_trigger_key_raises_validation_error(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            bar = _exit_bar(symbol="SPY", decision_time=datetime.fromisoformat(DECISION_TIME_ISO))
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.find_protective_fill_closed_episode(trigger_key="   ", source_bar=bar)
        finally:
            conn.close()

    def test_non_exit_long_envelope_action_raises_state_error(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="ffc-exit-short", envelope_action="exit_short")
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            bar = _exit_bar(symbol="SPY", decision_time=datetime.fromisoformat(DECISION_TIME_ISO))
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # Directed graph drift: once a candidate is uniquely identity-bound,
    # any corruption in its transitively-dependent graph must raise --
    # never silently degrade to `None`.
    # -----------------------------------------------------------------

    def test_corrupted_close_reservation_counters_raise(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-drift-cr-counters")
            conn.execute(
                "UPDATE close_reservations SET filled_quantity = filled_quantity - 1, "
                "remaining_quantity = 1 WHERE close_reservation_id = ?",
                (evidence["protective_close_reservation_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_corrupted_protective_stop_state_raises(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-drift-stop-state")
            conn.execute(
                "UPDATE protective_stops SET state = 'ACTIVE' WHERE protective_stop_id = ?",
                (evidence["protective_stop_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_corrupted_target_canonical_identity_raises(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-drift-target-identity")
            conn.execute(
                "UPDATE orders SET canonical_identity = 'wrong|stop_child' "
                "WHERE client_order_id = ?",
                (evidence["target_client_order_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_corrupted_episode_closed_at_raises(self, tmp_path):
        """`closed_at` disagreeing with the trigger's own decision_time
        despite the execution_batches evidence otherwise matching -- the
        episode row's own `_verify_protective_fill_closure_graph_authority`
        check, distinct from (and defense-in-depth beyond) the discovery
        query's own `event_at` binding."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-drift-episode-closed-at")
            conn.execute(
                "UPDATE position_episodes SET closed_at = ? WHERE position_episode_id = ?",
                ("2026-01-01T00:00:00+00:00", evidence["position_episode_id"]),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # Task 9 exact-review remediation: Important 1 (SELL limit fill floor),
    # Important 2 (batch/bar-bound fill chronology), Important 4 (oto_
    # children resolved_at/reconciliation_evidence_json), Important 5
    # (canonical trigger/envelope authority).
    # -----------------------------------------------------------------

    def test_btc_stop_limit_target_fill_below_limit_price_raises(self, tmp_path):
        """Important 1: a SELL STOP_LIMIT protective target's own fill --
        individual and weighted-average alike -- must never be accepted
        below its own durable limit_price, even when the aggregate
        quantity/weighted-average otherwise self-consistently agrees with
        the order's own filled_quantity/filled_avg_price (a real-world
        exploit: fills.price and orders.filled_avg_price corrupted together
        to the identical below-limit value, so `phase8_exact_fill_
        authority`'s own aggregate check alone cannot catch it)."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(
                conn,
                suffix="ffc-btc-below-limit",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                limit_price_scaled=1950,
                parent_entry_time_in_force="gtc",
            )
            below_limit_price = 19.49
            conn.execute(
                "UPDATE fills SET price = ? WHERE client_order_id = ?",
                (below_limit_price, evidence["target_client_order_id"]),
            )
            conn.execute(
                "UPDATE orders SET filled_avg_price = ? WHERE client_order_id = ?",
                (below_limit_price, evidence["target_client_order_id"]),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_old_partial_fill_plus_current_bar_fill_split_raises(self, tmp_path):
        """Important 2: a target order's own FILLED aggregate composed of
        one exact 50% fill from a wholly earlier, unrelated batch (100 days
        before source_bar) plus one genuine current-bar fill must never be
        accepted -- the sanctioned fallback case is specifically a closure
        achieved *within this matched batch's own advance(bar) call*, not
        merely "the most recent fill happens to fall inside the bar"."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            decision_time_iso = DECISION_TIME_ISO
            decision_time = datetime.fromisoformat(decision_time_iso)
            symbol = "SPY"
            bar = _exit_bar(symbol=symbol, decision_time=decision_time)
            evidence = _seed_baseline(
                conn,
                suffix="ffc-old-partial-split",
                symbol=symbol,
                quantity=100,
                quantity_scale=0,
                decision_time_iso=decision_time_iso,
                exit_source_bar_identity=build_bar_identity(bar),
                canonical_exit_envelope=True,
                canonical_entry_envelope=True,
            )
            price = evidence["stop_price_scaled"] / (10 ** evidence["price_scale"])
            old_filled_at = decision_time - timedelta(days=100)
            old_fill = Fill(
                fill_id=f"fill-old-{evidence['target_client_order_id']}",
                client_order_id=evidence["target_client_order_id"],
                symbol=symbol,
                side=OrderSide.SELL,
                quantity=50.0,
                price=price,
                filled_at=old_filled_at,
            )
            partial_order = Order(
                client_order_id=evidence["target_client_order_id"],
                symbol=symbol,
                side=OrderSide.SELL,
                quantity=100.0,
                order_type=OrderType(evidence["target_order_type"]),
                time_in_force=TimeInForce(evidence["target_time_in_force"]),
                status=OrderStatus.PARTIALLY_FILLED,
                stop_price=price,
                limit_price=None,
                broker_order_id=evidence["target_broker_order_id"],
                filled_quantity=50.0,
                filled_avg_price=price,
                submitted_at=old_filled_at,
                updated_at=old_filled_at,
            )
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(partial_order,),
                fills=(old_fill,),
                event_at=old_filled_at,
                protection_expires_at=old_filled_at + timedelta(days=1),
            )

            new_fill = Fill(
                fill_id=f"fill-new-{evidence['target_client_order_id']}",
                client_order_id=evidence["target_client_order_id"],
                symbol=symbol,
                side=OrderSide.SELL,
                quantity=50.0,
                price=price,
                filled_at=bar.start,
            )
            completing_order = Order(
                client_order_id=evidence["target_client_order_id"],
                symbol=symbol,
                side=OrderSide.SELL,
                quantity=100.0,
                order_type=OrderType(evidence["target_order_type"]),
                time_in_force=TimeInForce(evidence["target_time_in_force"]),
                status=OrderStatus.FILLED,
                stop_price=price,
                limit_price=None,
                broker_order_id=evidence["target_broker_order_id"],
                filled_quantity=100.0,
                filled_avg_price=price,
                submitted_at=old_filled_at,
                updated_at=bar.start,
            )
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(completing_order,),
                fills=(new_fill,),
                event_at=bar.end,
                protection_expires_at=bar.end + timedelta(days=1),
            )

            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_execution_batch_zero_dml_after_old_partial_fill_split_attack(self, tmp_path):
        """Important 2 (typed zero-DML companion): the rejected old+current
        fill-split attack must never mutate durable state -- SELECT-only,
        exactly like every other call to this method."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            decision_time_iso = DECISION_TIME_ISO
            decision_time = datetime.fromisoformat(decision_time_iso)
            symbol = "SPY"
            bar = _exit_bar(symbol=symbol, decision_time=decision_time)
            evidence = _seed_baseline(
                conn,
                suffix="ffc-old-partial-split-zerodml",
                symbol=symbol,
                quantity=100,
                quantity_scale=0,
                decision_time_iso=decision_time_iso,
                exit_source_bar_identity=build_bar_identity(bar),
                canonical_exit_envelope=True,
                canonical_entry_envelope=True,
            )
            price = evidence["stop_price_scaled"] / (10 ** evidence["price_scale"])
            old_filled_at = decision_time - timedelta(days=100)
            old_fill = Fill(
                fill_id=f"fill-old-{evidence['target_client_order_id']}",
                client_order_id=evidence["target_client_order_id"],
                symbol=symbol,
                side=OrderSide.SELL,
                quantity=50.0,
                price=price,
                filled_at=old_filled_at,
            )
            partial_order = Order(
                client_order_id=evidence["target_client_order_id"],
                symbol=symbol,
                side=OrderSide.SELL,
                quantity=100.0,
                order_type=OrderType(evidence["target_order_type"]),
                time_in_force=TimeInForce(evidence["target_time_in_force"]),
                status=OrderStatus.PARTIALLY_FILLED,
                stop_price=price,
                limit_price=None,
                broker_order_id=evidence["target_broker_order_id"],
                filled_quantity=50.0,
                filled_avg_price=price,
                submitted_at=old_filled_at,
                updated_at=old_filled_at,
            )
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(partial_order,),
                fills=(old_fill,),
                event_at=old_filled_at,
                protection_expires_at=old_filled_at + timedelta(days=1),
            )
            new_fill = Fill(
                fill_id=f"fill-new-{evidence['target_client_order_id']}",
                client_order_id=evidence["target_client_order_id"],
                symbol=symbol,
                side=OrderSide.SELL,
                quantity=50.0,
                price=price,
                filled_at=bar.start,
            )
            completing_order = Order(
                client_order_id=evidence["target_client_order_id"],
                symbol=symbol,
                side=OrderSide.SELL,
                quantity=100.0,
                order_type=OrderType(evidence["target_order_type"]),
                time_in_force=TimeInForce(evidence["target_time_in_force"]),
                status=OrderStatus.FILLED,
                stop_price=price,
                limit_price=None,
                broker_order_id=evidence["target_broker_order_id"],
                filled_quantity=100.0,
                filled_avg_price=price,
                submitted_at=old_filled_at,
                updated_at=bar.start,
            )
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(completing_order,),
                fills=(new_fill,),
                event_at=bar.end,
                protection_expires_at=bar.end + timedelta(days=1),
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            statements: list[str] = []
            conn.set_trace_callback(statements.append)
            before = conn.total_changes
            try:
                with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                    store.find_protective_fill_closed_episode(
                        trigger_key=evidence["exit_trigger_key"], source_bar=bar
                    )
            finally:
                conn.set_trace_callback(None)

            assert conn.total_changes == before
            dml_prefixes = ("INSERT ", "UPDATE ", "DELETE ", "REPLACE ", "BEGIN", "COMMIT")
            assert [
                statement
                for statement in statements
                if statement.lstrip().upper().startswith(dml_prefixes)
            ] == []
        finally:
            conn.close()

    def test_corrupted_oto_child_resolved_at_raises(self, tmp_path):
        """Important 4: a garbage (non-canonical-UTC) `oto_children.
        resolved_at` must never be silently accepted -- it was previously
        joined but never re-parsed/re-validated."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-drift-oc-resolved-at")
            conn.execute(
                "UPDATE oto_children SET resolved_at = 'garbage' "
                "WHERE child_client_order_id = ?",
                (evidence["target_client_order_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_corrupted_oto_child_reconciliation_evidence_raises(self, tmp_path):
        """Important 4: a blank `oto_children.reconciliation_evidence_json`
        must never be silently accepted -- it was previously joined but
        never actually checked for presence."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-drift-oc-evidence")
            conn.execute(
                "UPDATE oto_children SET reconciliation_evidence_json = '   ' "
                "WHERE child_client_order_id = ?",
                (evidence["target_client_order_id"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_noncanonical_trigger_key_for_envelope_content_raises(self, tmp_path):
        """Important 5: a trigger_key that is not the exact
        `build_trigger_key_for_signal` identity for its own envelope's
        strategy_id/symbol/action/decision_time must never be accepted,
        even though a real, otherwise-genuine closure exists under it --
        this is the arbitrary `trg-exit-*` style key the pre-remediation
        fixture itself used, now proven rejected directly. This authority
        is now delegated to `SignalEnvelopeAdapter.get_for_trigger`
        (independent-reviewer follow-up), which raises
        `SignalEnvelopeAdapterIntegrityError` -- translated here to
        `ProtectiveExitHandoffIntegrityError` -- rather than the prior
        hand-rolled `ProtectiveExitHandoffRelationshipMismatchError`."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-noncanonical-trigger-key")
            arbitrary_trigger_key = "trg-exit-arbitrary-not-canonical"
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute(
                "UPDATE triggers SET trigger_key = ? WHERE trigger_key = ?",
                (arbitrary_trigger_key, evidence["exit_trigger_key"]),
            )
            conn.execute(
                "UPDATE trigger_signal_envelopes SET trigger_key = ? WHERE trigger_key = ?",
                (arbitrary_trigger_key, evidence["exit_trigger_key"]),
            )
            conn.execute("PRAGMA foreign_keys = ON")
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=arbitrary_trigger_key, source_bar=bar
                )
        finally:
            conn.close()

    def test_tampered_payload_hash_raises(self, tmp_path):
        """Important 5: payload_hash must genuinely equal
        sha256(payload_json) -- a tampered hash (or tampered payload) must
        never be silently accepted."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-tampered-payload-hash")
            conn.execute(
                "UPDATE trigger_signal_envelopes SET payload_hash = ? WHERE trigger_key = ?",
                ("0" * 64, evidence["exit_trigger_key"]),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_tampered_payload_timeframe_raises(self, tmp_path):
        """Important 5: the envelope's own `timeframe` column must agree
        with the payload's own embedded timeframe -- a payload edited to
        claim a different timeframe (with its hash recomputed to still
        match, i.e. an internally-consistent but envelope-disagreeing
        payload) must never be silently accepted. Now raised by
        `SignalEnvelopeAdapter.get_for_trigger` (its own `payload_json`
        round-trip through `PersistedSignalEnvelopeEvidence`), translated
        to `ProtectiveExitHandoffIntegrityError`."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-tampered-timeframe")
            row = conn.execute(
                "SELECT payload_json FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            ).fetchone()
            payload = json.loads(row["payload_json"])
            payload["timeframe"]["amount"] = 30
            new_payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
            new_payload_hash = hashlib.sha256(new_payload_json.encode("utf-8")).hexdigest()
            conn.execute(
                "UPDATE trigger_signal_envelopes SET payload_json = ?, payload_hash = ? "
                "WHERE trigger_key = ?",
                (new_payload_json, new_payload_hash, evidence["exit_trigger_key"]),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_pretty_unsorted_payload_with_recomputed_hash_raises(self, tmp_path):
        """Independent-reviewer follow-up: a genuine closure's
        `payload_json` rewritten as pretty-printed, unsorted-key JSON
        (semantically identical content, `payload_hash` recomputed to
        match the new bytes) must never be silently accepted. The prior
        hand-rolled manual verifier only checked the *parsed* payload's
        top-level keyset and `.get()`-based nested values, never that
        `payload_json` was the exact canonical compact sorted-key
        serialization -- `SignalEnvelopeAdapter`'s own
        `PersistedSignalEnvelopeEvidence` requires exact byte-for-byte
        canonical JSON and rejects this rewrite."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-pretty-unsorted-payload")
            row = conn.execute(
                "SELECT payload_json FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            ).fetchone()
            payload = json.loads(row["payload_json"])
            # Semantically identical content, but pretty-printed and with
            # keys in insertion order (schema_version/strategy_id/symbol/
            # timeframe/action/decision_time/reason) rather than sorted --
            # a byte-for-byte different serialization of the same payload.
            rewritten_payload_json = json.dumps(payload, indent=2, sort_keys=False)
            assert rewritten_payload_json != row["payload_json"]
            rewritten_payload_hash = hashlib.sha256(
                rewritten_payload_json.encode("utf-8")
            ).hexdigest()
            conn.execute(
                "UPDATE trigger_signal_envelopes SET payload_json = ?, payload_hash = ? "
                "WHERE trigger_key = ?",
                (rewritten_payload_json, rewritten_payload_hash, evidence["exit_trigger_key"]),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_payload_timeframe_extra_nested_key_raises(self, tmp_path):
        """Independent-reviewer follow-up: a genuine closure's payload
        whose nested `timeframe` dict gains an extra `"extra": "ignored"`
        key (canonical compact sorted-key JSON re-serialized around it,
        `payload_hash` recomputed to match) must never be silently
        accepted. The prior manual verifier read the nested timeframe via
        `.get("amount")`/`.get("unit")`/`.get("anchor")`, which silently
        tolerates an unexpected extra sibling key --
        `SignalEnvelopeAdapter`'s own evidence model requires the nested
        timeframe dict's keyset to match exactly."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-timeframe-extra-key")
            row = conn.execute(
                "SELECT payload_json FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            ).fetchone()
            payload = json.loads(row["payload_json"])
            payload["timeframe"]["extra"] = "ignored"
            new_payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
            new_payload_hash = hashlib.sha256(new_payload_json.encode("utf-8")).hexdigest()
            conn.execute(
                "UPDATE trigger_signal_envelopes SET payload_json = ?, payload_hash = ? "
                "WHERE trigger_key = ?",
                (new_payload_json, new_payload_hash, evidence["exit_trigger_key"]),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_duplicate_json_key_in_payload_raises(self, tmp_path):
        """Independent-reviewer follow-up: a genuine closure's
        `payload_json` rewritten with a duplicate top-level JSON key
        (syntactically valid JSON; Python's own default `json.loads`
        silently keeps the last occurrence, so a naive parse never
        notices) must never be silently accepted. `SignalEnvelopeAdapter`
        parses with an `object_pairs_hook` that explicitly rejects any
        duplicate key."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-duplicate-json-key")
            row = conn.execute(
                "SELECT payload_json FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            ).fetchone()
            canonical_payload_json = row["payload_json"]
            assert canonical_payload_json.startswith('{"action":')
            # Duplicates the already-first-sorted "action" key -- valid
            # JSON syntax, and a plain `json.loads` silently resolves it to
            # the same (last-wins) value, so this is only distinguishable
            # from the genuine canonical payload by rejecting the
            # duplicate key outright.
            duplicated_payload_json = '{"action":"exit_long",' + canonical_payload_json[1:]
            assert json.loads(duplicated_payload_json) == json.loads(canonical_payload_json)
            duplicated_payload_hash = hashlib.sha256(
                duplicated_payload_json.encode("utf-8")
            ).hexdigest()
            conn.execute(
                "UPDATE trigger_signal_envelopes SET payload_json = ?, payload_hash = ? "
                "WHERE trigger_key = ?",
                (duplicated_payload_json, duplicated_payload_hash, evidence["exit_trigger_key"]),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_economic_expiry_not_after_decision_time_raises(self, tmp_path):
        """Important 5: economic_expiry_at must be strictly after
        decision_time -- an already-expired (or exactly-equal) envelope
        must never be accepted as authority for a genuine closure. Now
        raised by `SignalEnvelopeAdapter.get_for_trigger`'s own evidence
        model, translated to `ProtectiveExitHandoffIntegrityError`."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-expiry-not-after")
            conn.execute(
                "UPDATE trigger_signal_envelopes SET economic_expiry_at = decision_time "
                "WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_unresolvable_policy_hash_raises(self, tmp_path):
        """Important 5: policy_hash must reference a genuine
        risk_policy_snapshots row -- a dangling/fabricated hash must never
        be accepted."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-dangling-policy-hash")
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute(
                "UPDATE trigger_signal_envelopes SET policy_hash = 'dangling-policy-hash' "
                "WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            )
            conn.execute("PRAGMA foreign_keys = ON")
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # Task 9 remediation: full Phase7B strategy-signal trigger/envelope/
    # policy authority, closing the remaining partial-verifier gaps --
    # every corruption below must raise typed, never return None.
    # -----------------------------------------------------------------

    def test_envelope_and_payload_schema_version_999_raises(self, tmp_path):
        """A forged schema_version=999 -- written identically to both
        trigger_signal_envelopes.schema_version and the payload's own
        embedded schema_version, with payload_hash recomputed to match --
        must never be accepted merely because the two columns agree with
        each other. This codebase only ever writes/accepts the real
        envelope schema (the runtime int 1, `_ENVELOPE_SCHEMA_VERSION` in
        phase7b_signal_intake_store)."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-schema-999")
            row = conn.execute(
                "SELECT payload_json FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            ).fetchone()
            payload = json.loads(row["payload_json"])
            payload["schema_version"] = 999
            new_payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
            new_payload_hash = hashlib.sha256(new_payload_json.encode("utf-8")).hexdigest()
            conn.execute(
                "UPDATE trigger_signal_envelopes SET schema_version = 999, payload_json = ?, "
                "payload_hash = ? WHERE trigger_key = ?",
                (new_payload_json, new_payload_hash, evidence["exit_trigger_key"]),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_envelope_recorded_at_garbage_raises(self, tmp_path):
        """trigger_signal_envelopes.recorded_at must be a canonical,
        parseable, timezone-aware UTC timestamp -- a noncanonical 'garbage'
        value must never be silently trusted once a unique closure
        candidate has been identity-bound."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-recorded-at-garbage")
            conn.execute(
                "UPDATE trigger_signal_envelopes SET recorded_at = 'garbage' "
                "WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_trigger_source_signal_key_set_raises(self, tmp_path):
        """triggers.source_signal_key must be NULL for a strategy_signal
        trigger -- mirrors phase7b_signal_intake_store's own _create (always
        inserts NULL) and _verify_replay (always requires NULL) contract.
        A non-NULL 'unrelated' value must never be silently accepted. This
        check now lives inside the delegated `SignalEnvelopeAdapter` (the
        store no longer inspects `triggers.source_signal_key` itself), so
        the adapter's own `SignalEnvelopeAdapterIntegrityError` surfaces
        here as `ProtectiveExitHandoffIntegrityError`, not a relationship
        mismatch."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-source-signal-key")
            conn.execute(
                "UPDATE triggers SET source_signal_key = 'unrelated' WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_policy_snapshot_content_corrupted_with_unchanged_hash_raises(self, tmp_path):
        """A persisted risk_policy_snapshots row whose canonical_policy_json
        was corrupted to '{}' while its own policy_hash column was left
        unchanged -- the exact shape a bare 'does a row exist at this hash'
        existence check could never catch -- must never be accepted.
        RiskPolicyAdapter/verify_persisted_policy recompute the hash from
        the row's own persisted content and require it to match."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-policy-content-corrupted")
            policy_hash_row = conn.execute(
                "SELECT policy_hash FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (evidence["exit_trigger_key"],),
            ).fetchone()
            conn.execute(
                "UPDATE risk_policy_snapshots SET canonical_policy_json = '{}' "
                "WHERE policy_hash = ?",
                (policy_hash_row["policy_hash"],),
            )
            conn.commit()
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# Phase 9 Packet B remediation: has_entry_never_admitted_for_exit -- the one
# other sanctioned zero-candidate profile. Among every strategy-signal
# trigger sharing this EXIT_LONG's exact strategy/symbol/timeframe with a
# strictly earlier decision_time, the single latest one must be an
# ENTER_LONG whose own persisted admission_verdicts row is fully
# authenticated REJECTED with zero downstream state. Every fixture below is
# genuinely canonical (trigger_key/payload_json/payload_hash/verdict_id all
# reproduce their own real production identity) so SignalEnvelopeAdapter and
# every other production authority this method now delegates to accepts it.
# ---------------------------------------------------------------------------


def _seed_signal_trigger(
    conn,
    *,
    suffix: str,
    strategy_id: str = "spy_mean_reversion",
    symbol: str = "SPY",
    action: str,
    decision_time_iso: str,
    timeframe_text: str = "15minute:calendar",
) -> str:
    """Seeds one genuinely canonical `triggers`/`trigger_signal_envelopes`
    row -- trigger_key, payload_json, and payload_hash all reproduce their
    own real production identity, so `SignalEnvelopeAdapter` accepts it. No
    entry order, reservation, or position episode of any kind -- models a
    bare dispatched signal only."""
    decision_time = datetime.fromisoformat(decision_time_iso)
    trigger_key = build_trigger_key_for_signal(strategy_id, symbol, action, decision_time)
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'strategy_signal', ?)",
        (f"trg-id-{trigger_key}", trigger_key, decision_time_iso),
    )
    conn.execute(
        "INSERT INTO risk_policy_snapshots (policy_hash, schema_version, "
        "canonical_policy_json, evaluator_version, first_recorded_at) "
        "SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS "
        "(SELECT 1 FROM risk_policy_snapshots WHERE policy_hash = ?)",
        (
            _BASELINE_CANONICAL_POLICY.policy_hash,
            _BASELINE_CANONICAL_POLICY.schema_version,
            _BASELINE_CANONICAL_POLICY.canonical_policy_json,
            1,
            decision_time_iso,
            _BASELINE_CANONICAL_POLICY.policy_hash,
        ),
    )
    timeframe_match = re.fullmatch(r"(\d+)([a-z]+):([a-z_]+)", timeframe_text)
    if timeframe_match is None:
        raise ValueError(f"malformed timeframe_text {timeframe_text!r}")
    amount_text, unit_text, anchor_text = timeframe_match.groups()
    payload_obj = {
        "schema_version": 1,
        "strategy_id": strategy_id,
        "symbol": symbol,
        "timeframe": {"amount": int(amount_text), "unit": unit_text, "anchor": anchor_text},
        "action": action,
        "decision_time": decision_time.isoformat(),
        "reason": f"seed-{suffix}",
    }
    payload_json = json.dumps(payload_obj, sort_keys=True, separators=(",", ":"))
    payload_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
    source_bar_identity = "bar-" + hashlib.sha256(f"seed-bar-{trigger_key}".encode()).hexdigest()
    conn.execute(
        "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
        "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
        "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
        "VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            trigger_key,
            strategy_id,
            symbol,
            action,
            decision_time_iso,
            timeframe_text,
            source_bar_identity,
            payload_json,
            payload_hash,
            _BASELINE_CANONICAL_POLICY.policy_hash,
            ECONOMIC_EXPIRY_ISO,
            decision_time_iso,
        ),
    )
    conn.commit()
    return trigger_key


_UNSET_FINALIZATION_DETAIL_JSON = object()
_UNSET_EXTERNAL_EVIDENCE_HASH = object()
_UNSET_FINALIZED_AT_US = object()
_UNSET_EVIDENCE_COMPLETED_AT_US = object()


def _seed_admission_verdict(
    conn,
    *,
    trigger_key: str,
    strategy_id: str,
    symbol: str,
    outcome: str,
    evaluated_at_iso: str,
    rejection_reason: str | None = "account_exclusivity_violation",
    advance_attempt_to_committed: bool = True,
    attempt_outcome: str = "FINAL_POLICY_REJECTED",
    verdict_id: str | None = None,
    guard_findings: list[dict] | None = None,
    canonical_json: str | None = None,
    verdict_hash: str | None = None,
    policy_hash: str | None = None,
    candidate_symbol: str | None = None,
    finalization_detail_json: object = _UNSET_FINALIZATION_DETAIL_JSON,
    external_evidence_hash: object = _UNSET_EXTERNAL_EVIDENCE_HASH,
    finalized_at_us: object = _UNSET_FINALIZED_AT_US,
    evidence_schema_version: int = 1,
    broker_evidence_json: str | None = None,
    market_context_json: str | None = None,
    nested_order_evidence_json: str | None = None,
    protection_request_plan_json: str | None = None,
    protection_request_plan_hash: str | None = None,
    error_detail_json: str | None = None,
    evidence_completed_at_us: object = _UNSET_EVIDENCE_COMPLETED_AT_US,
    attempt_failure_reason: str | None = None,
    observed_terminal_evaluation_id: str | None = None,
    provenance_verified: int | None = None,
) -> None:
    """Schema-valid `admission_verdicts` row (plus its required
    `risk_evaluation_attempts`/`risk_evaluation_evidence` rows) for
    `trigger_key`. Every keyword defaults to the exact genuinely-canonical
    shape the real `RiskContextService` itself would have produced --
    Phase 9 Packet B remediation (Critical): a real 2-entry guard_findings
    sequence (`broker_snapshot_authority` passed, then `account_exclusivity`
    failed -- the only guard sequence prefix representable without also
    fabricating ATR/capital-control evidence), canonical_json that is the
    exact recomputation of every one of this row's own other duplicated
    columns (never a self-hashed-but-incomplete stand-in), a deterministic
    verdict_id, and a genuinely finalized attempt: real finalized_at, a
    canonical finalization_detail_json binding this exact evaluated_at, and
    a `risk_evaluation_evidence` row whose own external_evidence_hash/
    policy_hash bind exactly to this verdict -- exactly what
    `has_entry_never_admitted_for_exit` now authenticates through
    `reconstruct_and_authenticate_admission_verdict_row` and its own
    attempt/evidence binding checks, and what the real `RiskContextService`
    authority independently accepts too (see
    `test_valid_rejected_entry_verdict_is_accepted_by_both_authorities`).
    Every keyword can be overridden independently so a negative test can
    forge exactly one dimension at a time and prove each check fails
    closed on its own. Only `outcome='REJECTED'` is representable this way
    (the DB's own CHECK constraint requires a REJECTED verdict's
    entry_reservation_id/contingent_authorization_id to be NULL, which
    never needs a real, FK-satisfying reservation row)."""
    assert outcome == "REJECTED", "use a real gateway admission for a non-REJECTED verdict"
    attempt_id = f"attempt-{trigger_key}"
    evaluated_at_us = _epoch_us(datetime.fromisoformat(evaluated_at_iso))
    # risk_evaluation_attempts is append-only with an enforced state
    # machine (CLAIMED -> EXTERNAL_EVIDENCE_COMPLETE -> COMMITTED): must be
    # inserted CLAIMED, then advanced through each legal transition in turn.
    conn.execute(
        "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, attempt_number, "
        "ownership_token, state, claimed_at, lease_expires_at, counts_toward_evidence_limit) "
        "VALUES (?, ?, 1, 'owner', 'CLAIMED', ?, ?, 0)",
        (attempt_id, trigger_key, evaluated_at_us, evaluated_at_us + 60_000_000),
    )

    resolved_verdict_id = (
        build_admission_verdict_id(trigger_key) if verdict_id is None else verdict_id
    )
    resolved_policy_hash = (
        _BASELINE_CANONICAL_POLICY.policy_hash if policy_hash is None else policy_hash
    )
    # risk_evaluation_evidence.policy_hash carries a real FOREIGN KEY to
    # risk_policy_snapshots(policy_hash) -- a forged `policy_hash` override
    # (e.g. test_policy_hash_mismatch_raises) still needs a real snapshot
    # row to reference so the evidence row itself can exist and genuinely
    # bind to this verdict; only RiskPolicyAdapter's own lookup of the
    # *trigger's* persisted policy_hash (never this ad hoc snapshot) is
    # what the mismatch test is actually proving.
    conn.execute(
        "INSERT INTO risk_policy_snapshots (policy_hash, schema_version, "
        "canonical_policy_json, evaluator_version, first_recorded_at) "
        "SELECT ?, 1, '{}', 1, ? WHERE NOT EXISTS "
        "(SELECT 1 FROM risk_policy_snapshots WHERE policy_hash = ?)",
        (resolved_policy_hash, evaluated_at_iso, resolved_policy_hash),
    )
    resolved_candidate_symbol = symbol if candidate_symbol is None else candidate_symbol
    resolved_guard_findings = (
        [
            {"guard": "broker_snapshot_authority", "passed": True, "detail": "ok"},
            {"guard": "account_exclusivity", "passed": False, "detail": rejection_reason},
        ]
        if guard_findings is None
        else guard_findings
    )
    guard_findings_json = json.dumps(resolved_guard_findings, sort_keys=True, separators=(",", ":"))

    if canonical_json is None:
        payload = {
            "trigger_key": trigger_key,
            "policy_hash": resolved_policy_hash,
            "policy_schema_version": 1,
            "evaluator_version": 1,
            "account_snapshot_identity": "acct-snap",
            "exposure_ledger_snapshot_identity": "ledger-snap",
            "market_context_bar_identity": "bar-snap",
            "candidate_symbol": resolved_candidate_symbol,
            "candidate_quantity_scaled": 100,
            "candidate_notional_scaled": 10000,
            "candidate_risk_amount_scaled": 100,
            "quantity_scale": 2,
            "price_scale": 2,
            "money_scale": 2,
            "guard_findings": resolved_guard_findings,
            "outcome": outcome,
            "rejection_reason": rejection_reason,
            "entry_reservation_id": None,
            "contingent_authorization_id": None,
            "control_epoch_id": None,
            "liquidation_batch_id": None,
            "atr_evidence_identity": None,
            "atr_evidence_acquired_at": None,
            "atr_stable_evidence_identity": None,
            "evaluated_at": evaluated_at_iso,
        }
        resolved_canonical_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    else:
        resolved_canonical_json = canonical_json
    resolved_verdict_hash = (
        hashlib.sha256(resolved_canonical_json.encode("utf-8")).hexdigest()
        if verdict_hash is None
        else verdict_hash
    )
    resolved_external_evidence_hash = (
        resolved_verdict_hash
        if external_evidence_hash is _UNSET_EXTERNAL_EVIDENCE_HASH
        else external_evidence_hash
    )
    resolved_finalization_detail_json = (
        json.dumps({"evaluated_at": evaluated_at_iso}, sort_keys=True, separators=(",", ":"))
        if finalization_detail_json is _UNSET_FINALIZATION_DETAIL_JSON
        else finalization_detail_json
    )
    resolved_finalized_at_us = (
        evaluated_at_us if finalized_at_us is _UNSET_FINALIZED_AT_US else finalized_at_us
    )
    resolved_evidence_completed_at_us = (
        evaluated_at_us
        if evidence_completed_at_us is _UNSET_EVIDENCE_COMPLETED_AT_US
        else evidence_completed_at_us
    )

    conn.execute(
        "INSERT INTO risk_evaluation_evidence (attempt_id, evidence_schema_version, "
        "acquisition_result, broker_evidence_json, market_context_json, "
        "nested_order_evidence_json, protection_request_plan_json, "
        "protection_request_plan_hash, error_detail_json, retrieval_started_at, "
        "retrieval_completed_at, external_evidence_hash, policy_hash, evidence_completed_at) "
        "VALUES (?, ?, 'SUCCESS', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            attempt_id,
            evidence_schema_version,
            broker_evidence_json,
            market_context_json,
            nested_order_evidence_json,
            protection_request_plan_json,
            protection_request_plan_hash,
            error_detail_json,
            evaluated_at_us,
            evaluated_at_us,
            resolved_external_evidence_hash,
            resolved_policy_hash,
            resolved_evidence_completed_at_us,
        ),
    )
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state = 'EXTERNAL_EVIDENCE_COMPLETE', "
        "acquisition_result = 'SUCCESS', counts_toward_evidence_limit = 1 WHERE attempt_id = ?",
        (attempt_id,),
    )
    if advance_attempt_to_committed:
        conn.execute(
            "UPDATE risk_evaluation_attempts SET state = 'COMMITTED', finalized_at = ?, "
            "outcome = ?, finalization_detail_json = ?, failure_reason = ?, "
            "observed_terminal_evaluation_id = ?, provenance_verified = ? WHERE attempt_id = ?",
            (
                resolved_finalized_at_us,
                attempt_outcome,
                resolved_finalization_detail_json,
                attempt_failure_reason,
                observed_terminal_evaluation_id,
                provenance_verified,
                attempt_id,
            ),
        )

    conn.execute(
        "INSERT INTO admission_verdicts (verdict_id, trigger_key, attempt_id, policy_hash, "
        "policy_schema_version, evaluator_version, account_snapshot_identity, "
        "exposure_ledger_snapshot_identity, market_context_bar_identity, candidate_symbol, "
        "candidate_quantity_scaled, candidate_notional_scaled, candidate_risk_amount_scaled, "
        "quantity_scale, price_scale, money_scale, guard_findings_json, outcome, "
        "rejection_reason, canonical_json, verdict_hash, evaluated_at) "
        "VALUES (?, ?, ?, ?, 1, 1, 'acct-snap', 'ledger-snap', 'bar-snap', ?, 100, 10000, 100, "
        "2, 2, 2, ?, 'REJECTED', ?, ?, ?, ?)",
        (
            resolved_verdict_id,
            trigger_key,
            attempt_id,
            resolved_policy_hash,
            resolved_candidate_symbol,
            guard_findings_json,
            rejection_reason,
            resolved_canonical_json,
            resolved_verdict_hash,
            evaluated_at_iso,
        ),
    )
    conn.commit()


def _seed_stray_entry_reservation(
    conn, *, trigger_key: str, strategy_id: str, symbol: str, created_at_iso: str
) -> None:
    """A minimal, schema-valid `RESERVED` `entry_reservations` row for
    `trigger_key` -- models tampering/corruption where a REJECTED
    `admission_verdicts` row's own claim of "zero downstream reservation
    state" is contradicted by a durable reservation existing anyway."""
    conn.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
        "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
        "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, created_at, expires_at) "
        "VALUES (?, ?, ?, ?, 2, 2, 2, 100, 100, 2500, 250000, 20000, 'RESERVED', ?, ?)",
        (
            f"stray-reservation-{trigger_key}",
            trigger_key,
            strategy_id,
            symbol,
            created_at_iso,
            ECONOMIC_EXPIRY_ISO,
        ),
    )
    conn.commit()


def _seed_open_episode(conn, *, strategy_id: str, symbol: str, opened_at_iso: str) -> None:
    """A minimal, schema-valid OPEN `position_episodes` row -- models a
    genuinely live position for this exact strategy/symbol that must
    never coexist with an ENTRY_NEVER_ADMITTED soft reject."""
    conn.execute(
        "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, opened_at, "
        "state, quantity_scale) VALUES (?, ?, ?, ?, 'OPEN', 0)",
        (
            f"open-episode-{strategy_id}-{symbol}-{opened_at_iso}",
            symbol,
            strategy_id,
            opened_at_iso,
        ),
    )
    conn.commit()


def _seed_open_episode_for_symbol(
    conn, *, position_episode_id: str, strategy_id: str, symbol: str, opened_at_iso: str
) -> None:
    """Like `_seed_open_episode` but with a caller-chosen `position_episode_id`
    so a test can seed more than one OPEN episode for the same symbol across
    distinct strategies without a primary-key collision."""
    conn.execute(
        "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, opened_at, "
        "state, quantity_scale) VALUES (?, ?, ?, ?, 'OPEN', 0)",
        (position_episode_id, symbol, strategy_id, opened_at_iso),
    )
    conn.commit()


def _seed_live_local_order(
    conn,
    *,
    client_order_id: str,
    strategy_id: str,
    symbol: str,
    created_at_iso: str,
    status: str = "submitted",
) -> None:
    """A minimal, schema-valid non-terminal `orders` row for `symbol` under
    `strategy_id` -- models a live local order for a *different* strategy
    than the one whose ENTER_LONG is being authenticated as never-admitted,
    proving broker exposure is net by symbol regardless of strategy."""
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, "
        "quantity, order_type, time_in_force, status, filled_quantity, created_at) "
        "VALUES (?, ?, ?, ?, 'buy', 10, 'limit', 'day', ?, 0.0, ?)",
        (
            client_order_id,
            f"live-local-order|{client_order_id}",
            strategy_id,
            symbol,
            status,
            created_at_iso,
        ),
    )
    conn.commit()


def _seed_orphan_fill(conn, *, client_order_id: str, symbol: str, filled_at_iso: str) -> None:
    """A `fills` row at `client_order_id` with no matching durable `orders`
    row -- `fills.client_order_id` carries no FOREIGN KEY to `orders`
    (execution/journal.py's own schema), so this is a genuinely
    representable corruption/tampering profile, not merely hypothetical."""
    conn.execute(
        "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
        "filled_at) VALUES (?, ?, ?, 'buy', 10, 25.0, ?)",
        (f"orphan-fill-{client_order_id}", client_order_id, symbol, filled_at_iso),
    )
    conn.commit()


def _seed_stray_order_at_client_order_id(
    conn, *, client_order_id: str, strategy_id: str, symbol: str, created_at_iso: str
) -> None:
    """An `orders` row whose `client_order_id` is the exact deterministic
    identity `generate_client_order_id` would derive for the candidate
    entry, but whose `canonical_identity` column has been tampered to a
    different string -- proves the store authenticates by the same
    deterministic `client_order_id` a real OTO parent/child or fill would
    key against, never merely `canonical_identity` string-matching alone."""
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, "
        "quantity, order_type, time_in_force, status, filled_quantity, created_at) "
        "VALUES (?, 'tampered-canonical-identity', ?, ?, 'buy', 10, 'limit', 'day', "
        "'filled', 10.0, ?)",
        (client_order_id, strategy_id, symbol, created_at_iso),
    )
    conn.commit()


def _seed_stray_contingent_protective_authorization(
    conn, *, entry_reservation_id: str, strategy_id: str, symbol: str, created_at_iso: str
) -> None:
    """A `contingent_protective_authorizations` row at the exact deterministic
    `entry_reservation_id` `build_entry_reservation_id` would derive for the
    candidate entry, with no matching durable `entry_reservations` row --
    only representable with `PRAGMA foreign_keys=OFF` (production always runs
    with it ON), modeling corruption/backup-restore/migration-bug profiles
    the store's own defense-in-depth check must still catch."""
    original_foreign_keys = conn.execute("PRAGMA foreign_keys").fetchone()[0]
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.execute(
            "INSERT INTO contingent_protective_authorizations (contingent_authorization_id, "
            "entry_reservation_id, symbol, strategy_id, quantity_scale, authorized_quantity, "
            "state, created_at, updated_at) VALUES (?, ?, ?, ?, 0, 10, 'CLAIMED', ?, ?)",
            (
                f"stray-cpa-{entry_reservation_id}",
                entry_reservation_id,
                symbol,
                strategy_id,
                created_at_iso,
                created_at_iso,
            ),
        )
        conn.commit()
    finally:
        conn.execute(f"PRAGMA foreign_keys = {'ON' if original_foreign_keys else 'OFF'}")


def _seed_stray_oto_expected_child(
    conn, *, parent_client_order_id: str, symbol: str, created_at_iso: str
) -> None:
    """An `oto_expected_children` row at the exact deterministic
    `parent_client_order_id` `generate_client_order_id` would derive for the
    candidate entry, with no matching durable `orders` row -- only
    representable with `PRAGMA foreign_keys=OFF` (see
    `_seed_stray_contingent_protective_authorization`)."""
    original_foreign_keys = conn.execute("PRAGMA foreign_keys").fetchone()[0]
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.execute(
            "INSERT INTO oto_expected_children (expected_child_spec_id, "
            "parent_client_order_id, contingent_authorization_id, symbol, side, "
            "max_quantity, quantity_scale, stop_price, price_scale, order_type, "
            "time_in_force, created_at) "
            "VALUES (?, ?, ?, ?, 'sell', 10, 0, 2000, 2, 'stop', 'day', ?)",
            (
                f"stray-oec-{parent_client_order_id}",
                parent_client_order_id,
                f"stray-cpa-for-{parent_client_order_id}",
                symbol,
                created_at_iso,
            ),
        )
        conn.commit()
    finally:
        conn.execute(f"PRAGMA foreign_keys = {'ON' if original_foreign_keys else 'OFF'}")


def _seed_stray_oto_child(conn, *, parent_client_order_id: str, created_at_iso: str) -> None:
    """An `oto_children` row at the exact deterministic
    `expected_child_spec_id` (`build_expected_child_spec_id(parent_client_
    order_id, 'stop_child')`) for the candidate entry, with no matching
    `oto_expected_children`/`orders` row -- `oto_children` is a distinct
    table from `oto_expected_children` (T2b's own resolution evidence, not
    T2a's specification), only representable via a `PRAGMA foreign_keys=OFF`
    corruption/restore profile (see
    `_seed_stray_contingent_protective_authorization`)."""
    expected_child_spec_id = build_expected_child_spec_id(parent_client_order_id, "stop_child")
    original_foreign_keys = conn.execute("PRAGMA foreign_keys").fetchone()[0]
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.execute(
            "INSERT INTO oto_children (expected_child_spec_id, child_client_order_id, "
            "resolved_at) VALUES (?, ?, ?)",
            (
                expected_child_spec_id,
                f"stray-oto-child-{parent_client_order_id}",
                created_at_iso,
            ),
        )
        conn.commit()
    finally:
        conn.execute(f"PRAGMA foreign_keys = {'ON' if original_foreign_keys else 'OFF'}")


def _seed_stray_execution_plan(conn, *, trigger_key: str, created_at_iso: str) -> None:
    """An `execution_plans` row at `trigger_key` -- `execution_plans.
    trigger_key` carries no dependency on `entry_reservations` existing, so
    this is representable without any FK bypass."""
    conn.execute(
        "INSERT INTO execution_plans (plan_id, trigger_key, created_at, state) "
        "VALUES (?, ?, ?, 'ACTIVE')",
        (f"stray-plan-{trigger_key}", trigger_key, created_at_iso),
    )
    conn.commit()


def _seed_contradicting_risk_decision(conn, *, trigger_key: str, updated_at_iso: str) -> None:
    """A `risk_decisions` row at `trigger_key` claiming `ADMITTED` with a
    live `reservation_id` -- `risk_decisions.reservation_id` is deliberately
    not a FOREIGN KEY (schema.py's own documented omission), so this
    directly contradicts a REJECTED `admission_verdicts` row without any FK
    bypass."""
    conn.execute(
        "INSERT INTO risk_decisions (trigger_key, state, latest_evaluation_id, "
        "reservation_id, reservation_kind, updated_at) "
        "VALUES (?, 'ADMITTED', ?, ?, 'entry', ?)",
        (trigger_key, f"eval-{trigger_key}", f"phantom-reservation-{trigger_key}", updated_at_iso),
    )
    conn.commit()


class TestFindProtectiveFillClosedEpisodeCompanionLinkageTampering:
    """Independent-review remediation (unresolved concern #2, fourth pass):
    direct store-level proof that `_verify_protective_fill_closure_graph_
    authority`'s companion re-authentication (CPA/OEC/v6/OTO-child) is
    actually load-bearing rather than merely joined and ignored. Each test
    starts from one genuine `_seed_and_close_via_ingest` closure -- never a
    hand-rolled approximation -- and tampers exactly one already-linked
    companion row's own content in place via `_mutate_immutable_field`, so
    the forged row stays fully self-consistent (every foreign key still
    resolves, every join still matches) and only a real semantic/economic
    disagreement -- never a broken hash or a missing row -- is what fails
    the graph closed."""

    def test_companion_cpa_activated_quantity_tampering_fails_closed(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-cpa-tamper")
            _mutate_immutable_field(
                conn,
                table="contingent_protective_authorizations",
                set_clause="activated_quantity = activated_quantity - 1",
                where_clause="contingent_authorization_id = ?",
                params=(evidence["contingent_authorization_id"],),
                bypass_check_constraints=True,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_companion_oec_time_in_force_tampering_fails_closed(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-oec-tamper")
            _mutate_immutable_field(
                conn,
                table="oto_expected_children",
                set_clause="time_in_force = 'gtc'",
                where_clause="expected_child_spec_id = ?",
                params=("oec-ffc-oec-tamper",),
                bypass_check_constraints=True,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_companion_v6_protective_order_type_tampering_fails_closed(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-v6-tamper")
            _mutate_immutable_field(
                conn,
                table="oto_expected_child_protective_limits",
                set_clause="protective_order_type = 'stop_limit'",
                where_clause="expected_child_spec_id = ?",
                params=("oec-ffc-v6-tamper",),
                bypass_check_constraints=True,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()

    def test_companion_oto_child_reconciliation_evidence_tampering_fails_closed(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-oto-tamper")
            _mutate_immutable_field(
                conn,
                table="oto_children",
                set_clause="reconciliation_evidence_json = ''",
                where_clause="expected_child_spec_id = ?",
                params=("oec-ffc-oto-tamper",),
                bypass_check_constraints=True,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )
        finally:
            conn.close()


class TestVerifyProtectiveFillClosureGraphAuthorityReceipt:
    """Independent-review remediation (Finding 1, fourth pass):
    `_verify_protective_fill_closure_graph_authority` is the one shared
    authority `find_protective_fill_closed_episode` *and*
    `tradebot.backtest.runner._authenticate_origin_closure_graph` (the
    stale-protective-fill exception path) both depend on -- but only
    `find_protective_fill_closed_episode`'s own caller-side pre-check
    (its own `newly_applied_fill_ids` membership scan, run *before* this
    function is ever reached) previously defended against an unreceipted
    closing fill; a caller that reaches this function directly, exactly
    like the runner's own exception path does, got no such protection.
    Every target-order closing fill must instead carry its own genuine,
    globally unique newly-applied `execution_batches` receipt
    (`execution_lifecycle_store.find_unique_application_receipt`), proven
    by this function itself, so every caller gets full coverage with no
    separate pre-check required."""

    def test_direct_call_rejects_closing_fill_with_no_genuine_receipt(self, tmp_path):
        from tradebot.execution.admission.protective_exit_handoff_store import (
            _verify_protective_fill_closure_graph_authority,
        )

        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="vpfcga-receipt-tamper")
            target = evidence["target_client_order_id"]
            genuine_fill_id = f"fill-protective-{target}"
            row = conn.execute(
                "SELECT quantity, price, filled_at FROM fills WHERE fill_id = ?",
                (genuine_fill_id,),
            ).fetchone()
            # The order's own filled_quantity/filled_avg_price stay exactly
            # as genuinely ingested -- only the underlying fill row's own
            # identity is swapped for one no `execution_batches` row has
            # ever accepted or newly-applied, so aggregate economics and
            # chronology both still agree while the receipt itself is fake.
            conn.execute("DELETE FROM fills WHERE fill_id = ?", (genuine_fill_id,))
            conn.execute(
                "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
                "filled_at) VALUES (?, ?, ?, 'sell', ?, ?, ?)",
                (
                    f"fill-unreceipted-{target}",
                    target,
                    evidence["symbol"],
                    row["quantity"],
                    row["price"],
                    row["filled_at"],
                ),
            )
            conn.commit()
            decision_time = datetime.fromisoformat(DECISION_TIME_ISO)

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                _verify_protective_fill_closure_graph_authority(
                    conn,
                    trigger_key=evidence["exit_trigger_key"],
                    strategy_id=evidence["strategy_id"],
                    symbol=evidence["symbol"],
                    quantity_scale=evidence["quantity_scale"],
                    price_scale=evidence["price_scale"],
                    episode_id=evidence["position_episode_id"],
                    close_reservation_id=evidence["protective_close_reservation_id"],
                    protective_stop_id=evidence["protective_stop_id"],
                    target_client_order_id=target,
                    granted_quantity=evidence["quantity"],
                    decision_time=decision_time,
                    closed_at=bar.end,
                )
        finally:
            conn.close()

    def test_direct_call_accepts_genuinely_receipted_closing_fill(self, tmp_path):
        """Control: the identical genuine closure, untampered, must still
        pass this same direct call -- proving the receipt check above is
        actually load-bearing rather than an unconditional rejection."""
        from tradebot.execution.admission.protective_exit_handoff_store import (
            _verify_protective_fill_closure_graph_authority,
        )

        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="vpfcga-receipt-genuine")
            decision_time = datetime.fromisoformat(DECISION_TIME_ISO)

            _verify_protective_fill_closure_graph_authority(
                conn,
                trigger_key=evidence["exit_trigger_key"],
                strategy_id=evidence["strategy_id"],
                symbol=evidence["symbol"],
                quantity_scale=evidence["quantity_scale"],
                price_scale=evidence["price_scale"],
                episode_id=evidence["position_episode_id"],
                close_reservation_id=evidence["protective_close_reservation_id"],
                protective_stop_id=evidence["protective_stop_id"],
                target_client_order_id=evidence["target_client_order_id"],
                granted_quantity=evidence["quantity"],
                decision_time=decision_time,
                closed_at=bar.end,
            )
        finally:
            conn.close()

    def test_direct_call_rejects_split_application_batch_and_closure_batch_forgery(self, tmp_path):
        """Independent-review remediation (Finding 4, central authority
        cohesion): moves the identical split-batch invariant `_verify_
        terminal_graph_authority` already proves for a replacement fill
        into this centralized, non-mutating authority itself. `find_
        protective_fill_closed_episode`'s own discovery query separately
        binds its own candidate batch to both `accepted_order_ids`/
        `closed_episode_ids` via its own SQL JOIN, but a caller reaching
        this function directly -- exactly like `tradebot.backtest.runner.
        _authenticate_origin_closure_graph`'s stale-protective-fill
        exception path does -- got no equivalent protection before this
        fix: a target order that genuinely fills across two real, distinct
        `execution_batches` -- an initial partial fill (batch A, never
        itself closing the episode) followed by the completing fill
        (batch B, which does close the episode) -- must still fail closed,
        because fill A's own genuinely-unique application receipt is never
        bound to a batch that closed this episode."""
        from tradebot.execution.admission.protective_exit_handoff_store import (
            _verify_protective_fill_closure_graph_authority,
        )

        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="vpfcga-split-batch-forgery")
            entry_decision_time = datetime.fromisoformat(DECISION_TIME_ISO)
            half_quantity = evidence["quantity_units"] / 2
            price = evidence["stop_price_scaled"] / (10 ** evidence["price_scale"])
            limit_price = (
                None
                if evidence["limit_price_scaled"] is None
                else evidence["limit_price_scaled"] / (10 ** evidence["price_scale"])
            )

            first_fill_at = entry_decision_time + timedelta(minutes=5)
            partial_order = Order(
                client_order_id=evidence["target_client_order_id"],
                symbol=evidence["symbol"],
                side=OrderSide.SELL,
                quantity=evidence["quantity_units"],
                order_type=OrderType(evidence["target_order_type"]),
                time_in_force=TimeInForce(evidence["target_time_in_force"]),
                status=OrderStatus.PARTIALLY_FILLED,
                stop_price=evidence["stop_price_scaled"] / (10 ** evidence["price_scale"]),
                limit_price=limit_price,
                broker_order_id=evidence["target_broker_order_id"],
                filled_quantity=half_quantity,
                filled_avg_price=price,
                submitted_at=entry_decision_time,
                updated_at=first_fill_at,
            )
            first_fill = Fill(
                fill_id=f"fill-a-{evidence['target_client_order_id']}",
                client_order_id=evidence["target_client_order_id"],
                symbol=evidence["symbol"],
                side=OrderSide.SELL,
                quantity=half_quantity,
                price=price,
                filled_at=first_fill_at,
            )
            # Batch A: genuine, uniquely-receipted partial fill -- never
            # itself closes the episode.
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(partial_order,),
                fills=(first_fill,),
                event_at=first_fill_at,
                protection_expires_at=first_fill_at + timedelta(days=1),
            )

            second_fill_at = first_fill_at + timedelta(minutes=5)
            completing_order = partial_order.model_copy(
                update={
                    "status": OrderStatus.FILLED,
                    "filled_quantity": evidence["quantity_units"],
                    "updated_at": second_fill_at,
                }
            )
            second_fill = Fill(
                fill_id=f"fill-b-{evidence['target_client_order_id']}",
                client_order_id=evidence["target_client_order_id"],
                symbol=evidence["symbol"],
                side=OrderSide.SELL,
                quantity=half_quantity,
                price=price,
                filled_at=second_fill_at,
            )
            # Batch B: the completing fill, which genuinely closes the
            # episode -- this is the one batch the raw-SQL accepted_
            # order_ids/closed_episode_ids EXISTS query itself finds.
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(completing_order,),
                fills=(second_fill,),
                event_at=second_fill_at,
                protection_expires_at=second_fill_at + timedelta(days=1),
            )

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                _verify_protective_fill_closure_graph_authority(
                    conn,
                    trigger_key=evidence["exit_trigger_key"],
                    strategy_id=evidence["strategy_id"],
                    symbol=evidence["symbol"],
                    quantity_scale=evidence["quantity_scale"],
                    price_scale=evidence["price_scale"],
                    episode_id=evidence["position_episode_id"],
                    close_reservation_id=evidence["protective_close_reservation_id"],
                    protective_stop_id=evidence["protective_stop_id"],
                    target_client_order_id=evidence["target_client_order_id"],
                    granted_quantity=evidence["quantity"],
                    decision_time=second_fill_at,
                    closed_at=second_fill_at,
                )
        finally:
            conn.close()

    def test_direct_call_rejects_earlier_batch_rehashed_to_falsely_claim_closure(self, tmp_path):
        """Independent re-review remediation (P2, second pass): a genuinely
        unique, in-bounds receipt whose own `closed_episode_ids` merely
        happens to *list* this episode is not sufficient -- before this
        fix, an earlier, real `execution_batches` row (batch A, which
        never actually closed the episode: its own `event_at` disagrees
        with `position_episodes.closed_at`) rewritten/rehashed at rest to
        falsely include this episode in its own `closed_episode_ids_json`
        (recomputing `canonical_json`/`batch_id` to stay internally self-
        consistent) would still satisfy `episode_id in receipt.
        closed_episode_ids` alone. The centralized authority must instead
        derive the one real closing batch (`event_at` exactly matching the
        episode's own already-authenticated `closed_at`) and require every
        closing fill's own receipt to carry *that exact* `batch_id` --
        never merely any batch whose own (possibly forged) `closed_
        episode_ids_json` happens to name the episode."""
        from tradebot.execution.admission.protective_exit_handoff_store import (
            _verify_protective_fill_closure_graph_authority,
        )

        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence = _seed_baseline(conn, suffix="vpfcga-earlier-batch-rehash-forgery")
            entry_decision_time = datetime.fromisoformat(DECISION_TIME_ISO)
            half_quantity = evidence["quantity_units"] / 2
            price = evidence["stop_price_scaled"] / (10 ** evidence["price_scale"])
            limit_price = (
                None
                if evidence["limit_price_scaled"] is None
                else evidence["limit_price_scaled"] / (10 ** evidence["price_scale"])
            )

            first_fill_at = entry_decision_time + timedelta(minutes=5)
            partial_order = Order(
                client_order_id=evidence["target_client_order_id"],
                symbol=evidence["symbol"],
                side=OrderSide.SELL,
                quantity=evidence["quantity_units"],
                order_type=OrderType(evidence["target_order_type"]),
                time_in_force=TimeInForce(evidence["target_time_in_force"]),
                status=OrderStatus.PARTIALLY_FILLED,
                stop_price=evidence["stop_price_scaled"] / (10 ** evidence["price_scale"]),
                limit_price=limit_price,
                broker_order_id=evidence["target_broker_order_id"],
                filled_quantity=half_quantity,
                filled_avg_price=price,
                submitted_at=entry_decision_time,
                updated_at=first_fill_at,
            )
            first_fill = Fill(
                fill_id=f"fill-a-{evidence['target_client_order_id']}",
                client_order_id=evidence["target_client_order_id"],
                symbol=evidence["symbol"],
                side=OrderSide.SELL,
                quantity=half_quantity,
                price=price,
                filled_at=first_fill_at,
            )
            # Batch A: genuine, uniquely-receipted partial fill -- never
            # itself closes the episode.
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(partial_order,),
                fills=(first_fill,),
                event_at=first_fill_at,
                protection_expires_at=first_fill_at + timedelta(days=1),
            )

            second_fill_at = first_fill_at + timedelta(minutes=5)
            completing_order = partial_order.model_copy(
                update={
                    "status": OrderStatus.FILLED,
                    "filled_quantity": evidence["quantity_units"],
                    "updated_at": second_fill_at,
                }
            )
            second_fill = Fill(
                fill_id=f"fill-b-{evidence['target_client_order_id']}",
                client_order_id=evidence["target_client_order_id"],
                symbol=evidence["symbol"],
                side=OrderSide.SELL,
                quantity=half_quantity,
                price=price,
                filled_at=second_fill_at,
            )
            # Batch B: the completing fill, which genuinely closes the
            # episode.
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(completing_order,),
                fills=(second_fill,),
                event_at=second_fill_at,
                protection_expires_at=second_fill_at + timedelta(days=1),
            )

            # Coordinated forgery: batch A (the earlier, non-closing batch)
            # is rewritten at rest to falsely list this episode in its own
            # closed_episode_ids_json -- canonical_json/batch_id are
            # recomputed identically to `_receipt_from_row`'s own rebuild
            # so the forged row stays internally self-consistent (still a
            # genuine, uniquely-receiptable row by every check that only
            # reproduces a row's own hash).
            batch_a_row = conn.execute(
                "SELECT * FROM execution_batches WHERE event_at = ?", (first_fill_at.isoformat(),)
            ).fetchone()
            forged_closed_episode_ids = sorted(
                set(json.loads(batch_a_row["closed_episode_ids_json"]))
                | {evidence["position_episode_id"]}
            )
            forged_canonical_json = json.dumps(
                {
                    "accepted_fill_ids": json.loads(batch_a_row["accepted_fill_ids_json"]),
                    "accepted_order_ids": json.loads(batch_a_row["accepted_order_ids_json"]),
                    "closed_episode_ids": forged_closed_episode_ids,
                    "created_at": batch_a_row["created_at"],
                    "event_at": batch_a_row["event_at"],
                    "input_fingerprint": batch_a_row["input_fingerprint"],
                    "materialized_episode_ids": json.loads(
                        batch_a_row["materialized_episode_ids_json"]
                    ),
                    "materialized_protective_stop_ids": json.loads(
                        batch_a_row["materialized_protective_stop_ids_json"]
                    ),
                    "newly_applied_fill_ids": json.loads(
                        batch_a_row["newly_applied_fill_ids_json"]
                    ),
                    "protection_expires_at": batch_a_row["protection_expires_at"],
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            forged_batch_id = hashlib.sha256(forged_canonical_json.encode()).hexdigest()
            _mutate_immutable_field(
                conn,
                table="execution_batches",
                set_clause="batch_id = ?, canonical_json = ?, closed_episode_ids_json = ?",
                where_clause="batch_id = ?",
                params=(
                    forged_batch_id,
                    forged_canonical_json,
                    json.dumps(forged_closed_episode_ids, separators=(",", ":")),
                    batch_a_row["batch_id"],
                ),
            )

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                _verify_protective_fill_closure_graph_authority(
                    conn,
                    trigger_key=evidence["exit_trigger_key"],
                    strategy_id=evidence["strategy_id"],
                    symbol=evidence["symbol"],
                    quantity_scale=evidence["quantity_scale"],
                    price_scale=evidence["price_scale"],
                    episode_id=evidence["position_episode_id"],
                    close_reservation_id=evidence["protective_close_reservation_id"],
                    protective_stop_id=evidence["protective_stop_id"],
                    target_client_order_id=evidence["target_client_order_id"],
                    granted_quantity=evidence["quantity"],
                    decision_time=second_fill_at,
                    closed_at=second_fill_at,
                )
        finally:
            conn.close()


class TestFindProtectiveFillClosedEpisodeConfigSnapshot:
    """Independent-review remediation (unresolved concern #1 companion,
    fourth pass): proves the `config_dir` parameter now threaded through
    `ProtectiveExitHandoffStore.__init__` into `_verify_protective_fill_
    closure_graph_authority` is genuinely consumed rather than silently
    re-resolved against the committed default. An explicit snapshot whose
    own `symbols` mapping disagrees with the market_type this real graph
    was actually closed under must fail the same closure closed, while the
    committed default snapshot (which does agree) must still accept it --
    demonstrating the explicit snapshot always wins over ambient defaults."""

    def test_explicit_divergent_config_snapshot_fails_closed_default_still_accepts(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, bar = _seed_and_close_via_ingest(conn, suffix="ffc-config-snapshot")

            # SPY genuinely closed above under the committed default's
            # equity mapping (target_time_in_force="day"/order_type="stop").
            # This alternate snapshot remaps SPY to "crypto" instead
            # (expected_target_time_in_force="gtc"/order_type="stop_limit"),
            # so authenticating the identical real graph against it must
            # disagree with the target order's own durable "day"/"stop"
            # fields.
            divergent_config_dir = tmp_path / "divergent_config"
            divergent_config_dir.mkdir()
            divergent_settings_yaml = (
                "environment: paper\n"
                "timezone: UTC\n"
                "symbols:\n"
                "  - symbol: SPY\n"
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

            divergent_store = ProtectiveExitHandoffStore(
                conn, _ExplodingBroker(), config_dir=divergent_config_dir
            )
            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                divergent_store.find_protective_fill_closed_episode(
                    trigger_key=evidence["exit_trigger_key"], source_bar=bar
                )

            default_store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            found = default_store.find_protective_fill_closed_episode(
                trigger_key=evidence["exit_trigger_key"], source_bar=bar
            )
            assert found == evidence["position_episode_id"]
        finally:
            conn.close()


class TestHasEntryNeverAdmittedForExit:
    # -----------------------------------------------------------------
    # Structural validation.
    # -----------------------------------------------------------------

    def test_rejects_blank_trigger_key(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffValidationError):
                store.has_entry_never_admitted_for_exit(trigger_key="   ")
        finally:
            conn.close()

    def test_unknown_trigger_key_raises_not_found(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffNotFoundError):
                store.has_entry_never_admitted_for_exit(trigger_key="does-not-exist")
        finally:
            conn.close()

    def test_rejects_a_non_exit_long_envelope_action(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="wrong-action",
                action="enter_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())
            with pytest.raises(ProtectiveExitHandoffStateError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # "Insufficient evidence to prove an orphan" profiles: return False,
    # never raise -- the caller's own fallthrough `raise` (re-raising the
    # original ProtectiveExitHandoffNoLiveTargetError) is what hard-fails.
    # -----------------------------------------------------------------

    def test_bare_exit_with_no_enter_long_candidate_returns_false(self, tmp_path):
        """A bare EXIT_LONG with no prior signal at all for its
        strategy/symbol/timeframe has nothing to authenticate an orphan
        claim against -- this must remain a hard failure at the caller,
        never a silent soft reject."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="bare-no-entry",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            assert store.has_entry_never_admitted_for_exit(trigger_key=trigger_key) is False
        finally:
            conn.close()

    def test_wrong_timeframe_candidate_is_excluded_returns_false(self, tmp_path):
        """A REJECTED ENTER_LONG for the exact strategy/symbol but a
        *different* timeframe is never the immediately relevant candidate
        -- it is excluded entirely, leaving no candidate at all."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="wrong-timeframe-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
                timeframe_text="60minute:calendar",
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="wrong-timeframe-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
                timeframe_text="15minute:calendar",
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            assert store.has_entry_never_admitted_for_exit(trigger_key=trigger_key) is False
        finally:
            conn.close()

    def test_pending_entry_with_no_verdict_yet_returns_false(self, tmp_path):
        """The immediately relevant ENTER_LONG trigger exists but has no
        persisted admission_verdicts row yet -- admission never reached a
        terminal decision, so this must hard-fail, not soft-reject."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            _seed_signal_trigger(
                conn,
                suffix="pending-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            trigger_key = _seed_signal_trigger(
                conn, suffix="pending-exit", action="exit_long", decision_time_iso=DECISION_TIME_ISO
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            assert store.has_entry_never_admitted_for_exit(trigger_key=trigger_key) is False
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # Genuine anomalies: raise, never silently soft reject or hard-fail
    # indistinguishably from the "insufficient evidence" profiles above.
    # -----------------------------------------------------------------

    def test_ambiguous_tied_candidates_raises(self, tmp_path):
        """Since trigger_key is deterministic over
        (strategy_id, symbol, action, decision_time), two genuine
        authenticated ENTER_LONG candidates can never tie on the exact
        same decision_time -- the only representable tie is two *different*
        actions (a corrupted/tampered timeline) sharing one decision_time."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            _seed_signal_trigger(
                conn,
                suffix="tied-enter",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_signal_trigger(
                conn,
                suffix="tied-exit",
                action="exit_long",
                decision_time_iso=entry_decision_iso,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="ambiguous-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffStateError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_distinct_intervening_exit_consumes_rejection_returns_false(self, tmp_path):
        """A distinct EXIT_LONG dispatched after the rejected entry (and
        before this exit) has already consumed that rejection -- this exit
        can never reuse it, so this returns False rather than raising."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T13:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="intervening-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            _seed_signal_trigger(
                conn,
                suffix="intervening-exit",
                action="exit_long",
                decision_time_iso="2026-08-09T14:00:00+00:00",
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="final-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            assert store.has_entry_never_admitted_for_exit(trigger_key=trigger_key) is False
        finally:
            conn.close()

    def test_orphaned_later_intervening_trigger_disguised_as_non_strategy_family_still_hard_fails(
        self, tmp_path
    ):
        """Codex Ultra remediation (Finding 3): the candidate-discovery
        query must never prefilter on raw `trigger_signal_envelopes.action`/
        `triggers.trigger_type` columns before authentication. A stale,
        genuinely REJECTED ENTER_LONG at T1 would make this method return
        `True` if it were (incorrectly) treated as the latest prior signal
        -- but a real EXIT_LONG genuinely intervened later, at T2, and had
        its own envelope deleted and its `triggers.trigger_type` relabeled
        to a disguised non-strategy family with a planted-but-unresolvable
        `control_epoch_id` (the same disguise
        `test_orphaned_intervening_trigger_disguised_as_non_strategy_family_still_hard_fails`
        proves against `find_protective_fill_closed_episode`). A raw-
        column-prefiltered query would silently exclude this disguised
        orphan entirely, letting the stale T1 ENTER_LONG be mistaken for
        the latest signal; the hardened full-universe scan must instead
        discover it, fail to positively reconstruct it as a genuine
        non-strategy trigger, and hard-fail rather than silently resolving
        against stale evidence."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T13:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="disguise-stale-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            intervening_trigger_key = _seed_signal_trigger(
                conn,
                suffix="disguise-intervening-exit",
                action="exit_long",
                decision_time_iso="2026-08-09T14:00:00+00:00",
            )
            conn.execute(
                "DELETE FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (intervening_trigger_key,),
            )
            conn.commit()
            # Disguise: relabel the surviving orphaned trigger as a
            # non-strategy family and plant a real, already-existing
            # trigger_key (the stale ENTER's own) in control_epoch_id -- a
            # value that will never resolve against control_epochs' own
            # real evidence. control_epoch_id is a real foreign key, so it
            # must be toggled off (only between commits -- SQLite ignores
            # the pragma mid-transaction) to plant a value with no genuine
            # control_epochs row behind it at all.
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute(
                "UPDATE triggers SET trigger_type = ?, control_epoch_id = ? "
                "WHERE trigger_key = ?",
                ("kill_switch", entry_trigger_key, intervening_trigger_key),
            )
            conn.commit()
            conn.execute("PRAGMA foreign_keys = ON")
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="disguise-final-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_open_episode_for_strategy_symbol_raises(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="open-episode-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            _seed_open_episode(
                conn,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                opened_at_iso="2026-08-05T14:00:00+00:00",
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="open-episode-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffStateError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_open_episode_for_different_strategy_same_symbol_raises(self, tmp_path):
        """Phase 9 Packet B remediation (Important): broker exposure is net
        by symbol, not by strategy -- an OPEN position_episode for a
        *different* strategy on this exact symbol must still hard-fail, even
        though it would never match a strategy-scoped query."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="cross-strategy-episode-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            _seed_open_episode_for_symbol(
                conn,
                position_episode_id="pe-other-strategy-spy",
                strategy_id="spy_momentum",
                symbol="SPY",
                opened_at_iso="2026-08-05T14:00:00+00:00",
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="cross-strategy-episode-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffStateError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_live_local_order_for_different_strategy_same_symbol_raises(self, tmp_path):
        """A live (non-terminal) local `orders` row for a *different*
        strategy on this exact symbol must hard-fail for the same
        net-by-symbol reason -- no OPEN episode needs to exist yet for a
        pending/working order to represent real exposure."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="cross-strategy-order-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            _seed_live_local_order(
                conn,
                client_order_id="tb-live-order-other-strategy",
                strategy_id="spy_momentum",
                symbol="SPY",
                created_at_iso="2026-08-05T14:00:00+00:00",
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="cross-strategy-order-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffStateError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_orphan_fill_at_deterministic_client_order_id_raises(self, tmp_path):
        """A `fills` row keyed by the exact deterministic client_order_id the
        candidate REJECTED entry would have used, with no matching `orders`
        row -- `fills.client_order_id` carries no FOREIGN KEY, so this is a
        genuinely representable orphan-fill corruption profile the store
        must still catch."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="orphan-fill-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            expected_client_order_id = generate_client_order_id(
                "spy_mean_reversion",
                "SPY",
                OrderSide.BUY,
                datetime.fromisoformat(entry_decision_iso),
            )
            _seed_orphan_fill(
                conn,
                client_order_id=expected_client_order_id,
                symbol="SPY",
                filled_at_iso=entry_decision_iso,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="orphan-fill-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_stray_order_at_deterministic_client_order_id_raises(self, tmp_path):
        """An `orders` row exists at the exact deterministic client_order_id
        for the candidate entry, but its `canonical_identity` column was
        tampered to a different string -- the store must authenticate by
        the same deterministic client_order_id downstream OTO/fills evidence
        would key against, never canonical_identity string-matching alone."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="stray-order-cid-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            expected_client_order_id = generate_client_order_id(
                "spy_mean_reversion",
                "SPY",
                OrderSide.BUY,
                datetime.fromisoformat(entry_decision_iso),
            )
            _seed_stray_order_at_client_order_id(
                conn,
                client_order_id=expected_client_order_id,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                created_at_iso=entry_decision_iso,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="stray-order-cid-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_stray_contingent_protective_authorization_raises(self, tmp_path):
        """A `contingent_protective_authorizations` row exists at the exact
        deterministic `entry_reservation_id` for the candidate entry, with
        no matching `entry_reservations` row -- only representable via a
        `PRAGMA foreign_keys=OFF` corruption/restore profile, which the
        store's own defense-in-depth check must still catch."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="stray-cpa-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            _seed_stray_contingent_protective_authorization(
                conn,
                entry_reservation_id=build_entry_reservation_id(entry_trigger_key),
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                created_at_iso=entry_decision_iso,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="stray-cpa-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_stray_oto_expected_child_raises(self, tmp_path):
        """An `oto_expected_children` row exists at the exact deterministic
        `parent_client_order_id` for the candidate entry, with no matching
        `orders` row -- only representable via a `PRAGMA foreign_keys=OFF`
        corruption/restore profile."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="stray-oec-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            expected_client_order_id = generate_client_order_id(
                "spy_mean_reversion",
                "SPY",
                OrderSide.BUY,
                datetime.fromisoformat(entry_decision_iso),
            )
            _seed_stray_oto_expected_child(
                conn,
                parent_client_order_id=expected_client_order_id,
                symbol="SPY",
                created_at_iso=entry_decision_iso,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="stray-oec-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_stray_oto_child_raises(self, tmp_path):
        """Phase 9 Packet B remediation (Important): `oto_children` is a
        distinct table from `oto_expected_children` -- a corruption profile
        that drops the `oto_expected_children` row but leaves an orphan
        `oto_children` row at the same deterministic `expected_child_
        spec_id` is not caught by `test_stray_oto_expected_child_raises`
        alone and must be checked directly."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="stray-oto-child-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            expected_client_order_id = generate_client_order_id(
                "spy_mean_reversion",
                "SPY",
                OrderSide.BUY,
                datetime.fromisoformat(entry_decision_iso),
            )
            _seed_stray_oto_child(
                conn,
                parent_client_order_id=expected_client_order_id,
                created_at_iso=entry_decision_iso,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="stray-oto-child-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_stray_execution_plan_raises(self, tmp_path):
        """An `execution_plans` row exists at the candidate entry's own
        trigger_key -- `execution_plans.trigger_key` carries no dependency
        on `entry_reservations` existing, so this must be checked directly,
        not merely inferred from the entry_reservations check."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="stray-plan-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            _seed_stray_execution_plan(
                conn, trigger_key=entry_trigger_key, created_at_iso=entry_decision_iso
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="stray-plan-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_contradicting_risk_decision_raises(self, tmp_path):
        """A `risk_decisions` row exists at the candidate entry's own
        trigger_key claiming ADMITTED with a live reservation_id -- directly
        contradicting the REJECTED admission_verdicts row this method
        otherwise trusts."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="contradicting-decision-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            _seed_contradicting_risk_decision(
                conn, trigger_key=entry_trigger_key, updated_at_iso=entry_decision_iso
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="contradicting-decision-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_tampered_rejected_verdict_with_stray_reservation_raises(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="tampered-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            _seed_stray_entry_reservation(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                created_at_iso=entry_decision_iso,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="tampered-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_verdict_id_mismatch_raises(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="bad-verdict-id-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
                verdict_id="vrd-not-deterministic",
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="bad-verdict-id-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_verdict_hash_mismatch_raises(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="bad-hash-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
                verdict_hash="0" * 64,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="bad-hash-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_policy_hash_mismatch_raises(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="bad-policy-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
                policy_hash="a" * 64,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="bad-policy-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_non_terminal_attempt_raises(self, tmp_path):
        """A REJECTED verdict whose linked attempt never actually reached
        COMMITTED must hard-fail -- this is a corrupted graph, never
        representable evidence for admission ever having reached a
        terminal decision."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="non-terminal-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
                advance_attempt_to_committed=False,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="non-terminal-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # Phase 9 Packet B remediation (Critical): a self-hashed canonical_json/
    # verdict_hash pair is only internally self-consistent -- it never
    # proves canonical_json reproduces this row's own other duplicated
    # columns. Independent review found the prior fixture's canonical_json
    # carried only trigger_key/outcome/rejection_reason, guard_findings_json
    # was '[]', and the linked attempt's finalization_detail_json was NULL
    # -- none of which the authoritative `RiskContextService` itself would
    # ever accept -- yet the old helper returned True. Each forged
    # dimension below is isolated so it fails closed independently, through
    # the exact authoritative RiskContextService reconstruction/binding
    # this method now applies, never a second, weaker parser.
    # -----------------------------------------------------------------

    def test_forged_incomplete_canonical_json_raises(self, tmp_path):
        """canonical_json is forged down to the old three-field shape
        (trigger_key/outcome/rejection_reason only) while every other
        duplicated column (guard_findings_json, candidate_symbol, scales,
        ...) stays genuine -- verdict_hash is left to auto-recompute from
        this same forged text, so the row is exactly as internally
        self-consistent as the prior helper's own default fixture used to
        be. `reconstruct_and_authenticate_admission_verdict_row` must still
        reject it: canonical_json disagrees with the content freshly
        recomputed from this row's own real other columns."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="forged-incomplete-canonical-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            forged_canonical_json = json.dumps(
                {
                    "trigger_key": entry_trigger_key,
                    "outcome": "REJECTED",
                    "rejection_reason": "account_exclusivity_violation",
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
                canonical_json=forged_canonical_json,
            )

            verdict_row = conn.execute(
                "SELECT av.*, ave.atr_evidence_identity AS atr_evidence_identity, "
                "asi.atr_evidence_acquired_at AS atr_evidence_acquired_at, "
                "asi.atr_stable_evidence_identity AS atr_stable_evidence_identity "
                "FROM admission_verdicts av "
                "LEFT JOIN admission_verdict_atr_evidence ave ON ave.verdict_id = av.verdict_id "
                "LEFT JOIN admission_verdict_atr_stable_identity asi "
                "ON asi.verdict_id = av.verdict_id "
                "WHERE av.trigger_key = ?",
                (entry_trigger_key,),
            ).fetchone()
            with pytest.raises(AdmissionVerdictRowIntegrityError):
                reconstruct_and_authenticate_admission_verdict_row(verdict_row)

            trigger_key = _seed_signal_trigger(
                conn,
                suffix="forged-incomplete-canonical-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_forged_empty_guard_findings_raises(self, tmp_path):
        """guard_findings_json is forged to an empty array -- internally
        self-consistent with a canonical_json built from the same empty
        sequence, so this exercises a distinct code path from the previous
        test: `_row_to_verdict`'s own bottom-up domain reconstruction of
        this row's raw columns (independent of canonical_json's own
        content) rejects an empty guard_findings sequence outright, since
        it can never be a genuine prefix of `ADMISSION_GUARD_SEQUENCE`."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="forged-empty-guard-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
                guard_findings=[],
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="forged-empty-guard-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_forged_null_finalization_detail_json_raises(self, tmp_path):
        """The linked attempt's finalization_detail_json is forged to NULL
        while canonical_json/guard_findings/verdict_hash all stay genuine
        -- `reconstruct_and_authenticate_admission_verdict_row` accepts the
        row itself, so this exercises the store's own separate attempt-
        binding check: a same-trigger terminal attempt is not "genuine"
        merely because its state/acquisition_result/outcome look terminal;
        its own finalization_detail_json must also canonically bind this
        exact verdict's own evaluated_at."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="forged-null-finalization-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
                finalization_detail_json=None,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="forged-null-finalization-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # Phase 9 Packet B remediation (Important, follow-up): finalized_at was
    # previously checked only for non-NULL, and risk_evaluation_evidence was
    # authenticated only through acquisition_result/external_evidence_hash/
    # policy_hash. Independent review reproduced four distinct ways a
    # tampered/corrupted attempt-evidence graph still passed: finalized_at
    # drifted away from the verdict's own evaluated_at, an unsupported
    # evidence_schema_version, a forged broker_evidence_json on a path that
    # genuinely never acquires external broker evidence, and evidence_
    # completed_at drifted forward. Each is isolated below so it fails
    # closed independently, and each is re-run under `python -O` (assert
    # statements stripped) to prove the fix never depends on `assert`.
    # -----------------------------------------------------------------

    def test_finalized_at_drift_raises(self, tmp_path):
        """A genuine `_finalize_attempt`/`_commit_attempt_using_connection`
        call always stamps `finalized_at` to the exact epoch-microseconds
        conversion of this verdict's own `evaluated_at` -- a row whose
        `finalized_at` merely happens to be non-NULL but drifted by even one
        microsecond is not a genuine terminal attempt for this exact
        verdict."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="finalized-at-drift-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            drifted_finalized_at_us = (
                _epoch_us(datetime.fromisoformat(entry_decision_iso)) + 123_456
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
                finalized_at_us=drifted_finalized_at_us,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="finalized-at-drift-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_unsupported_evidence_schema_version_raises(self, tmp_path):
        """`risk_evaluation_evidence.evidence_schema_version` is forged to a
        value no genuine `AcquisitionEvidenceInput` this codebase ever
        produces would carry -- must fail closed rather than silently
        trusting an unrecognized evidence shape."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="unsupported-schema-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
                evidence_schema_version=999,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="unsupported-schema-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_forged_broker_evidence_json_raises(self, tmp_path):
        """This REJECTED-before-external-evidence path's genuine evidence
        row never carries `broker_evidence_json` at all (the real
        `RiskContextService._finalize_attempt` never supplies one) -- a
        forged non-NULL value must fail closed even though it is
        syntactically valid JSON."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="forged-broker-evidence-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
                broker_evidence_json='{"forged":true}',
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="forged-broker-evidence-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    def test_evidence_completed_at_drift_raises(self, tmp_path):
        """`evidence_completed_at` is stamped from this exact verdict's own
        `evaluated_at` by the same `_datetime_to_epoch_us` conversion
        `finalized_at` uses -- a one-microsecond drift forward is still
        schema-valid (retrieval_completed_at <= evidence_completed_at still
        holds) but is no longer genuine evidence for this exact verdict."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="evidence-completed-drift-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            drifted_evidence_completed_at_us = (
                _epoch_us(datetime.fromisoformat(entry_decision_iso)) + 1
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
                evidence_completed_at_us=drifted_evidence_completed_at_us,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="evidence-completed-drift-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "seed_kwargs",
        [
            pytest.param({"attempt_failure_reason": "forged_failure"}, id="attempt-failure-reason"),
            pytest.param({"provenance_verified": 1}, id="attempt-provenance-verified"),
            pytest.param({"market_context_json": "{}"}, id="evidence-market-context-json"),
        ],
    )
    def test_representative_optional_field_tampering_raises(self, tmp_path, seed_kwargs):
        """A same-trigger terminal COMMITTED/FINAL_POLICY_REJECTED attempt
        genuinely produced by `RiskContextService._finalize_attempt` never
        carries a `failure_reason` (only `fail_attempt` sets one) or a
        provenance/backfill marker (`observed_terminal_evaluation_id`/
        `provenance_verified` are never set on this path), and its evidence
        row never carries `market_context_json` (no market-context
        acquisition happens before a REJECTED verdict on this guard
        sequence) -- each forged field alone must still fail closed even
        though every other dimension stays genuine."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="representative-tamper-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
                **seed_kwargs,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="representative-tamper-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            with pytest.raises(ProtectiveExitHandoffIntegrityError):
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
        finally:
            conn.close()

    # -----------------------------------------------------------------
    # The narrow, authenticated, causally-proven soft-reject profile.
    # -----------------------------------------------------------------

    def test_valid_rejected_entry_with_zero_downstream_state_returns_true(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="valid-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            trigger_key = _seed_signal_trigger(
                conn, suffix="valid-exit", action="exit_long", decision_time_iso=DECISION_TIME_ISO
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            assert store.has_entry_never_admitted_for_exit(trigger_key=trigger_key) is True
        finally:
            conn.close()

    def test_valid_rejected_entry_verdict_is_accepted_by_both_authorities(self, tmp_path):
        """Phase 9 Packet B remediation (Critical): the exact same
        persisted `admission_verdicts` row `has_entry_never_admitted_for_
        exit` accepts must also be independently accepted by the real
        `RiskContextService` authority itself
        (`reconstruct_and_authenticate_admission_verdict_row`, applied
        directly to the raw row here) -- proving the default fixture is
        genuine, authoritative evidence, never merely evidence this store's
        own check happens to accept."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="both-authorities-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            verdict_row = conn.execute(
                "SELECT av.*, ave.atr_evidence_identity AS atr_evidence_identity, "
                "asi.atr_evidence_acquired_at AS atr_evidence_acquired_at, "
                "asi.atr_stable_evidence_identity AS atr_stable_evidence_identity "
                "FROM admission_verdicts av "
                "LEFT JOIN admission_verdict_atr_evidence ave ON ave.verdict_id = av.verdict_id "
                "LEFT JOIN admission_verdict_atr_stable_identity asi "
                "ON asi.verdict_id = av.verdict_id "
                "WHERE av.trigger_key = ?",
                (entry_trigger_key,),
            ).fetchone()
            verdict = reconstruct_and_authenticate_admission_verdict_row(verdict_row)
            assert verdict.trigger_key == entry_trigger_key
            assert verdict.outcome == "REJECTED"

            trigger_key = _seed_signal_trigger(
                conn,
                suffix="both-authorities-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            assert store.has_entry_never_admitted_for_exit(trigger_key=trigger_key) is True
        finally:
            conn.close()

    def test_valid_rejected_entry_after_an_older_completed_signal_pair_returns_true(self, tmp_path):
        """An older ENTER_LONG/EXIT_LONG signal pair for the same
        strategy/symbol/timeframe completed *before* a later ENTER_LONG
        was genuinely rejected -- the later rejection is still the
        immediately relevant candidate for this exit, and must soft-reject
        idempotently."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            _seed_signal_trigger(
                conn,
                suffix="older-entry",
                action="enter_long",
                decision_time_iso="2026-08-01T14:00:00+00:00",
            )
            _seed_signal_trigger(
                conn,
                suffix="older-exit",
                action="exit_long",
                decision_time_iso="2026-08-01T15:00:00+00:00",
            )
            entry_decision_iso = "2026-08-09T14:00:00+00:00"
            entry_trigger_key = _seed_signal_trigger(
                conn,
                suffix="after-older-entry",
                action="enter_long",
                decision_time_iso=entry_decision_iso,
            )
            _seed_admission_verdict(
                conn,
                trigger_key=entry_trigger_key,
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                outcome="REJECTED",
                evaluated_at_iso=entry_decision_iso,
            )
            trigger_key = _seed_signal_trigger(
                conn,
                suffix="after-older-exit",
                action="exit_long",
                decision_time_iso=DECISION_TIME_ISO,
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            assert store.has_entry_never_admitted_for_exit(trigger_key=trigger_key) is True
            # Idempotent under retry: calling again yields the identical result.
            assert store.has_entry_never_admitted_for_exit(trigger_key=trigger_key) is True
        finally:
            conn.close()

    def test_is_select_only_and_never_mutates(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            trigger_key = _seed_signal_trigger(
                conn, suffix="select-only", action="exit_long", decision_time_iso=DECISION_TIME_ISO
            )
            store = ProtectiveExitHandoffStore(conn, _ExplodingBroker())

            statements: list[str] = []
            conn.set_trace_callback(statements.append)
            before = conn.total_changes
            try:
                store.has_entry_never_admitted_for_exit(trigger_key=trigger_key)
            finally:
                conn.set_trace_callback(None)

            assert (
                conn.total_changes == before
            ), "has_entry_never_admitted_for_exit must be SELECT-only"
            dml_prefixes = ("INSERT ", "UPDATE ", "DELETE ", "REPLACE ", "BEGIN", "COMMIT")
            assert [
                statement
                for statement in statements
                if statement.lstrip().upper().startswith(dml_prefixes)
            ] == []
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# Third-pass architectural remediation: a CONFIRMED handoff's own replacement
# order is sanctioned to have since genuinely, independently filled through
# ordinary broker execution -- get()'s own terminal-graph proof must accept
# that real progression, never permanently pin the replacement to its own
# just-submitted, zero-fill CONFIRMED-instant snapshot forever, while the
# reconciliation snapshot itself still requires the exact historical
# "submitted" fact frozen at CONFIRMED-recording time. `verify_and_read_
# protective_exit_handoff` is the new non-mutating, broker-free module-level
# entry point `tradebot.backtest.runner` now consumes instead of
# reimplementing this graph -- proven here to agree exactly with `get()`.
# ---------------------------------------------------------------------------


class TestConfirmedReplacementLaterFillsAndFreeFunctionEntryPoint:
    @staticmethod
    def _genuinely_fill_replacement(conn, evidence: dict, prepared, *, fill_event_at: datetime):
        """Independent-review remediation (Finding 3, fourth pass): drives
        the replacement's later, independent fill through the real
        production seam (`ExecutionLifecycleStore.ingest_execution_batch`)
        -- the identical path `AdmissionExecutionGateway.advance()` itself
        uses -- rather than hand-written `UPDATE` statements against
        `orders`/`close_reservations`/`position_episodes`. Produces a
        genuine `fills` row and a genuine, receipted `execution_batches`
        entry, and lets the real close-accounting/episode-closure
        materializer close the episode exactly as it would in production."""
        replacement_order = Order(
            client_order_id=prepared.record.replacement_client_order_id,
            symbol=evidence["symbol"],
            side=OrderSide.SELL,
            quantity=evidence["quantity_units"],
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce(evidence["target_time_in_force"]),
            status=OrderStatus.FILLED,
            broker_order_id="broker-replacement",
            filled_quantity=evidence["quantity_units"],
            filled_avg_price=20.0,
            submitted_at=EVALUATED_AT,
            updated_at=fill_event_at,
        )
        fill = Fill(
            fill_id=f"fill-{prepared.record.replacement_client_order_id}",
            client_order_id=prepared.record.replacement_client_order_id,
            symbol=evidence["symbol"],
            side=OrderSide.SELL,
            quantity=evidence["quantity_units"],
            price=20.0,
            filled_at=fill_event_at,
        )
        ExecutionLifecycleStore(conn).ingest_execution_batch(
            orders=(replacement_order,),
            fills=(fill,),
            event_at=fill_event_at,
            protection_expires_at=fill_event_at + timedelta(days=1),
        )

    def test_get_accepts_confirmed_handoff_whose_replacement_has_since_filled(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = TestGetTerminalGraphAuthority._seed_and_resolve(
                conn, "confirmed-replacement-later-fills", ReplacementOutcome.CONFIRMED
            )
            assert resolved.state == "CONFIRMED"
            fill_event_at = EVALUATED_AT + timedelta(seconds=10)
            self._genuinely_fill_replacement(conn, evidence, prepared, fill_event_at=fill_event_at)

            record = store.get(prepared.record.handoff_id)
            assert record.state == "CONFIRMED"

            # The new non-mutating, broker-free free-function entry point
            # must agree exactly with the instance method it now backs.
            from tradebot.execution.admission.protective_exit_handoff_store import (
                verify_and_read_protective_exit_handoff,
            )

            via_free_function = verify_and_read_protective_exit_handoff(
                conn, prepared.record.handoff_id
            )
            assert via_free_function == record
        finally:
            conn.close()

    def test_get_rejects_confirmed_handoff_whose_later_fill_is_never_genuinely_receipted(
        self, tmp_path
    ):
        """Independent-review remediation (Finding 3, fourth pass): a raw-SQL
        fabricated "the replacement has since filled" projection -- genuine
        `fills`/`execution_batches` evidence never actually recorded -- must
        now fail closed. Before this remediation, `_verify_terminal_graph_
        authority`'s CONFIRMED-with-later-live-state-drift branch only
        checked `orders`/`close_reservations`/`position_episodes` columns,
        never `fills`/`execution_batches`, so this exact forged projection
        would have silently passed."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = TestGetTerminalGraphAuthority._seed_and_resolve(
                conn, "confirmed-replacement-forged-later-fill", ReplacementOutcome.CONFIRMED
            )
            assert resolved.state == "CONFIRMED"
            conn.execute(
                "UPDATE orders SET status='filled', filled_quantity=?, filled_avg_price=20.0 "
                "WHERE client_order_id=?",
                (evidence["quantity_units"], prepared.record.replacement_client_order_id),
            )
            conn.execute(
                "UPDATE close_reservations SET state='FILLED', "
                "filled_quantity=granted_quantity, remaining_quantity=0 "
                "WHERE close_reservation_id=?",
                (prepared.record.strategy_exit_close_reservation_id,),
            )
            conn.execute(
                "UPDATE position_episodes SET state='CLOSED', closed_at=? "
                "WHERE position_episode_id=?",
                (
                    (EVALUATED_AT + timedelta(seconds=10)).isoformat(),
                    evidence["position_episode_id"],
                ),
            )
            conn.commit()

            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
        finally:
            conn.close()

    def test_get_rejects_split_application_batch_and_closure_batch_forgery(self, tmp_path):
        """Independent-review remediation (Finding 2, fifth pass): a
        replacement that genuinely fills across two real, distinct
        `execution_batches` -- an initial partial fill (batch A, never
        itself closing the episode) followed by the completing fill
        (batch B, which does close the episode) -- must still fail closed,
        because a fill's own genuinely-unique application receipt (batch
        A) is never bound to the same batch this closure's own episode-
        closure linkage names (batch B). Before this remediation, `_verify_
        terminal_graph_authority` only checked `find_unique_application_
        receipt(...) is not None` per fill -- never that the returned
        receipt's own `batch_id`/`closed_episode_ids` actually tie back to
        the one closing batch `batch_rows[0]` names -- so this exact split
        would have silently passed."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = TestGetTerminalGraphAuthority._seed_and_resolve(
                conn, "confirmed-replacement-split-batch-forgery", ReplacementOutcome.CONFIRMED
            )
            assert resolved.state == "CONFIRMED"
            half_quantity = evidence["quantity_units"] / 2

            first_fill_at = EVALUATED_AT + timedelta(seconds=10)
            partial_order = Order(
                client_order_id=prepared.record.replacement_client_order_id,
                symbol=evidence["symbol"],
                side=OrderSide.SELL,
                quantity=evidence["quantity_units"],
                order_type=OrderType.MARKET,
                time_in_force=TimeInForce(evidence["target_time_in_force"]),
                status=OrderStatus.PARTIALLY_FILLED,
                broker_order_id="broker-replacement",
                filled_quantity=half_quantity,
                filled_avg_price=20.0,
                submitted_at=EVALUATED_AT,
                updated_at=first_fill_at,
            )
            first_fill = Fill(
                fill_id=f"fill-a-{prepared.record.replacement_client_order_id}",
                client_order_id=prepared.record.replacement_client_order_id,
                symbol=evidence["symbol"],
                side=OrderSide.SELL,
                quantity=half_quantity,
                price=20.0,
                filled_at=first_fill_at,
            )
            # Batch A: genuine, uniquely-receipted partial fill -- never
            # itself closes the episode (the reservation only reaches
            # FILLED, and the episode only closes, once the second,
            # completing fill lands).
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(partial_order,),
                fills=(first_fill,),
                event_at=first_fill_at,
                protection_expires_at=first_fill_at + timedelta(days=1),
            )

            second_fill_at = first_fill_at + timedelta(seconds=10)
            completing_order = Order(
                client_order_id=prepared.record.replacement_client_order_id,
                symbol=evidence["symbol"],
                side=OrderSide.SELL,
                quantity=evidence["quantity_units"],
                order_type=OrderType.MARKET,
                time_in_force=TimeInForce(evidence["target_time_in_force"]),
                status=OrderStatus.FILLED,
                broker_order_id="broker-replacement",
                filled_quantity=evidence["quantity_units"],
                filled_avg_price=20.0,
                submitted_at=EVALUATED_AT,
                updated_at=second_fill_at,
            )
            second_fill = Fill(
                fill_id=f"fill-b-{prepared.record.replacement_client_order_id}",
                client_order_id=prepared.record.replacement_client_order_id,
                symbol=evidence["symbol"],
                side=OrderSide.SELL,
                quantity=half_quantity,
                price=20.0,
                filled_at=second_fill_at,
            )
            # Batch B: the completing fill, which genuinely closes the
            # episode -- this is the one batch the raw-SQL accepted_
            # order_ids/closed_episode_ids EXISTS query itself finds.
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(completing_order,),
                fills=(second_fill,),
                event_at=second_fill_at,
                protection_expires_at=second_fill_at + timedelta(days=1),
            )

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.get(prepared.record.handoff_id)
        finally:
            conn.close()

    def test_get_rejects_replacement_fill_predating_its_own_submission(self, tmp_path):
        """Independent-review remediation (Finding 3, fifth pass): a
        genuinely-receipted, otherwise in-bounds replacement fill whose own
        `filled_at` nonetheless predates the replacement order's own
        durable `submitted_at` -- a fill can never predate the order that
        produced it -- must fail closed. Before this remediation, only the
        upper bound (fill at or before the closing batch's own event_at)
        was ever checked."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = TestGetTerminalGraphAuthority._seed_and_resolve(
                conn, "confirmed-replacement-pre-submission-fill", ReplacementOutcome.CONFIRMED
            )
            assert resolved.state == "CONFIRMED"
            # `ExecutionLifecycleStore.ingest_execution_batch`'s own
            # `_validate_models` only bounds `Fill.filled_at` and
            # `Order.submitted_at` independently against `event_at` --
            # never against each other -- so a genuinely-ingested,
            # uniquely-receipted fill whose own `filled_at` predates the
            # very order's own `submitted_at` is constructible directly at
            # ingestion time, with no at-rest tampering required.
            event_at = EVALUATED_AT + timedelta(seconds=10)
            fill_at = EVALUATED_AT + timedelta(seconds=1)
            backdated_submitted_at = EVALUATED_AT + timedelta(seconds=5)
            replacement_order = Order(
                client_order_id=prepared.record.replacement_client_order_id,
                symbol=evidence["symbol"],
                side=OrderSide.SELL,
                quantity=evidence["quantity_units"],
                order_type=OrderType.MARKET,
                time_in_force=TimeInForce(evidence["target_time_in_force"]),
                status=OrderStatus.FILLED,
                broker_order_id="broker-replacement",
                filled_quantity=evidence["quantity_units"],
                filled_avg_price=20.0,
                submitted_at=backdated_submitted_at,
                updated_at=event_at,
            )
            fill = Fill(
                fill_id=f"fill-{prepared.record.replacement_client_order_id}",
                client_order_id=prepared.record.replacement_client_order_id,
                symbol=evidence["symbol"],
                side=OrderSide.SELL,
                quantity=evidence["quantity_units"],
                price=20.0,
                filled_at=fill_at,
            )
            ExecutionLifecycleStore(conn).ingest_execution_batch(
                orders=(replacement_order,),
                fills=(fill,),
                event_at=event_at,
                protection_expires_at=event_at + timedelta(days=1),
            )

            with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
                store.get(prepared.record.handoff_id)
        finally:
            conn.close()

    def test_get_still_rejects_confirmed_reconciliation_snapshot_claiming_filled(self, tmp_path):
        """The reconciliation snapshot's own frozen historical fact must
        still show "submitted" exactly -- a persisted snapshot that instead
        claims "filled" (as if the fill were already known at the
        CONFIRMED-recording instant, which it never legitimately can be)
        must fail closed even though the live replacement order has, by
        coincidence, also since reached "filled"."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = TestGetTerminalGraphAuthority._seed_and_resolve(
                conn, "confirmed-reconciliation-claims-filled", ReplacementOutcome.CONFIRMED
            )
            tampered = json.dumps(
                {
                    "reason": "confirmed-observed",
                    "target_client_order_id": evidence["target_client_order_id"],
                    "target_status": "canceled",
                    "replacement_client_order_id": prepared.record.replacement_client_order_id,
                    "replacement_status": "filled",
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            _mutate_immutable_field(
                conn,
                table="protective_exit_handoffs",
                set_clause="reconciliation_json = ?",
                where_clause="handoff_id = ?",
                params=(tampered, prepared.record.handoff_id),
            )

            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
        finally:
            conn.close()

    def test_get_rejects_confirmed_reconciliation_with_alternate_whitespace(self, tmp_path):
        """Independent-review remediation (Finding 5, fourth pass): a
        reconciliation string that parses to the identical field values as
        the real canonical content but was rewritten with pretty-printed
        whitespace instead of `build_protective_exit_reconciliation_
        content`'s own compact canonical separators must fail closed --
        field equivalence alone is never sufficient."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = TestGetTerminalGraphAuthority._seed_and_resolve(
                conn, "confirmed-reconciliation-whitespace", ReplacementOutcome.CONFIRMED
            )
            pretty = json.dumps(
                {
                    "reason": "confirmed-observed",
                    "target_client_order_id": evidence["target_client_order_id"],
                    "target_status": "canceled",
                    "replacement_client_order_id": prepared.record.replacement_client_order_id,
                    "replacement_status": "submitted",
                },
                sort_keys=True,
                indent=2,
            )
            _mutate_immutable_field(
                conn,
                table="protective_exit_handoffs",
                set_clause="reconciliation_json = ?",
                where_clause="handoff_id = ?",
                params=(pretty, prepared.record.handoff_id),
            )

            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
        finally:
            conn.close()

    def test_get_rejects_confirmed_reconciliation_with_noncanonical_key_order(self, tmp_path):
        """Same fields, same compact separators, but keys written out of
        sorted order -- still not byte-exact canonical content, and must
        fail closed on the terminal path."""
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = TestGetTerminalGraphAuthority._seed_and_resolve(
                conn, "confirmed-reconciliation-key-order", ReplacementOutcome.CONFIRMED
            )
            reordered = (
                '{"target_status":"canceled","reason":"confirmed-observed",'
                f'"target_client_order_id":"{evidence["target_client_order_id"]}",'
                '"replacement_status":"submitted",'
                f'"replacement_client_order_id":"{prepared.record.replacement_client_order_id}"}}'
            )
            _mutate_immutable_field(
                conn,
                table="protective_exit_handoffs",
                set_clause="reconciliation_json = ?",
                where_clause="handoff_id = ?",
                params=(reordered, prepared.record.handoff_id),
            )

            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
        finally:
            conn.close()

    def test_get_rejects_ambiguous_reconciliation_with_duplicate_key(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = _seed_prepare_and_stage_ambiguous(
                conn, "ambiguous-reconciliation-duplicate-key", "submitted"
            )
            resolved_at = EVALUATED_AT + timedelta(seconds=1)
            result = _result(
                evidence,
                ReplacementOutcome.AMBIGUOUS,
                observed_at=resolved_at,
                target_status=OrderStatus.SUBMITTED,
            )
            store.resolve(
                handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
            )
            duplicated_raw = (
                '{"reason": "ambiguous-observed", '
                f'"target_client_order_id": "{evidence["target_client_order_id"]}", '
                '"target_status": "submitted", '
                f'"replacement_client_order_id": '
                f'"{prepared.record.replacement_client_order_id}", '
                '"replacement_status": "submitted", '
                '"reason": "injected-duplicate"}'
            )
            _mutate_immutable_field(
                conn,
                table="protective_exit_handoffs",
                set_clause="reconciliation_json = ?",
                where_clause="handoff_id = ?",
                params=(duplicated_raw, prepared.record.handoff_id),
            )

            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
        finally:
            conn.close()

    def test_get_rejects_ambiguous_reconciliation_with_noncanonical_key_order(self, tmp_path):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared = _seed_prepare_and_stage_ambiguous(
                conn, "ambiguous-reconciliation-key-order", "submitted"
            )
            resolved_at = EVALUATED_AT + timedelta(seconds=1)
            result = _result(
                evidence,
                ReplacementOutcome.AMBIGUOUS,
                observed_at=resolved_at,
                target_status=OrderStatus.SUBMITTED,
            )
            store.resolve(
                handoff_id=prepared.record.handoff_id, result=result, resolved_at=resolved_at
            )
            reordered = (
                '{"target_status":"submitted","reason":"ambiguous-observed",'
                f'"target_client_order_id":"{evidence["target_client_order_id"]}",'
                '"replacement_status":"submitted",'
                f'"replacement_client_order_id":"{prepared.record.replacement_client_order_id}"}}'
            )
            _mutate_immutable_field(
                conn,
                table="protective_exit_handoffs",
                set_clause="reconciliation_json = ?",
                where_clause="handoff_id = ?",
                params=(reordered, prepared.record.handoff_id),
            )

            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
        finally:
            conn.close()


class TestReconciliationRejectsDuplicateJsonKeys:
    def test_duplicate_top_level_key_is_rejected(self):
        from tradebot.execution.admission.protective_exit_handoff_store import (
            _reject_duplicate_json_object_keys,
        )

        raw = (
            '{"reason": "a", "target_client_order_id": "tb-1", "target_status": "canceled", '
            '"replacement_client_order_id": "tb-2", "replacement_status": "submitted", '
            '"reason": "b"}'
        )
        with pytest.raises(ValueError, match="duplicate key"):
            json.loads(raw, object_pairs_hook=_reject_duplicate_json_object_keys)

    def test_get_rejects_a_confirmed_handoff_whose_reconciliation_has_a_duplicate_key(
        self, tmp_path
    ):
        conn = _fully_migrated_connection(tmp_path)
        try:
            evidence, store, prepared, resolved = TestGetTerminalGraphAuthority._seed_and_resolve(
                conn, "confirmed-reconciliation-duplicate-key", ReplacementOutcome.CONFIRMED
            )
            duplicated_raw = (
                '{"reason": "confirmed-observed", '
                f'"target_client_order_id": "{evidence["target_client_order_id"]}", '
                '"target_status": "canceled", '
                f'"replacement_client_order_id": '
                f'"{prepared.record.replacement_client_order_id}", '
                '"replacement_status": "submitted", '
                '"reason": "injected-duplicate"}'
            )
            _mutate_immutable_field(
                conn,
                table="protective_exit_handoffs",
                set_clause="reconciliation_json = ?",
                where_clause="handoff_id = ?",
                params=(duplicated_raw, prepared.record.handoff_id),
            )

            with pytest.raises(ProtectiveExitHandoffError):
                store.get(prepared.record.handoff_id)
        finally:
            conn.close()
