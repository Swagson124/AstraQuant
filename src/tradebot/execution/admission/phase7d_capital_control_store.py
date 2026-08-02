"""Phase7DCapitalControlStore: the write-side authority for durable
daily-loss/drawdown capital-control evidence introduced by
`phase7d_schema.py`.

Caller-owned-connection lifecycle, mirroring
`phase7b_signal_intake_store.Phase7BSignalIntakeStore`'s own contract
exactly: this store never opens, migrates, or closes a connection itself.
The caller must already have run, in order, on the supplied connection:
`schema.init_schema`, `phase7b_schema.migrate_phase7b_schema`, and
`phase7d_schema.migrate_phase7d_schema` -- this store assumes every table
it touches already exists in its final shape and raises a plain
`sqlite3.OperationalError` (never silently no-ops) if that assumption is
violated.

Five public responsibilities, one `Phase7BUnitOfWork` transaction each
(reused directly, not forked -- its caller-owned-connection transaction
contract is not specific to Phase 7B despite the name):

- `initialize_or_roll_daily_baseline` / `get_current_daily_baseline`:
  deterministic per-trading-day mint-or-verify-replay of the absolute
  daily-loss baseline anchor.
- `advance_high_water_mark` / `get_current_high_water_mark`: monotonic
  advance-or-no-op of the absolute drawdown high-water-mark anchor.
- `apply_account_activity_adjustment`: applies one broker account
  activity's already-classified baseline/high-water-mark deltas to both
  anchors atomically, idempotent per `activity_id` -- a cash flow, never
  treated as realized/unrealized P&L.
- `mint_daily_loss_breach_epoch` / `mint_drawdown_breach_epoch` /
  `activate_kill_switch` / `deactivate_control_epoch`: atomic mint-or-
  verify-replay of a `control_epochs` row plus its
  `control_epoch_causation_evidence`, and fail-closed deactivation.
- `mint_liquidation_batch_for_control_epoch`: for each currently
  `state = 'OPEN'` `position_episodes` row, mints the full liquidation
  prerequisite chain -- a dedicated `triggers` row, a
  `trigger_integrity_holds` row (`CONTROL_LIQUIDATION_MANDATE`), and a
  `hold_safety_authorizations` row -- idempotently. This deliberately does
  NOT write a `safety_consumption_evidence` row: every column that table
  requires (`current_open_long_quantity`, `competing_obligations_json`,
  `protective_coverage_json`, `exposure_ledger_snapshot_identity`, ...) is
  a live, broker/exposure-ledger-grounded fact this connection-only store
  cannot truthfully compute without a real broker call, which is out of
  scope here (PROJECT.md's Phase 7D directive: no broker calls). The
  `hold_safety_authorizations` row minted here is exactly the prerequisite
  `safety_consumption_evidence.safety_authorization_id` will reference once
  a live verifier (a future, still-unbuilt 7C component) computes it.

  Three `hold_safety_authorizations` columns also cannot be truthfully
  populated today for the same reason no real per-instrument policy
  authority exists anywhere in this codebase yet (grepped, not assumed --
  see `phase7d_schema.py`'s own module docstring): `instrument_policy_hash`
  is set to the literal sentinel `UNGROUNDED_INSTRUMENT_POLICY_HASH`
  (transparently not a real content hash, never to be trusted as one),
  `quantity_increment_scaled` is set to `1` (the finest possible unit at
  the episode's own `quantity_scale` -- a safe ceiling, never assumes a
  coarser real lot size than necessary), and `order_type` is set to
  `'stop'` (declaring only the kind of emergency-exit order authorized;
  no price is asserted anywhere in this schema's `hold_safety_authorizations`
  shape, so none is fabricated here). A real per-instrument policy
  authority is a genuine future gap, not a narrow schema fit this slice
  can close.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from tradebot.core.identity import (
    build_control_epoch_id,
    build_control_liquidation_hold_id,
    build_daily_baseline_activity_event_id,
    build_daily_baseline_rollover_event_id,
    build_expected_client_order_id_for_safety_authorization,
    build_high_water_mark_activity_event_id,
    build_liquidation_batch_id,
    build_safety_authorization_id,
    build_trigger_key_for_control_liquidation,
)
from tradebot.core.scaled_decimal import RoundingDirection, from_scaled_int, to_scaled_int
from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork
from tradebot.execution.admission.phase7d_capital_control_models import (
    AccountActivityAdjustmentConflictError,
    AccountActivityAdjustmentResult,
    CapitalControlInputError,
    CapitalControlPersistenceInvariantError,
    ControlEpochConflictError,
    ControlEpochNotFoundError,
    ControlEpochRecord,
    ControlEpochType,
    DailyBaselineConflictError,
    DailyBaselineNotInitializedError,
    DailyBaselineRecord,
    HighWaterMarkNotInitializedError,
    HighWaterMarkRecord,
    LiquidationBatchMemberRecord,
    LiquidationBatchRecord,
    UnsupportedControlTypeForLiquidationError,
)

_UNGROUNDED_INSTRUMENT_POLICY_HASH = "UNGROUNDED_INSTRUMENT_POLICY_HASH"
_LIQUIDATION_QUANTITY_INCREMENT_SCALED = 1
_LIQUIDATION_ORDER_TYPE = "stop"
_CONTROL_TYPES_REQUIRING_LIQUIDATION = frozenset({"daily_loss_breach", "drawdown_breach"})

_OPERATOR_ACTION_TYPE_BY_CONTROL_TYPE: dict[str, str] = {
    "kill_switch": "DEACTIVATE_KILL_SWITCH",
    "drawdown_breach": "ACKNOWLEDGE_DRAWDOWN_RESET",
    "daily_loss_breach": "ACKNOWLEDGE_DAILY_LOSS_RESET",
}


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _now_epoch_us() -> int:
    delta = datetime.now(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _new_id(prefix: str) -> str:
    return f"{prefix}-{uuid4().hex[:16]}"


def _dumps(obj: object) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _require_utc(name: str, value: datetime) -> None:
    if type(value) is not datetime or value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise CapitalControlInputError(f"{name} must be a timezone-aware UTC datetime")


def _require_nonempty_text(name: str, value: object) -> str:
    if type(value) is not str or not value.strip():
        raise CapitalControlInputError(f"{name} must be exact nonempty text")
    return value


def _require_finite_decimal(name: str, value: object) -> Decimal:
    if type(value) is not Decimal or not value.is_finite():
        raise CapitalControlInputError(f"{name} must be a finite Decimal")
    return value


def _ceil_money_or_raise(name: str, value: Decimal, money_scale: int) -> int:
    try:
        return to_scaled_int(value, money_scale, RoundingDirection.CEIL)
    except ValueError as exc:
        raise CapitalControlInputError(f"{name}: {exc}") from exc


def _parse_utc(name: str, raw: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(raw)
    except (TypeError, ValueError) as exc:
        raise CapitalControlPersistenceInvariantError(
            f"{name} {raw!r} could not be parsed as an ISO-8601 timestamp"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise CapitalControlPersistenceInvariantError(f"{name} {raw!r} must be timezone-aware UTC")
    return parsed


def _row_to_daily_baseline_record(row: sqlite3.Row) -> DailyBaselineRecord:
    return DailyBaselineRecord(
        event_id=row["event_id"],
        applied_order=row["applied_order"],
        trading_day=row["trading_day"],
        baseline_equity=from_scaled_int(row["baseline_equity"], row["money_scale"]),
        money_scale=row["money_scale"],
        account_snapshot_identity=row["account_snapshot_identity"],
        basis=row["basis"],
        source_activity_id=row["source_activity_id"],
        recorded_at=_parse_utc("daily_baseline_events.recorded_at", row["recorded_at"]),
    )


def _row_to_high_water_mark_record(row: sqlite3.Row) -> HighWaterMarkRecord:
    return HighWaterMarkRecord(
        event_id=row["event_id"],
        applied_order=row["applied_order"],
        high_water_mark_equity=from_scaled_int(row["high_water_mark_equity"], row["money_scale"]),
        money_scale=row["money_scale"],
        account_snapshot_identity=row["account_snapshot_identity"],
        basis=row["basis"],
        source_activity_id=row["source_activity_id"],
        recorded_at=_parse_utc("high_water_mark_events.recorded_at", row["recorded_at"]),
    )


def _row_to_control_epoch_record(row: sqlite3.Row) -> ControlEpochRecord:
    return ControlEpochRecord(
        control_epoch_id=row["control_epoch_id"],
        control_type=row["control_type"],
        activated_at=_parse_utc("control_epochs.activated_at", row["activated_at"]),
        deactivated_at=(
            None
            if row["deactivated_at"] is None
            else _parse_utc("control_epochs.deactivated_at", row["deactivated_at"])
        ),
        activated_by=row["activated_by"],
    )


class Phase7DCapitalControlStore:
    """Public API. Owns exactly one Phase7BUnitOfWork per caller-supplied
    connection; never opens, migrates, or closes the connection itself."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._uow = Phase7BUnitOfWork(conn)

    # --- daily baseline -----------------------------------------------

    def get_current_daily_baseline(self) -> DailyBaselineRecord | None:
        """Read-only: the absolute daily-loss baseline currently in force
        -- the `daily_baseline_events` row with the highest
        `applied_order` -- or `None` if never initialized."""
        row = self._uow.conn.execute(
            "SELECT * FROM daily_baseline_events ORDER BY applied_order DESC LIMIT 1"
        ).fetchone()
        return None if row is None else _row_to_daily_baseline_record(row)

    def initialize_or_roll_daily_baseline(
        self,
        *,
        trading_day: str,
        account_equity: Decimal,
        money_scale: int,
        account_snapshot_identity: str,
    ) -> DailyBaselineRecord:
        """Idempotent per `trading_day`: initializes (or, on replay,
        re-verifies) the daily baseline as exactly `account_equity` --
        never derives it from any prior day's value. A genuine caller
        rolls this once per new UTC trading day using that day's opening
        equity; a retried call for the same day with the same inputs is a
        pure no-op replay."""
        trading_day = _require_nonempty_text("trading_day", trading_day)
        account_snapshot_identity = _require_nonempty_text(
            "account_snapshot_identity", account_snapshot_identity
        )
        account_equity = _require_finite_decimal("account_equity", account_equity)
        baseline_scaled = _ceil_money_or_raise("account_equity", account_equity, money_scale)

        event_id = build_daily_baseline_rollover_event_id(trading_day)
        with self._uow.transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM daily_baseline_events WHERE trading_day = ? "
                "AND basis = 'SESSION_ROLLOVER'",
                (trading_day,),
            ).fetchone()
            if existing is not None:
                if (
                    existing["baseline_equity"] != baseline_scaled
                    or existing["money_scale"] != money_scale
                    or existing["account_snapshot_identity"] != account_snapshot_identity
                ):
                    raise DailyBaselineConflictError(
                        f"daily_baseline_events already has a SESSION_ROLLOVER row for "
                        f"trading_day {trading_day!r} that disagrees with the freshly "
                        "supplied account_equity/money_scale/account_snapshot_identity"
                    )
                return _row_to_daily_baseline_record(existing)

            applied_order = _next_applied_order(conn, "daily_baseline_events")
            conn.execute(
                "INSERT INTO daily_baseline_events "
                "(event_id, applied_order, trading_day, baseline_equity, money_scale, "
                "account_snapshot_identity, basis, source_activity_id, recorded_at) "
                "VALUES (?, ?, ?, ?, ?, ?, 'SESSION_ROLLOVER', NULL, ?)",
                (
                    event_id,
                    applied_order,
                    trading_day,
                    baseline_scaled,
                    money_scale,
                    account_snapshot_identity,
                    _now_iso(),
                ),
            )
            row = conn.execute(
                "SELECT * FROM daily_baseline_events WHERE event_id = ?", (event_id,)
            ).fetchone()
            return _row_to_daily_baseline_record(row)

    # --- high-water mark -------------------------------------------------

    def get_current_high_water_mark(self) -> HighWaterMarkRecord | None:
        """Read-only: the absolute drawdown high-water mark currently in
        force, or `None` if never initialized."""
        row = self._uow.conn.execute(
            "SELECT * FROM high_water_mark_events ORDER BY applied_order DESC LIMIT 1"
        ).fetchone()
        return None if row is None else _row_to_high_water_mark_record(row)

    def advance_high_water_mark(
        self,
        *,
        account_equity: Decimal,
        money_scale: int,
        account_snapshot_identity: str,
    ) -> HighWaterMarkRecord:
        """Advances the high-water mark to `account_equity` only if it is
        strictly greater than the current anchor (or none exists yet);
        otherwise a pure no-op returning the unchanged current record --
        never regresses, never raises for a non-advancing equity value."""
        account_snapshot_identity = _require_nonempty_text(
            "account_snapshot_identity", account_snapshot_identity
        )
        account_equity = _require_finite_decimal("account_equity", account_equity)
        equity_scaled = _ceil_money_or_raise("account_equity", account_equity, money_scale)

        with self._uow.transaction() as conn:
            current = conn.execute(
                "SELECT * FROM high_water_mark_events ORDER BY applied_order DESC LIMIT 1"
            ).fetchone()
            if current is not None:
                current_decimal = from_scaled_int(
                    current["high_water_mark_equity"], current["money_scale"]
                )
                if account_equity <= current_decimal:
                    return _row_to_high_water_mark_record(current)
                applied_order = current["applied_order"] + 1
                basis = "NEW_EQUITY_HIGH"
            else:
                applied_order = 1
                basis = "INITIALIZE"

            event_id = _new_id("hwe")
            conn.execute(
                "INSERT INTO high_water_mark_events "
                "(event_id, applied_order, high_water_mark_equity, money_scale, "
                "account_snapshot_identity, basis, source_activity_id, recorded_at) "
                "VALUES (?, ?, ?, ?, ?, ?, NULL, ?)",
                (
                    event_id,
                    applied_order,
                    equity_scaled,
                    money_scale,
                    account_snapshot_identity,
                    basis,
                    _now_iso(),
                ),
            )
            row = conn.execute(
                "SELECT * FROM high_water_mark_events WHERE event_id = ?", (event_id,)
            ).fetchone()
            return _row_to_high_water_mark_record(row)

    # --- account-activity adjustment (deposits/withdrawals) --------------

    def apply_account_activity_adjustment(
        self,
        *,
        activity_id: str,
        baseline_delta: Decimal,
        high_water_delta: Decimal,
        money_scale: int,
        account_snapshot_identity: str,
    ) -> AccountActivityAdjustmentResult:
        """Applies one broker account-activity's already-classified
        baseline/high-water-mark deltas to both anchors atomically --
        never treated as P&L, only a shift of the anchors themselves (a
        withdrawal legitimately lowers both; a deposit legitimately raises
        both). Idempotent per `activity_id`: a replayed call with the
        identical delta/scale/snapshot-identity returns the existing
        result unchanged; a replay with different values raises
        `AccountActivityAdjustmentConflictError` fail-closed. Requires
        both anchors already initialized -- an activity applied before
        `initialize_or_roll_daily_baseline`/`advance_high_water_mark` has
        ever run has no anchor to adjust."""
        activity_id = _require_nonempty_text("activity_id", activity_id)
        account_snapshot_identity = _require_nonempty_text(
            "account_snapshot_identity", account_snapshot_identity
        )
        baseline_delta = _require_finite_decimal("baseline_delta", baseline_delta)
        high_water_delta = _require_finite_decimal("high_water_delta", high_water_delta)

        baseline_event_id = build_daily_baseline_activity_event_id(activity_id)
        hwm_event_id = build_high_water_mark_activity_event_id(activity_id)

        with self._uow.transaction() as conn:
            existing_baseline = conn.execute(
                "SELECT * FROM daily_baseline_events WHERE event_id = ?", (baseline_event_id,)
            ).fetchone()
            existing_hwm = conn.execute(
                "SELECT * FROM high_water_mark_events WHERE event_id = ?", (hwm_event_id,)
            ).fetchone()
            if existing_baseline is not None or existing_hwm is not None:
                if existing_baseline is None or existing_hwm is None:
                    raise CapitalControlPersistenceInvariantError(
                        f"activity_id {activity_id!r} has a baseline adjustment event without "
                        "a matching high-water-mark adjustment event (or vice versa) -- atomic "
                        "co-creation invariant violated"
                    )
                return self._verify_activity_adjustment_replay(
                    conn,
                    existing_baseline=existing_baseline,
                    existing_hwm=existing_hwm,
                    baseline_delta=baseline_delta,
                    high_water_delta=high_water_delta,
                    money_scale=money_scale,
                    account_snapshot_identity=account_snapshot_identity,
                )

            current_baseline = conn.execute(
                "SELECT * FROM daily_baseline_events ORDER BY applied_order DESC LIMIT 1"
            ).fetchone()
            if current_baseline is None:
                raise DailyBaselineNotInitializedError(
                    "cannot apply an account-activity adjustment before the daily baseline "
                    "has ever been initialized"
                )
            current_hwm = conn.execute(
                "SELECT * FROM high_water_mark_events ORDER BY applied_order DESC LIMIT 1"
            ).fetchone()
            if current_hwm is None:
                raise HighWaterMarkNotInitializedError(
                    "cannot apply an account-activity adjustment before the high-water mark "
                    "has ever been initialized"
                )

            new_baseline_decimal = (
                from_scaled_int(
                    current_baseline["baseline_equity"], current_baseline["money_scale"]
                )
                + baseline_delta
            )
            new_hwm_decimal = (
                from_scaled_int(current_hwm["high_water_mark_equity"], current_hwm["money_scale"])
                + high_water_delta
            )
            new_baseline_scaled = _ceil_money_or_raise(
                "resulting baseline_equity", new_baseline_decimal, money_scale
            )
            new_hwm_scaled = _ceil_money_or_raise(
                "resulting high_water_mark_equity", new_hwm_decimal, money_scale
            )

            recorded_at = _now_iso()
            conn.execute(
                "INSERT INTO daily_baseline_events "
                "(event_id, applied_order, trading_day, baseline_equity, money_scale, "
                "account_snapshot_identity, basis, source_activity_id, recorded_at) "
                "VALUES (?, ?, ?, ?, ?, ?, 'ACCOUNT_ACTIVITY_ADJUSTMENT', ?, ?)",
                (
                    baseline_event_id,
                    current_baseline["applied_order"] + 1,
                    current_baseline["trading_day"],
                    new_baseline_scaled,
                    money_scale,
                    account_snapshot_identity,
                    activity_id,
                    recorded_at,
                ),
            )
            conn.execute(
                "INSERT INTO high_water_mark_events "
                "(event_id, applied_order, high_water_mark_equity, money_scale, "
                "account_snapshot_identity, basis, source_activity_id, recorded_at) "
                "VALUES (?, ?, ?, ?, ?, 'ACCOUNT_ACTIVITY_ADJUSTMENT', ?, ?)",
                (
                    hwm_event_id,
                    current_hwm["applied_order"] + 1,
                    new_hwm_scaled,
                    money_scale,
                    account_snapshot_identity,
                    activity_id,
                    recorded_at,
                ),
            )
            baseline_row = conn.execute(
                "SELECT * FROM daily_baseline_events WHERE event_id = ?", (baseline_event_id,)
            ).fetchone()
            hwm_row = conn.execute(
                "SELECT * FROM high_water_mark_events WHERE event_id = ?", (hwm_event_id,)
            ).fetchone()
            return AccountActivityAdjustmentResult(
                daily_baseline=_row_to_daily_baseline_record(baseline_row),
                high_water_mark=_row_to_high_water_mark_record(hwm_row),
            )

    @staticmethod
    def _verify_activity_adjustment_replay(
        conn: sqlite3.Connection,
        *,
        existing_baseline: sqlite3.Row,
        existing_hwm: sqlite3.Row,
        baseline_delta: Decimal,
        high_water_delta: Decimal,
        money_scale: int,
        account_snapshot_identity: str,
    ) -> AccountActivityAdjustmentResult:
        preceding_baseline = _row_at_applied_order(
            conn, "daily_baseline_events", existing_baseline["applied_order"] - 1
        )
        preceding_hwm = _row_at_applied_order(
            conn, "high_water_mark_events", existing_hwm["applied_order"] - 1
        )
        if preceding_baseline is None or preceding_hwm is None:
            raise CapitalControlPersistenceInvariantError(
                "an account-activity adjustment event can never be the first event in its series"
            )
        expected_baseline_scaled = _ceil_money_or_raise(
            "resulting baseline_equity",
            from_scaled_int(
                preceding_baseline["baseline_equity"], preceding_baseline["money_scale"]
            )
            + baseline_delta,
            money_scale,
        )
        expected_hwm_scaled = _ceil_money_or_raise(
            "resulting high_water_mark_equity",
            from_scaled_int(preceding_hwm["high_water_mark_equity"], preceding_hwm["money_scale"])
            + high_water_delta,
            money_scale,
        )
        if (
            existing_baseline["baseline_equity"] != expected_baseline_scaled
            or existing_baseline["money_scale"] != money_scale
            or existing_baseline["account_snapshot_identity"] != account_snapshot_identity
            or existing_hwm["high_water_mark_equity"] != expected_hwm_scaled
            or existing_hwm["money_scale"] != money_scale
            or existing_hwm["account_snapshot_identity"] != account_snapshot_identity
        ):
            raise AccountActivityAdjustmentConflictError(
                "a persisted account-activity adjustment disagrees with freshly recomputed "
                "expected values -- possible persisted-row corruption or a conflicting replay"
            )
        return AccountActivityAdjustmentResult(
            daily_baseline=_row_to_daily_baseline_record(existing_baseline),
            high_water_mark=_row_to_high_water_mark_record(existing_hwm),
        )

    def get_active_kill_switch_epoch(self) -> ControlEpochRecord | None:
        """Read-only: the currently-active (`deactivated_at IS NULL`)
        `kill_switch` control epoch, or `None` if none is active. At most
        one can ever exist at a time: minting one deactivates no other,
        but a second `activate_kill_switch` call while one is already
        active resolves (via `_mint_control_epoch`'s own replay path) to
        the same row only when `activated_at` is identical -- a genuinely
        distinct `activated_at` would mint a second, independent epoch, so
        this method's caller (`execution.kill_switch_file_boundary`) is
        responsible for treating "already active" as its own no-op before
        minting again."""
        row = self._uow.conn.execute(
            "SELECT * FROM control_epochs WHERE control_type = 'kill_switch' "
            "AND deactivated_at IS NULL ORDER BY activated_at DESC LIMIT 1"
        ).fetchone()
        return None if row is None else _row_to_control_epoch_record(row)

    def get_latest_kill_switch_epoch(self) -> ControlEpochRecord | None:
        """Read-only: the most recently activated `kill_switch` control
        epoch regardless of whether it has since been deactivated, or
        `None` if a kill switch has never been activated. Distinct from
        `get_active_kill_switch_epoch`: a caller deactivating one (this
        method) must still find it after it is no longer active, so a
        replayed deactivation request can be verified idempotently rather
        than silently treated as "nothing to deactivate"."""
        row = self._uow.conn.execute(
            "SELECT * FROM control_epochs WHERE control_type = 'kill_switch' "
            "ORDER BY activated_at DESC LIMIT 1"
        ).fetchone()
        return None if row is None else _row_to_control_epoch_record(row)

    # --- control epochs ----------------------------------------------------

    def mint_daily_loss_breach_epoch(
        self,
        *,
        activated_at: datetime,
        activated_by: str,
        daily_loss_result_detail: str,
        daily_baseline_equity: Decimal,
        account_equity: Decimal,
    ) -> ControlEpochRecord:
        """Mints (or, on replay, verifies) the `control_epochs` row for one
        `risk.daily_loss_guard.evaluate_daily_loss` breach, with durable
        causation evidence. `activated_at` must be the evaluation's own
        deterministic decision time -- never a fresh `datetime.now()` read
        here -- so a retried mint for the same breach evaluation always
        resolves to the same epoch."""
        _require_utc("activated_at", activated_at)
        activated_by = _require_nonempty_text("activated_by", activated_by)
        daily_baseline_equity = _require_finite_decimal(
            "daily_baseline_equity", daily_baseline_equity
        )
        account_equity = _require_finite_decimal("account_equity", account_equity)
        evidence_json = _dumps(
            {
                "schema_version": 1,
                "cause_type": "daily_loss_breach",
                "detail": daily_loss_result_detail,
                "daily_baseline_equity": str(daily_baseline_equity),
                "account_equity": str(account_equity),
            }
        )
        with self._uow.transaction() as conn:
            return self._mint_control_epoch(
                conn,
                control_type="daily_loss_breach",
                activated_at=activated_at,
                activated_by=activated_by,
                cause_type="daily_loss_breach",
                evidence_json=evidence_json,
            )

    def mint_drawdown_breach_epoch(
        self,
        *,
        activated_at: datetime,
        activated_by: str,
        drawdown_result_detail: str,
        high_water_mark_equity: Decimal,
        account_equity: Decimal,
    ) -> ControlEpochRecord:
        """The `drawdown_breach` counterpart to
        `mint_daily_loss_breach_epoch`, for one
        `risk.drawdown_guard.evaluate_drawdown` breach."""
        _require_utc("activated_at", activated_at)
        activated_by = _require_nonempty_text("activated_by", activated_by)
        high_water_mark_equity = _require_finite_decimal(
            "high_water_mark_equity", high_water_mark_equity
        )
        account_equity = _require_finite_decimal("account_equity", account_equity)
        evidence_json = _dumps(
            {
                "schema_version": 1,
                "cause_type": "drawdown_breach",
                "detail": drawdown_result_detail,
                "high_water_mark_equity": str(high_water_mark_equity),
                "account_equity": str(account_equity),
            }
        )
        with self._uow.transaction() as conn:
            return self._mint_control_epoch(
                conn,
                control_type="drawdown_breach",
                activated_at=activated_at,
                activated_by=activated_by,
                cause_type="drawdown_breach",
                evidence_json=evidence_json,
            )

    def activate_kill_switch(
        self,
        *,
        activated_at: datetime,
        activated_by: str,
        reason: str,
    ) -> ControlEpochRecord:
        """Mints (or, on replay, verifies) the `control_epochs` row for one
        manual kill-switch activation. `activated_at` must be the
        activation command's own caller-supplied timestamp -- see
        `execution.kill_switch_file_boundary` for the file/command
        boundary that derives it, never a fresh `datetime.now()` read
        here."""
        _require_utc("activated_at", activated_at)
        activated_by = _require_nonempty_text("activated_by", activated_by)
        reason = _require_nonempty_text("reason", reason)
        evidence_json = _dumps(
            {"schema_version": 1, "cause_type": "kill_switch_file", "reason": reason}
        )
        with self._uow.transaction() as conn:
            return self._mint_control_epoch(
                conn,
                control_type="kill_switch",
                activated_at=activated_at,
                activated_by=activated_by,
                cause_type="kill_switch_file",
                evidence_json=evidence_json,
            )

    @staticmethod
    def _mint_control_epoch(
        conn: sqlite3.Connection,
        *,
        control_type: ControlEpochType,
        activated_at: datetime,
        activated_by: str,
        cause_type: str,
        evidence_json: str,
    ) -> ControlEpochRecord:
        control_epoch_id = build_control_epoch_id(control_type, activated_at)
        evidence_hash = hashlib.sha256(evidence_json.encode("utf-8")).hexdigest()

        existing_epoch = conn.execute(
            "SELECT * FROM control_epochs WHERE control_epoch_id = ?", (control_epoch_id,)
        ).fetchone()
        existing_causation = conn.execute(
            "SELECT * FROM control_epoch_causation_evidence WHERE control_epoch_id = ?",
            (control_epoch_id,),
        ).fetchone()
        if existing_epoch is not None or existing_causation is not None:
            if existing_epoch is None or existing_causation is None:
                raise CapitalControlPersistenceInvariantError(
                    f"control_epoch_id {control_epoch_id!r} has a control_epochs row without "
                    "matching control_epoch_causation_evidence (or vice versa) -- atomic "
                    "co-creation invariant violated"
                )
            if (
                existing_epoch["control_type"] != control_type
                or existing_epoch["activated_by"] != activated_by
                or existing_causation["cause_type"] != cause_type
                or existing_causation["evidence_hash"] != evidence_hash
            ):
                raise ControlEpochConflictError(
                    f"control_epoch_id {control_epoch_id!r} already exists and disagrees with "
                    "the freshly requested mint"
                )
            return _row_to_control_epoch_record(existing_epoch)

        recorded_at = _now_iso()
        conn.execute(
            "INSERT INTO control_epochs "
            "(control_epoch_id, control_type, activated_at, deactivated_at, activated_by) "
            "VALUES (?, ?, ?, NULL, ?)",
            (control_epoch_id, control_type, activated_at.isoformat(), activated_by),
        )
        conn.execute(
            "INSERT INTO control_epoch_causation_evidence "
            "(control_epoch_id, cause_type, evidence_json, evidence_hash, recorded_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (control_epoch_id, cause_type, evidence_json, evidence_hash, recorded_at),
        )
        row = conn.execute(
            "SELECT * FROM control_epochs WHERE control_epoch_id = ?", (control_epoch_id,)
        ).fetchone()
        return _row_to_control_epoch_record(row)

    def deactivate_control_epoch(
        self,
        *,
        control_epoch_id: str,
        deactivated_at: datetime,
        operator: str,
        justification: str,
    ) -> ControlEpochRecord:
        """Fail-closed deactivation: raises `ControlEpochNotFoundError` for
        an unknown epoch, and `ControlEpochConflictError` if it is already
        deactivated at a different `deactivated_at` -- a repeated call with
        the identical `deactivated_at` is a pure no-op replay. Records one
        `operator_actions` audit row (action_type keyed off the epoch's
        control_type: `DEACTIVATE_KILL_SWITCH`, `ACKNOWLEDGE_DRAWDOWN_RESET`,
        or `ACKNOWLEDGE_DAILY_LOSS_RESET`) on first deactivation only."""
        control_epoch_id = _require_nonempty_text("control_epoch_id", control_epoch_id)
        _require_utc("deactivated_at", deactivated_at)
        operator = _require_nonempty_text("operator", operator)
        justification = _require_nonempty_text("justification", justification)

        with self._uow.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM control_epochs WHERE control_epoch_id = ?", (control_epoch_id,)
            ).fetchone()
            if row is None:
                raise ControlEpochNotFoundError(
                    f"no control_epochs row for control_epoch_id {control_epoch_id!r}"
                )
            if row["deactivated_at"] is not None:
                existing_deactivated_at = _parse_utc(
                    "control_epochs.deactivated_at", row["deactivated_at"]
                )
                if existing_deactivated_at != deactivated_at:
                    raise ControlEpochConflictError(
                        f"control_epoch_id {control_epoch_id!r} is already deactivated at "
                        f"{existing_deactivated_at!r}, which disagrees with the freshly "
                        f"requested {deactivated_at!r}"
                    )
                return _row_to_control_epoch_record(row)

            action_type = _OPERATOR_ACTION_TYPE_BY_CONTROL_TYPE[row["control_type"]]
            conn.execute(
                "UPDATE control_epochs SET deactivated_at = ? WHERE control_epoch_id = ?",
                (deactivated_at.isoformat(), control_epoch_id),
            )
            conn.execute(
                "INSERT INTO operator_actions "
                "(operator_action_id, action_type, target_table, target_id, justification, "
                "operator, performed_at) VALUES (?, ?, 'control_epochs', ?, ?, ?, ?)",
                (
                    _new_id("opact"),
                    action_type,
                    control_epoch_id,
                    justification,
                    operator,
                    _now_iso(),
                ),
            )
            updated_row = conn.execute(
                "SELECT * FROM control_epochs WHERE control_epoch_id = ?", (control_epoch_id,)
            ).fetchone()
            return _row_to_control_epoch_record(updated_row)

    # --- liquidation-batch prerequisites -------------------------------

    def mint_liquidation_batch_for_control_epoch(
        self, *, control_epoch_id: str
    ) -> LiquidationBatchRecord:
        """For a `daily_loss_breach`/`drawdown_breach` control epoch,
        idempotently mints one `liquidation_batches` row plus, for every
        currently `state = 'OPEN'` `position_episodes` row, the full
        liquidation prerequisite chain (see module docstring). Raises
        `UnsupportedControlTypeForLiquidationError` for a `kill_switch`
        epoch, which never by itself mandates liquidation
        (`risk.control_state`'s own documented contract)."""
        control_epoch_id = _require_nonempty_text("control_epoch_id", control_epoch_id)

        with self._uow.transaction() as conn:
            epoch_row = conn.execute(
                "SELECT * FROM control_epochs WHERE control_epoch_id = ?", (control_epoch_id,)
            ).fetchone()
            if epoch_row is None:
                raise ControlEpochNotFoundError(
                    f"no control_epochs row for control_epoch_id {control_epoch_id!r}"
                )
            if epoch_row["control_type"] not in _CONTROL_TYPES_REQUIRING_LIQUIDATION:
                raise UnsupportedControlTypeForLiquidationError(
                    f"control_type {epoch_row['control_type']!r} never mandates liquidation"
                )

            liquidation_batch_id = build_liquidation_batch_id(control_epoch_id)
            existing_batch = conn.execute(
                "SELECT * FROM liquidation_batches WHERE liquidation_batch_id = ?",
                (liquidation_batch_id,),
            ).fetchone()
            if existing_batch is not None:
                if existing_batch["control_epoch_id"] != control_epoch_id:
                    raise CapitalControlPersistenceInvariantError(
                        f"liquidation_batch_id {liquidation_batch_id!r} already exists under a "
                        "different control_epoch_id"
                    )
                members = self._read_batch_members(conn, liquidation_batch_id)
                return _row_to_liquidation_batch_record(existing_batch, members)

            created_at_iso = _now_iso()
            conn.execute(
                "INSERT INTO liquidation_batches "
                "(liquidation_batch_id, control_epoch_id, created_at, state) "
                "VALUES (?, ?, ?, 'OPEN')",
                (liquidation_batch_id, control_epoch_id, created_at_iso),
            )

            open_episodes = conn.execute(
                "SELECT * FROM position_episodes WHERE state = 'OPEN' ORDER BY position_episode_id"
            ).fetchall()
            for episode in open_episodes:
                self._mint_member_prerequisites(
                    conn,
                    control_epoch_id=control_epoch_id,
                    control_type=epoch_row["control_type"],
                    liquidation_batch_id=liquidation_batch_id,
                    episode=episode,
                )

            batch_row = conn.execute(
                "SELECT * FROM liquidation_batches WHERE liquidation_batch_id = ?",
                (liquidation_batch_id,),
            ).fetchone()
            members = self._read_batch_members(conn, liquidation_batch_id)
            return _row_to_liquidation_batch_record(batch_row, members)

    @staticmethod
    def _mint_member_prerequisites(
        conn: sqlite3.Connection,
        *,
        control_epoch_id: str,
        control_type: str,
        liquidation_batch_id: str,
        episode: sqlite3.Row,
    ) -> None:
        position_episode_id = episode["position_episode_id"]
        max_quantity = episode["max_attributed_quantity_reached"]
        if type(max_quantity) is not int or max_quantity <= 0:
            raise CapitalControlPersistenceInvariantError(
                f"position_episodes row {position_episode_id!r} has state='OPEN' but "
                f"max_attributed_quantity_reached={max_quantity!r} -- an OPEN episode must "
                "carry a strictly positive attributed quantity"
            )

        trigger_key = build_trigger_key_for_control_liquidation(
            control_epoch_id, position_episode_id
        )
        existing_trigger = conn.execute(
            "SELECT * FROM triggers WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        if existing_trigger is None:
            conn.execute(
                "INSERT INTO triggers "
                "(trigger_id, trigger_key, trigger_type, source_signal_key, control_epoch_id, "
                "liquidation_batch_id, created_at) VALUES (?, ?, ?, NULL, ?, ?, ?)",
                (
                    f"trg-id-{trigger_key}",
                    trigger_key,
                    control_type,
                    control_epoch_id,
                    liquidation_batch_id,
                    _now_iso(),
                ),
            )
        elif (
            existing_trigger["trigger_type"] != control_type
            or existing_trigger["control_epoch_id"] != control_epoch_id
            or existing_trigger["liquidation_batch_id"] != liquidation_batch_id
        ):
            raise CapitalControlPersistenceInvariantError(
                f"triggers row for trigger_key {trigger_key!r} disagrees with the required "
                "control-liquidation shape"
            )

        conn.execute(
            "INSERT OR IGNORE INTO liquidation_batch_members "
            "(liquidation_batch_id, trigger_key, symbol, strategy_id) VALUES (?, ?, ?, ?)",
            (liquidation_batch_id, trigger_key, episode["symbol"], episode["strategy_id"]),
        )

        hold_id = build_control_liquidation_hold_id(trigger_key)
        existing_hold = conn.execute(
            "SELECT * FROM trigger_integrity_holds WHERE hold_id = ?", (hold_id,)
        ).fetchone()
        if existing_hold is None:
            detail_json = _dumps(
                {
                    "schema_version": 1,
                    "control_epoch_id": control_epoch_id,
                    "position_episode_id": position_episode_id,
                }
            )
            conn.execute(
                "INSERT INTO trigger_integrity_holds "
                "(hold_id, hold_type, trigger_key, observing_attempt_id, "
                "observed_terminal_evaluation_id, reason, detail_json, created_at, state) "
                "VALUES (?, 'CONTROL_LIQUIDATION_MANDATE', ?, NULL, NULL, "
                "'control_epoch_mandated_liquidation', ?, ?, 'ACTIVE')",
                (hold_id, trigger_key, detail_json, _now_epoch_us()),
            )
        elif existing_hold["trigger_key"] != trigger_key or existing_hold["state"] != "ACTIVE":
            raise CapitalControlPersistenceInvariantError(
                f"trigger_integrity_holds row for hold_id {hold_id!r} disagrees with the "
                "required control-liquidation shape"
            )

        safety_authorization_id = build_safety_authorization_id(hold_id)
        existing_auth = conn.execute(
            "SELECT * FROM hold_safety_authorizations WHERE safety_authorization_id = ?",
            (safety_authorization_id,),
        ).fetchone()
        if existing_auth is None:
            expected_client_order_id = build_expected_client_order_id_for_safety_authorization(
                safety_authorization_id
            )
            creation_evidence = {
                "schema_version": 1,
                "control_epoch_id": control_epoch_id,
                "hold_id": hold_id,
                "trigger_key": trigger_key,
                "position_episode_id": position_episode_id,
                "max_attributed_quantity_reached": max_quantity,
            }
            creation_evidence_json = _dumps(creation_evidence)
            creation_evidence_hash = hashlib.sha256(
                creation_evidence_json.encode("utf-8")
            ).hexdigest()
            conn.execute(
                "INSERT INTO hold_safety_authorizations "
                "(safety_authorization_id, hold_id, trigger_key, position_episode_id, "
                "strategy_id, symbol, side, order_type, purpose, quantity_scale, "
                "quantity_increment_scaled, instrument_policy_hash, "
                "initial_unprotected_quantity, max_authorized_quantity, creation_evidence_json, "
                "creation_evidence_hash, expected_client_order_id, client_order_id_scheme, "
                "client_order_id_scheme_version, authorized_at, expires_at, "
                "linked_close_reservation_id, consumed_close_reservation_id, "
                "consumed_client_order_id, consumed_at, expired_at, expiration_reason, state) "
                "VALUES (?, ?, ?, ?, ?, ?, 'sell', ?, 'emergency_exit', ?, ?, ?, ?, ?, ?, ?, ?, "
                "'safety_authorization_v1', 1, ?, NULL, NULL, NULL, NULL, NULL, NULL, NULL, "
                "'AUTHORIZED')",
                (
                    safety_authorization_id,
                    hold_id,
                    trigger_key,
                    position_episode_id,
                    episode["strategy_id"],
                    episode["symbol"],
                    _LIQUIDATION_ORDER_TYPE,
                    episode["quantity_scale"],
                    _LIQUIDATION_QUANTITY_INCREMENT_SCALED,
                    _UNGROUNDED_INSTRUMENT_POLICY_HASH,
                    max_quantity,
                    max_quantity,
                    creation_evidence_json,
                    creation_evidence_hash,
                    expected_client_order_id,
                    _now_epoch_us(),
                ),
            )
        elif (
            existing_auth["hold_id"] != hold_id
            or existing_auth["position_episode_id"] != position_episode_id
            or existing_auth["state"] != "AUTHORIZED"
        ):
            raise CapitalControlPersistenceInvariantError(
                f"hold_safety_authorizations row for safety_authorization_id "
                f"{safety_authorization_id!r} disagrees with the required control-liquidation "
                "shape"
            )

    @staticmethod
    def _read_batch_members(
        conn: sqlite3.Connection, liquidation_batch_id: str
    ) -> tuple[LiquidationBatchMemberRecord, ...]:
        rows = conn.execute(
            "SELECT m.trigger_key AS trigger_key, m.symbol AS symbol, "
            "m.strategy_id AS strategy_id, t.control_epoch_id AS control_epoch_id, "
            "h.hold_id AS hold_id, a.safety_authorization_id AS safety_authorization_id, "
            "a.position_episode_id AS position_episode_id "
            "FROM liquidation_batch_members AS m "
            "JOIN triggers AS t ON t.trigger_key = m.trigger_key "
            "JOIN trigger_integrity_holds AS h ON h.trigger_key = m.trigger_key "
            "AND h.hold_type = 'CONTROL_LIQUIDATION_MANDATE' "
            "JOIN hold_safety_authorizations AS a ON a.hold_id = h.hold_id "
            "WHERE m.liquidation_batch_id = ? ORDER BY m.trigger_key",
            (liquidation_batch_id,),
        ).fetchall()
        return tuple(
            LiquidationBatchMemberRecord(
                position_episode_id=row["position_episode_id"],
                symbol=row["symbol"],
                strategy_id=row["strategy_id"],
                trigger_key=row["trigger_key"],
                hold_id=row["hold_id"],
                safety_authorization_id=row["safety_authorization_id"],
            )
            for row in rows
        )


def _row_to_liquidation_batch_record(
    row: sqlite3.Row, members: tuple[LiquidationBatchMemberRecord, ...]
) -> LiquidationBatchRecord:
    return LiquidationBatchRecord(
        liquidation_batch_id=row["liquidation_batch_id"],
        control_epoch_id=row["control_epoch_id"],
        created_at=_parse_utc("liquidation_batches.created_at", row["created_at"]),
        state=row["state"],
        members=members,
    )


def _next_applied_order(conn: sqlite3.Connection, table: str) -> int:
    row = conn.execute(f"SELECT MAX(applied_order) AS max_order FROM {table}").fetchone()
    return (row["max_order"] or 0) + 1


def _row_at_applied_order(
    conn: sqlite3.Connection, table: str, applied_order: int
) -> sqlite3.Row | None:
    if applied_order < 1:
        return None
    return conn.execute(
        f"SELECT * FROM {table} WHERE applied_order = ?", (applied_order,)
    ).fetchone()
