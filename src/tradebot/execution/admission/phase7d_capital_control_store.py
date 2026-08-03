"""Phase7DCapitalControlStore: the write-side authority for durable
daily-loss/drawdown capital-control evidence introduced by
`phase7d_schema.py`.

Caller-owned-connection lifecycle, mirroring
`phase7b_signal_intake_store.Phase7BSignalIntakeStore`'s own contract
exactly: this store never opens, migrates, or closes a connection itself.
The caller must already have run, in order, on the supplied connection:
`schema.init_schema`, `phase7b_schema.migrate_phase7b_schema`,
`phase7d_schema.migrate_phase7d_schema` (v1),
`phase7d_schema.migrate_phase7d_schema_v2` (v2),
`phase7d_schema.migrate_phase7d_schema_v3` (v3),
`phase7d_schema.migrate_phase7d_schema_v4` (v4), and
`phase7d_schema.migrate_phase7d_schema_v5` (v5), and
`phase7d_schema.migrate_phase7d_schema_v6` (v6) -- this store assumes
every table/trigger/constraint it depends on already exists in its final
shape and raises a plain `sqlite3.OperationalError`/`sqlite3.IntegrityError`
(never silently no-ops) if that assumption is violated. `_deactivate_epoch_row`
deliberately writes its `operator_actions` audit row *before* its
`control_epochs` UPDATE -- v5's `trg_control_epochs_deactivation_authorized`
trigger requires that audit row to already exist before it permits a
first deactivation to proceed at all.

Injected clock: the constructor accepts an optional `clock` callable
(defaulting to a real UTC wall-clock read) -- the *only* place this store
reads a live clock at all is `mint_liquidation_batch_for_control_epoch`'s
own `liquidation_batches.created_at` (a genuinely new operational event
with no caller-supplied evidence timestamp to bind to instead). Every
other timestamp this store ever persists is derived from a caller-supplied,
already-authoritative instant -- `snapshot_acquired_at`,
`account_activity_applications.applied_at`, `activated_at`,
`deactivated_at` -- never a second, independent, hidden wall-clock read
for what is really the same event.

Five public responsibilities, one `Phase7BUnitOfWork` transaction each
(reused directly, not forked -- its caller-owned-connection transaction
contract is not specific to Phase 7B despite the name):

- `initialize_or_roll_daily_baseline` / `get_current_daily_baseline`:
  deterministic per-trading-day mint-or-verify-replay of the absolute
  daily-loss baseline anchor, keyed by a canonical UTC calendar date
  derived from the caller's own `snapshot_acquired_at` evidence (never a
  free-text `trading_day` string disconnected from any evidence). A
  genuine new rollover atomically resolves (deactivates) only a still-
  active `daily_loss_breach` control epoch -- never `drawdown_breach`
  (a high-water mark spans sessions, it is not reset by a new trading
  day) or `kill_switch` (a manual operator action, resolved only by an
  explicit deactivation command).
- `advance_high_water_mark` / `get_current_high_water_mark`: monotonic
  advance-or-no-op of the absolute drawdown high-water-mark anchor.
- `apply_account_activity_adjustment`: applies one broker account
  activity's already-classified baseline/high-water-mark deltas to both
  anchors atomically, idempotent per `activity_id` -- a cash flow, never
  treated as realized/unrealized P&L. Accepts only `activity_id`: the
  delta amounts/scale are read, in the same transaction, from the
  already-persisted `account_activity_applications` row that
  `AdmissionStore.apply_account_activity_page` wrote -- a caller can
  never supply or override the amount actually applied.
- `mint_daily_loss_breach_epoch` / `mint_drawdown_breach_epoch` /
  `activate_kill_switch` / `deactivate_control_epoch` /
  `deactivate_active_kill_switch`: atomic mint-or-verify-replay of a
  `control_epochs` row plus its `control_epoch_causation_evidence`, and
  fail-closed deactivation. The two breach-mint methods independently
  recompute the canonical `DailyLossResult`/`DrawdownResult` from the
  caller-supplied snapshot/risk_config/anchor record and refuse to mint
  unless the caller's supplied result matches exactly and is genuinely
  breached -- an arbitrary string or fabricated Decimal can never mint a
  control epoch.
- `mint_liquidation_batch_for_control_epoch` / `get_liquidation_batch_for_control_epoch`:
  for a still-*active* `daily_loss_breach`/`drawdown_breach` control
  epoch, the mint method idempotently mints exactly one
  `liquidation_batches` row -- the immutable, non-dispatchable
  liquidation *mandate* itself -- and always requires the target epoch to
  still be active, including a replay of an already-existing batch (never
  hands back an `OPEN`-looking mandate for a no-longer-authorizing
  epoch). The read method is a separate, pure historical lookup that
  enforces neither. Deliberately mints nothing else: no
  `triggers`, `trigger_integrity_holds`, or `hold_safety_authorizations`
  row. An earlier version of this store minted a full per-episode
  prerequisite chain reconciled only against this connection's own local
  `position_episodes` journal (never fresh broker evidence) and populated
  three `hold_safety_authorizations` columns
  (`instrument_policy_hash`/`quantity_increment_scaled`/`order_type`)
  with transparent sentinel placeholders because no real per-instrument
  policy authority exists anywhere in this codebase yet -- an
  authorization a verifier would have to lie to consume, and membership
  no live broker evidence had reconciled. Both are real capital-safety
  defects, not merely stylistic ones: this store narrows to the minimal
  safe scope -- mint only the batch/mandate now -- and leaves reconciling
  it against fresh, broker-grounded open-position evidence, and minting
  the per-episode trigger/hold/safety-authorization chain from that real
  evidence, to the still-unbuilt, final trusted orchestrator (a future
  7C consumer with real broker/exposure-ledger access). See
  `PROJECT.md`'s Phase 7D carry-forward for the full record.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from tradebot.core.config import RiskConfig
from tradebot.core.exposure_ledger import ExposureLedgerSnapshot
from tradebot.core.identity import (
    build_control_epoch_id,
    build_daily_baseline_activity_event_id,
    build_daily_baseline_rollover_event_id,
    build_high_water_mark_activity_event_id,
    build_liquidation_batch_id,
)
from tradebot.core.scaled_decimal import (
    MAX_SCALED_INT,
    MAX_SUPPORTED_SCALE,
    MIN_SCALED_INT,
    RoundingDirection,
    from_scaled_int,
    to_scaled_int,
)
from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork
from tradebot.execution.admission.phase7d_capital_control_models import (
    AccountActivityAdjustmentConflictError,
    AccountActivityAdjustmentResult,
    AccountActivityNotFoundError,
    BreachEvidenceMismatchError,
    CapitalControlInputError,
    CapitalControlPersistenceInvariantError,
    ControlEpochConflictError,
    ControlEpochInvalidTimeRangeError,
    ControlEpochNotActiveError,
    ControlEpochNotFoundError,
    ControlEpochRecord,
    ControlEpochType,
    DailyBaselineConflictError,
    DailyBaselineNotInitializedError,
    DailyBaselineRecord,
    HighWaterMarkNotInitializedError,
    HighWaterMarkRecord,
    LiquidationBatchRecord,
    StaleControlCommandError,
    UnsupportedControlTypeForLiquidationError,
)
from tradebot.risk.daily_loss_guard import DailyLossResult, evaluate_daily_loss
from tradebot.risk.drawdown_guard import DrawdownResult, evaluate_drawdown

_DAILY_LOSS_EVALUATOR_VERSION = "daily_loss_guard_v1"
_DRAWDOWN_EVALUATOR_VERSION = "drawdown_guard_v1"
_CONTROL_TYPES_REQUIRING_LIQUIDATION = frozenset({"daily_loss_breach", "drawdown_breach"})

_OPERATOR_ACTION_TYPE_BY_CONTROL_TYPE: dict[str, str] = {
    "kill_switch": "DEACTIVATE_KILL_SWITCH",
    "drawdown_breach": "ACKNOWLEDGE_DRAWDOWN_RESET",
    "daily_loss_breach": "ACKNOWLEDGE_DAILY_LOSS_RESET",
}

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _epoch_microseconds(value: datetime) -> int:
    """Exact integer conversion of a UTC datetime to microseconds since
    the Unix epoch -- pure integer field arithmetic (days/seconds/
    microseconds), never a float multiplication (`total_seconds() *
    1e6`), so it can never lose precision at real-world magnitudes."""
    delta = value - _EPOCH
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _default_clock() -> datetime:
    return datetime.now(UTC)


def _new_id(prefix: str) -> str:
    return f"{prefix}-{uuid4().hex[:16]}"


def _dumps(obj: object) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """`object_pairs_hook` for `json.loads` -- Python's `json` module
    otherwise silently keeps only the *last* value for a duplicate JSON
    object key. Used when re-parsing a persisted `evidence_json` for
    self-consistency verification, never when constructing one (this
    store always constructs its own evidence dict directly)."""
    seen: set[str] = set()
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in seen:
            raise ValueError(f"duplicate JSON object key: {key!r}")
        seen.add(key)
        result[key] = value
    return result


def _recompute_canonical_evidence_hash(evidence_json: str) -> str:
    """Re-parses `evidence_json` (rejecting a duplicate key fail-closed)
    and requires the persisted bytes are already byte-identical to their
    own canonical serialization -- not merely "hashes the same after
    re-canonicalizing" (a whitespace- or key-order-only tamper that
    still canonicalizes to the same semantic content, and therefore the
    same *semantic* hash, is rejected here precisely because the exact
    persisted bytes are the contract, not just their meaning). Returns
    the recomputed canonical-form sha256 hash -- never trusts a persisted
    `evidence_hash` column at face value. Raises `ValueError` for
    malformed JSON, a duplicate key, or non-canonical bytes; the caller
    translates this into a typed, fail-closed domain exception."""
    parsed = json.loads(evidence_json, object_pairs_hook=_reject_duplicate_keys)
    canonical = _dumps(parsed)
    if evidence_json != canonical:
        raise ValueError(
            "evidence_json is not byte-identical to its own canonical serialization (e.g. "
            "whitespace or key-order tampering)"
        )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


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


def _parse_utc(name: str, raw: object) -> datetime:
    """Requires `raw` to be canonical UTC ISO-8601 spelling -- exact
    `.isoformat()` output only. Every timestamp this store ever persists
    is written via `datetime.isoformat()` on an already-UTC-aware value,
    which never emits anything but this one exact form (never a `Z`
    suffix, never any other zero-offset spelling), so a value that parses
    as equivalent under a *different* spelling can only have originated
    out-of-band, bypassing this store -- rejected fail-closed rather than
    silently normalized."""
    if type(raw) is not str:
        raise CapitalControlPersistenceInvariantError(
            f"{name} must be a persisted TEXT timestamp, got {raw!r} ({type(raw).__name__})"
        )
    try:
        parsed = datetime.fromisoformat(raw)
    except (TypeError, ValueError) as exc:
        raise CapitalControlPersistenceInvariantError(
            f"{name} {raw!r} could not be parsed as an ISO-8601 timestamp"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise CapitalControlPersistenceInvariantError(f"{name} {raw!r} must be timezone-aware UTC")
    if raw != parsed.isoformat():
        raise CapitalControlPersistenceInvariantError(
            f"{name} {raw!r} is not canonical UTC ISO-8601 spelling (expected "
            f"{parsed.isoformat()!r})"
        )
    return parsed


def _require_stored_int(name: str, value: object) -> int:
    """Reject anything not an exact SQLite INTEGER storage-class value --
    a TEXT/REAL/NULL/BLOB reading (corruption, or a hostile direct write)
    must never be silently coerced into arithmetic."""
    if type(value) is not int:
        raise CapitalControlPersistenceInvariantError(
            f"{name} must be a persisted SQLite INTEGER, got {value!r} ({type(value).__name__})"
        )
    return value


def _require_stored_scale(name: str, value: object) -> int:
    value = _require_stored_int(name, value)
    if not (0 <= value <= MAX_SUPPORTED_SCALE):
        raise CapitalControlPersistenceInvariantError(
            f"{name} must be between 0 and {MAX_SUPPORTED_SCALE}, got {value}"
        )
    return value


def _require_scaled_int_bounds(name: str, value: int) -> int:
    if not (MIN_SCALED_INT <= value <= MAX_SCALED_INT):
        raise CapitalControlPersistenceInvariantError(
            f"{name} overflows a signed 64-bit SQLite INTEGER: {value}"
        )
    return value


def _rescale_int(name: str, value: int, from_scale: int, to_scale: int) -> int:
    """Exact rescale of one scaled integer from `from_scale` to
    `to_scale` -- pure Python-integer arithmetic, never Decimal, so it can
    never be influenced by (or raise from) the ambient Decimal context.
    Upscaling is always exact; downscaling is accepted only when it loses
    no precision (a nonzero remainder fails closed rather than silently
    truncating money)."""
    if from_scale == to_scale:
        return value
    if to_scale > from_scale:
        return value * 10 ** (to_scale - from_scale)
    divisor = 10 ** (from_scale - to_scale)
    quotient, remainder = divmod(value, divisor)
    if remainder != 0:
        raise CapitalControlPersistenceInvariantError(
            f"{name}: cannot exactly rescale {value} from money_scale={from_scale} to "
            f"money_scale={to_scale} without loss of precision"
        )
    return quotient


def _policy_hash(risk_config: RiskConfig) -> str:
    """A content hash of the exact canonical risk policy in force at
    evaluation time -- part of a breach epoch's durable causation
    evidence, so a later audit can prove which policy authorized a given
    liquidation mandate."""
    return hashlib.sha256(risk_config.model_dump_json().encode("utf-8")).hexdigest()


def _row_to_daily_baseline_record(row: sqlite3.Row) -> DailyBaselineRecord:
    money_scale = _require_stored_scale("daily_baseline_events.money_scale", row["money_scale"])
    return DailyBaselineRecord(
        event_id=row["event_id"],
        applied_order=row["applied_order"],
        trading_day=row["trading_day"],
        baseline_equity=from_scaled_int(
            _require_stored_int("daily_baseline_events.baseline_equity", row["baseline_equity"]),
            money_scale,
        ),
        money_scale=money_scale,
        account_snapshot_identity=row["account_snapshot_identity"],
        basis=row["basis"],
        source_activity_id=row["source_activity_id"],
        recorded_at=_parse_utc("daily_baseline_events.recorded_at", row["recorded_at"]),
    )


def _row_to_high_water_mark_record(row: sqlite3.Row) -> HighWaterMarkRecord:
    money_scale = _require_stored_scale("high_water_mark_events.money_scale", row["money_scale"])
    return HighWaterMarkRecord(
        event_id=row["event_id"],
        applied_order=row["applied_order"],
        high_water_mark_equity=from_scaled_int(
            _require_stored_int(
                "high_water_mark_events.high_water_mark_equity", row["high_water_mark_equity"]
            ),
            money_scale,
        ),
        money_scale=money_scale,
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


def _row_to_liquidation_batch_record(row: sqlite3.Row) -> LiquidationBatchRecord:
    return LiquidationBatchRecord(
        liquidation_batch_id=row["liquidation_batch_id"],
        control_epoch_id=row["control_epoch_id"],
        created_at=_parse_utc("liquidation_batches.created_at", row["created_at"]),
        state=row["state"],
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


class Phase7DCapitalControlStore:
    """Public API. Owns exactly one Phase7BUnitOfWork per caller-supplied
    connection; never opens, migrates, or closes the connection itself."""

    def __init__(
        self, conn: sqlite3.Connection, *, clock: Callable[[], datetime] | None = None
    ) -> None:
        self._uow = Phase7BUnitOfWork(conn)
        self._clock = clock if clock is not None else _default_clock

    def _now_iso(self) -> str:
        now = self._clock()
        _require_utc("clock() result", now)
        return now.isoformat()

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
        snapshot_acquired_at: datetime,
        account_equity: Decimal,
        money_scale: int,
        account_snapshot_identity: str,
    ) -> DailyBaselineRecord:
        """Idempotent per canonical UTC trading day: initializes (or, on
        replay, re-verifies) the daily baseline as exactly
        `account_equity` -- never derives it from any prior day's value.
        `trading_day` is never accepted as caller-supplied free text; it
        is always the canonical UTC calendar date
        (`snapshot_acquired_at.date().isoformat()`) of the caller's own
        equity-snapshot evidence, so a rollover can never be bound to a
        day disconnected from any evidence. A rollover to an
        already-passed trading_day is rejected fail-closed. A genuine new
        rollover atomically deactivates a still-active `daily_loss_breach`
        control epoch (until-next-session policy) -- never
        `drawdown_breach`/`kill_switch`, which are not session-scoped."""
        _require_utc("snapshot_acquired_at", snapshot_acquired_at)
        account_snapshot_identity = _require_nonempty_text(
            "account_snapshot_identity", account_snapshot_identity
        )
        account_equity = _require_finite_decimal("account_equity", account_equity)
        trading_day = snapshot_acquired_at.date().isoformat()
        event_id = build_daily_baseline_rollover_event_id(trading_day)

        with self._uow.transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM daily_baseline_events WHERE trading_day = ? "
                "AND basis = 'SESSION_ROLLOVER'",
                (trading_day,),
            ).fetchone()
            if existing is not None:
                expected_scale = _require_stored_scale(
                    "daily_baseline_events.money_scale", existing["money_scale"]
                )
                expected_scaled = _ceil_money_or_raise(
                    "account_equity", account_equity, expected_scale
                )
                if (
                    existing["baseline_equity"] != expected_scaled
                    or existing["account_snapshot_identity"] != account_snapshot_identity
                ):
                    raise DailyBaselineConflictError(
                        f"daily_baseline_events already has a SESSION_ROLLOVER row for "
                        f"trading_day {trading_day!r} that disagrees with the freshly "
                        "supplied account_equity/account_snapshot_identity"
                    )
                return _row_to_daily_baseline_record(existing)

            latest = conn.execute(
                "SELECT trading_day FROM daily_baseline_events ORDER BY applied_order DESC LIMIT 1"
            ).fetchone()
            if latest is not None and trading_day < latest["trading_day"]:
                raise CapitalControlInputError(
                    f"trading_day {trading_day!r} (derived from snapshot_acquired_at "
                    f"{snapshot_acquired_at!r}) precedes the series' latest known trading_day "
                    f"{latest['trading_day']!r} -- a daily-baseline rollover can never move "
                    "backward"
                )

            canonical_scale = _canonical_money_scale(
                conn, "daily_baseline_events", requested=money_scale
            )
            baseline_scaled = _ceil_money_or_raise(
                "account_equity", account_equity, canonical_scale
            )
            applied_order = _next_applied_order(conn, "daily_baseline_events")
            recorded_at = snapshot_acquired_at.isoformat()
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
                    canonical_scale,
                    account_snapshot_identity,
                    recorded_at,
                ),
            )
            row = conn.execute(
                "SELECT * FROM daily_baseline_events WHERE event_id = ?", (event_id,)
            ).fetchone()
            new_record = _row_to_daily_baseline_record(row)

            # Every currently active daily_loss_breach epoch is deactivated
            # here -- not just the single most recent one. Two independent
            # breach evaluations can each mint their own distinct epoch
            # (different activated_at) while both remain active, since
            # nothing deactivates an older one when a newer one mints; a
            # rollover that only closed ORDER BY activated_at DESC LIMIT 1
            # would silently leave every older active epoch open across the
            # session boundary.
            active_daily_loss_rows = conn.execute(
                "SELECT * FROM control_epochs WHERE control_type = 'daily_loss_breach' "
                "AND deactivated_at IS NULL ORDER BY activated_at ASC"
            ).fetchall()
            for active_daily_loss in active_daily_loss_rows:
                self._deactivate_epoch_row(
                    conn,
                    active_daily_loss,
                    deactivated_at=snapshot_acquired_at,
                    operator="SYSTEM_SESSION_ROLLOVER",
                    justification=f"new trading-day baseline rollover for {trading_day}",
                )

            return new_record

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
        snapshot_acquired_at: datetime,
        account_equity: Decimal,
        money_scale: int,
        account_snapshot_identity: str,
    ) -> HighWaterMarkRecord:
        """Advances the high-water mark to `account_equity` only if it is
        strictly greater than the current anchor (or none exists yet);
        otherwise a pure no-op returning the unchanged current record --
        never regresses, never raises for a non-advancing equity value.
        Every row this series ever persists shares one canonical
        money_scale (the scale of the series' first row); a later call at
        a different `money_scale` is never rejected for that reason alone
        -- `account_equity` is exactly reprojected onto the canonical
        scale before comparison/storage, so e.g. a prior $100.00 (scale 2)
        anchor correctly recognizes a fresh $101 (scale 0) reading as a
        genuine new high, and the reverse comparison correctly recognizes
        it is not."""
        with self._uow.transaction() as conn:
            return self.advance_high_water_mark_using_connection(
                conn,
                snapshot_acquired_at=snapshot_acquired_at,
                account_equity=account_equity,
                money_scale=money_scale,
                account_snapshot_identity=account_snapshot_identity,
            )

    def advance_high_water_mark_using_connection(
        self,
        conn: sqlite3.Connection,
        *,
        snapshot_acquired_at: datetime,
        account_equity: Decimal,
        money_scale: int,
        account_snapshot_identity: str,
    ) -> HighWaterMarkRecord:
        """Narrow internal primitive: the complete `advance_high_water_mark`
        behavior, but assuming `conn` already has an active, caller-owned
        transaction -- see `mint_daily_loss_breach_epoch_using_connection`'s
        docstring for why this exists. This is the sole production seam a
        trusted orchestrator (`RiskContextService`) must call, inside its
        own retained transaction, with the current broker-grounded account
        equity, *before* ever reading `get_current_high_water_mark()` for a
        drawdown evaluation -- a stale, un-advanced anchor otherwise
        under-measures true drawdown from the real historical peak
        (independent-review remediation, Finding 1)."""
        _require_utc("snapshot_acquired_at", snapshot_acquired_at)
        account_snapshot_identity = _require_nonempty_text(
            "account_snapshot_identity", account_snapshot_identity
        )
        account_equity = _require_finite_decimal("account_equity", account_equity)

        current = conn.execute(
            "SELECT * FROM high_water_mark_events ORDER BY applied_order DESC LIMIT 1"
        ).fetchone()
        canonical_scale = _canonical_money_scale(
            conn, "high_water_mark_events", requested=money_scale
        )
        equity_scaled = _ceil_money_or_raise("account_equity", account_equity, canonical_scale)

        if current is not None:
            current_scale = _require_stored_scale(
                "high_water_mark_events.money_scale", current["money_scale"]
            )
            current_decimal = from_scaled_int(
                _require_stored_int(
                    "high_water_mark_events.high_water_mark_equity",
                    current["high_water_mark_equity"],
                ),
                current_scale,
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
                canonical_scale,
                account_snapshot_identity,
                basis,
                snapshot_acquired_at.isoformat(),
            ),
        )
        row = conn.execute(
            "SELECT * FROM high_water_mark_events WHERE event_id = ?", (event_id,)
        ).fetchone()
        return _row_to_high_water_mark_record(row)

    # --- account-activity adjustment (deposits/withdrawals) --------------

    def apply_account_activity_adjustment(
        self, *, activity_id: str, account_snapshot_identity: str
    ) -> AccountActivityAdjustmentResult:
        """Applies one broker account-activity's already-classified
        baseline/high-water-mark deltas to both anchors atomically --
        never treated as P&L, only a shift of the anchors themselves (a
        withdrawal legitimately lowers both; a deposit legitimately
        raises both). Accepts only `activity_id`: the delta amounts and
        their money_scale are read, in this same transaction, from the
        already-persisted `account_activity_applications` row --
        `AdmissionStore.apply_account_activity_page`'s own idempotent
        write, never a caller-supplied amount here. An unknown
        `activity_id` raises `AccountActivityNotFoundError`; a
        non-INTEGER stored amount/scale (corruption) raises
        `CapitalControlPersistenceInvariantError`. Idempotent per
        `activity_id`: a replayed call returns the existing result
        unchanged; a replay whose freshly-recomputed expected values
        disagree with what's persisted raises
        `AccountActivityAdjustmentConflictError` fail-closed. Requires
        both anchors already initialized. Every arithmetic step is exact
        integer arithmetic (rescale-then-add on the persisted scaled
        integers) -- never a Decimal operation -- so a hostile ambient
        Decimal context (low precision, aggressive rounding, traps) can
        never influence, or raise out of, this computation."""
        activity_id = _require_nonempty_text("activity_id", activity_id)
        account_snapshot_identity = _require_nonempty_text(
            "account_snapshot_identity", account_snapshot_identity
        )

        baseline_event_id = build_daily_baseline_activity_event_id(activity_id)
        hwm_event_id = build_high_water_mark_activity_event_id(activity_id)

        with self._uow.transaction() as conn:
            activity_row = conn.execute(
                "SELECT activity_id, applied_at, baseline_adjustment, high_water_adjustment, "
                "money_scale FROM account_activity_applications WHERE activity_id = ?",
                (activity_id,),
            ).fetchone()
            if activity_row is None:
                raise AccountActivityNotFoundError(
                    f"no account_activity_applications row for activity_id {activity_id!r} -- "
                    "apply_account_activity_adjustment only ever applies an already-persisted, "
                    "broker-sourced activity, never a caller-supplied amount"
                )
            baseline_delta_scaled = _require_stored_int(
                "account_activity_applications.baseline_adjustment",
                activity_row["baseline_adjustment"],
            )
            high_water_delta_scaled = _require_stored_int(
                "account_activity_applications.high_water_adjustment",
                activity_row["high_water_adjustment"],
            )
            activity_money_scale = _require_stored_scale(
                "account_activity_applications.money_scale", activity_row["money_scale"]
            )
            recorded_at = _parse_utc(
                "account_activity_applications.applied_at", activity_row["applied_at"]
            ).isoformat()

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
                    baseline_delta_scaled=baseline_delta_scaled,
                    high_water_delta_scaled=high_water_delta_scaled,
                    activity_money_scale=activity_money_scale,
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

            baseline_canonical_scale = _require_stored_scale(
                "daily_baseline_events.money_scale", current_baseline["money_scale"]
            )
            hwm_canonical_scale = _require_stored_scale(
                "high_water_mark_events.money_scale", current_hwm["money_scale"]
            )
            new_baseline_scaled = _require_scaled_int_bounds(
                "resulting baseline_equity",
                _require_stored_int(
                    "daily_baseline_events.baseline_equity", current_baseline["baseline_equity"]
                )
                + _rescale_int(
                    "baseline_adjustment",
                    baseline_delta_scaled,
                    activity_money_scale,
                    baseline_canonical_scale,
                ),
            )
            new_hwm_scaled = _require_scaled_int_bounds(
                "resulting high_water_mark_equity",
                _require_stored_int(
                    "high_water_mark_events.high_water_mark_equity",
                    current_hwm["high_water_mark_equity"],
                )
                + _rescale_int(
                    "high_water_adjustment",
                    high_water_delta_scaled,
                    activity_money_scale,
                    hwm_canonical_scale,
                ),
            )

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
                    baseline_canonical_scale,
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
                    hwm_canonical_scale,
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
        baseline_delta_scaled: int,
        high_water_delta_scaled: int,
        activity_money_scale: int,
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
        baseline_canonical_scale = _require_stored_scale(
            "daily_baseline_events.money_scale", preceding_baseline["money_scale"]
        )
        hwm_canonical_scale = _require_stored_scale(
            "high_water_mark_events.money_scale", preceding_hwm["money_scale"]
        )
        expected_baseline_scaled = _require_scaled_int_bounds(
            "resulting baseline_equity",
            _require_stored_int(
                "daily_baseline_events.baseline_equity", preceding_baseline["baseline_equity"]
            )
            + _rescale_int(
                "baseline_adjustment",
                baseline_delta_scaled,
                activity_money_scale,
                baseline_canonical_scale,
            ),
        )
        expected_hwm_scaled = _require_scaled_int_bounds(
            "resulting high_water_mark_equity",
            _require_stored_int(
                "high_water_mark_events.high_water_mark_equity",
                preceding_hwm["high_water_mark_equity"],
            )
            + _rescale_int(
                "high_water_adjustment",
                high_water_delta_scaled,
                activity_money_scale,
                hwm_canonical_scale,
            ),
        )
        if (
            existing_baseline["baseline_equity"] != expected_baseline_scaled
            or existing_baseline["money_scale"] != baseline_canonical_scale
            or existing_baseline["account_snapshot_identity"] != account_snapshot_identity
            or existing_hwm["high_water_mark_equity"] != expected_hwm_scaled
            or existing_hwm["money_scale"] != hwm_canonical_scale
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
        `kill_switch` control epoch, or `None` if none is active. The
        schema's own `idx_one_active_kill_switch_epoch` partial unique
        index guarantees at most one can ever exist."""
        row = self._uow.conn.execute(
            "SELECT * FROM control_epochs WHERE control_type = 'kill_switch' "
            "AND deactivated_at IS NULL ORDER BY activated_at DESC LIMIT 1"
        ).fetchone()
        return None if row is None else _row_to_control_epoch_record(row)

    def get_latest_kill_switch_epoch(self) -> ControlEpochRecord | None:
        """Read-only: the most recently activated `kill_switch` control
        epoch regardless of whether it has since been deactivated, or
        `None` if a kill switch has never been activated."""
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
        result: DailyLossResult,
        snapshot: ExposureLedgerSnapshot,
        risk_config: RiskConfig,
        daily_baseline: DailyBaselineRecord,
    ) -> ControlEpochRecord:
        """Mints (or, on replay, verifies) the `control_epochs` row for
        one `risk.daily_loss_guard.evaluate_daily_loss` breach, with
        durable, self-verifying causation evidence. Never trusts the
        caller's `result`/`daily_baseline` at face value: this method
        independently recomputes the canonical `DailyLossResult` from
        `snapshot`/`risk_config`/`daily_baseline.baseline_equity` and
        raises `BreachEvidenceMismatchError` if it disagrees with `result`
        (including a non-breached recomputation -- a non-breach can never
        mint), and re-reads `daily_baseline`'s own persisted
        `daily_baseline_events` row inside this transaction to verify
        `daily_baseline` is not a stale/fabricated in-memory record.
        `activated_at` must be the evaluation's own deterministic decision
        time -- never a fresh `datetime.now()` read -- so a retried mint
        for the same breach evaluation always resolves to the same epoch;
        it must not precede `snapshot.computed_at` (an epoch cannot
        activate before the evidence that justifies it existed) and must
        not be older than any previously known `daily_loss_breach` epoch
        (rejects a stale/out-of-order mint)."""
        evidence_json = self._prepare_daily_loss_breach_evidence(
            activated_at=activated_at,
            result=result,
            snapshot=snapshot,
            risk_config=risk_config,
            daily_baseline=daily_baseline,
        )
        with self._uow.transaction() as conn:
            return self._mint_daily_loss_breach_epoch_using_connection(
                conn,
                activated_at=activated_at,
                activated_by=activated_by,
                daily_baseline=daily_baseline,
                evidence_json=evidence_json,
            )

    @staticmethod
    def _prepare_daily_loss_breach_evidence(
        *,
        activated_at: datetime,
        result: DailyLossResult,
        snapshot: ExposureLedgerSnapshot,
        risk_config: RiskConfig,
        daily_baseline: DailyBaselineRecord,
    ) -> str:
        """Narrow internal primitive: the pure (no I/O) validation and
        evidence-building prefix of `mint_daily_loss_breach_epoch`, before
        any transaction opens. Extracted so a trusted orchestrator with an
        already-active transaction can independently recompute and
        validate breach evidence, then pass the resulting `evidence_json`
        straight to `_mint_daily_loss_breach_epoch_using_connection`,
        without this store ever opening a nested transaction."""
        _require_utc("activated_at", activated_at)
        if type(result) is not DailyLossResult:
            raise CapitalControlInputError("result must be an exact DailyLossResult instance")
        if type(daily_baseline) is not DailyBaselineRecord:
            raise CapitalControlInputError(
                "daily_baseline must be an exact DailyBaselineRecord instance"
            )
        if activated_at < snapshot.computed_at:
            raise BreachEvidenceMismatchError(
                f"activated_at {activated_at!r} precedes snapshot.computed_at "
                f"{snapshot.computed_at!r} -- a control epoch cannot activate before the "
                "evidence that justifies it was even computed"
            )

        recomputed = evaluate_daily_loss(
            snapshot=snapshot,
            risk_config=risk_config,
            daily_baseline_equity=daily_baseline.baseline_equity,
        )
        if recomputed != result:
            raise BreachEvidenceMismatchError(
                "result does not match the canonical DailyLossResult independently recomputed "
                "from the supplied snapshot/risk_config/daily_baseline -- arbitrary or stale "
                "evidence can never mint a control epoch"
            )
        if not recomputed.is_breached:
            raise BreachEvidenceMismatchError(
                "cannot mint a daily_loss_breach control epoch from a non-breached DailyLossResult"
            )

        return _dumps(
            {
                "schema_version": 2,
                "cause_type": "daily_loss_breach",
                "evaluator_version": _DAILY_LOSS_EVALUATOR_VERSION,
                "policy_hash": _policy_hash(risk_config),
                "limit_pct": repr(risk_config.daily_loss_limit_pct),
                "exposure_ledger_snapshot_identity": snapshot.exposure_ledger_snapshot_identity,
                "account_snapshot_identity": snapshot.account_snapshot_identity,
                "evaluated_at": snapshot.computed_at.isoformat(),
                "anchor_event_id": daily_baseline.event_id,
                "daily_baseline_equity": str(daily_baseline.baseline_equity),
                "account_equity": str(snapshot.account_equity),
                "is_breached": recomputed.is_breached,
                "detail": result.detail,
            }
        )

    def mint_daily_loss_breach_epoch_using_connection(
        self,
        conn: sqlite3.Connection,
        *,
        activated_at: datetime,
        activated_by: str,
        result: DailyLossResult,
        snapshot: ExposureLedgerSnapshot,
        risk_config: RiskConfig,
        daily_baseline: DailyBaselineRecord,
    ) -> ControlEpochRecord:
        """Narrow internal primitive: the complete `mint_daily_loss_breach_epoch`
        behavior (validation, independent recomputation, and the mint
        itself), but assuming `conn` already has an active, caller-owned
        transaction. Exists so a trusted orchestrator can compose a breach
        mint with other admission-table writes inside one retained
        transaction."""
        activated_by = _require_nonempty_text("activated_by", activated_by)
        evidence_json = self._prepare_daily_loss_breach_evidence(
            activated_at=activated_at,
            result=result,
            snapshot=snapshot,
            risk_config=risk_config,
            daily_baseline=daily_baseline,
        )
        return self._mint_daily_loss_breach_epoch_using_connection(
            conn,
            activated_at=activated_at,
            activated_by=activated_by,
            daily_baseline=daily_baseline,
            evidence_json=evidence_json,
        )

    def _mint_daily_loss_breach_epoch_using_connection(
        self,
        conn: sqlite3.Connection,
        *,
        activated_at: datetime,
        activated_by: str,
        daily_baseline: DailyBaselineRecord,
        evidence_json: str,
    ) -> ControlEpochRecord:
        """Narrow internal primitive: the transactional tail of
        `mint_daily_loss_breach_epoch` (validation/recomputation already
        ran above, before any transaction), assuming `conn` already has an
        active, caller-owned transaction. Exists so a trusted orchestrator
        can compose a breach mint with other admission-table writes inside
        one retained transaction."""
        self._verify_anchor_row_matches(
            conn,
            table="daily_baseline_events",
            equity_column="baseline_equity",
            event_id=daily_baseline.event_id,
            record_equity=daily_baseline.baseline_equity,
            record_scale=daily_baseline.money_scale,
        )
        self._reject_stale_activation(
            conn, control_type="daily_loss_breach", activated_at=activated_at
        )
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
        result: DrawdownResult,
        snapshot: ExposureLedgerSnapshot,
        risk_config: RiskConfig,
        high_water_mark: HighWaterMarkRecord,
    ) -> ControlEpochRecord:
        """The `drawdown_breach` counterpart to
        `mint_daily_loss_breach_epoch`, for one
        `risk.drawdown_guard.evaluate_drawdown` breach -- see that
        method's docstring for the full self-verification contract."""
        activated_by = _require_nonempty_text("activated_by", activated_by)
        evidence_json = self._prepare_drawdown_breach_evidence(
            activated_at=activated_at,
            result=result,
            snapshot=snapshot,
            risk_config=risk_config,
            high_water_mark=high_water_mark,
        )
        with self._uow.transaction() as conn:
            return self._mint_drawdown_breach_epoch_using_connection(
                conn,
                activated_at=activated_at,
                activated_by=activated_by,
                high_water_mark=high_water_mark,
                evidence_json=evidence_json,
            )

    def _mint_drawdown_breach_epoch_using_connection(
        self,
        conn: sqlite3.Connection,
        *,
        activated_at: datetime,
        activated_by: str,
        high_water_mark: HighWaterMarkRecord,
        evidence_json: str,
    ) -> ControlEpochRecord:
        """Narrow internal primitive: the transactional tail of
        `mint_drawdown_breach_epoch` — see
        `_mint_daily_loss_breach_epoch_using_connection`'s docstring for
        why this exists."""
        self._verify_anchor_row_matches(
            conn,
            table="high_water_mark_events",
            equity_column="high_water_mark_equity",
            event_id=high_water_mark.event_id,
            record_equity=high_water_mark.high_water_mark_equity,
            record_scale=high_water_mark.money_scale,
        )
        self._reject_stale_activation(
            conn, control_type="drawdown_breach", activated_at=activated_at
        )
        return self._mint_control_epoch(
            conn,
            control_type="drawdown_breach",
            activated_at=activated_at,
            activated_by=activated_by,
            cause_type="drawdown_breach",
            evidence_json=evidence_json,
        )

    @staticmethod
    def _prepare_drawdown_breach_evidence(
        *,
        activated_at: datetime,
        result: DrawdownResult,
        snapshot: ExposureLedgerSnapshot,
        risk_config: RiskConfig,
        high_water_mark: HighWaterMarkRecord,
    ) -> str:
        """Narrow internal primitive: the pure (no I/O) validation and
        evidence-building prefix of `mint_drawdown_breach_epoch` -- see
        `_prepare_daily_loss_breach_evidence`'s docstring for why this
        exists."""
        _require_utc("activated_at", activated_at)
        if type(result) is not DrawdownResult:
            raise CapitalControlInputError("result must be an exact DrawdownResult instance")
        if type(high_water_mark) is not HighWaterMarkRecord:
            raise CapitalControlInputError(
                "high_water_mark must be an exact HighWaterMarkRecord instance"
            )
        if activated_at < snapshot.computed_at:
            raise BreachEvidenceMismatchError(
                f"activated_at {activated_at!r} precedes snapshot.computed_at "
                f"{snapshot.computed_at!r} -- a control epoch cannot activate before the "
                "evidence that justifies it was even computed"
            )

        recomputed = evaluate_drawdown(
            snapshot=snapshot,
            risk_config=risk_config,
            high_water_mark_equity=high_water_mark.high_water_mark_equity,
        )
        if recomputed != result:
            raise BreachEvidenceMismatchError(
                "result does not match the canonical DrawdownResult independently recomputed "
                "from the supplied snapshot/risk_config/high_water_mark -- arbitrary or stale "
                "evidence can never mint a control epoch"
            )
        if not recomputed.is_breached:
            raise BreachEvidenceMismatchError(
                "cannot mint a drawdown_breach control epoch from a non-breached DrawdownResult"
            )

        return _dumps(
            {
                "schema_version": 2,
                "cause_type": "drawdown_breach",
                "evaluator_version": _DRAWDOWN_EVALUATOR_VERSION,
                "policy_hash": _policy_hash(risk_config),
                "limit_pct": repr(risk_config.max_drawdown_circuit_breaker_pct),
                "exposure_ledger_snapshot_identity": snapshot.exposure_ledger_snapshot_identity,
                "account_snapshot_identity": snapshot.account_snapshot_identity,
                "evaluated_at": snapshot.computed_at.isoformat(),
                "anchor_event_id": high_water_mark.event_id,
                "high_water_mark_equity": str(high_water_mark.high_water_mark_equity),
                "account_equity": str(snapshot.account_equity),
                "is_breached": recomputed.is_breached,
                "detail": result.detail,
            }
        )

    def mint_drawdown_breach_epoch_using_connection(
        self,
        conn: sqlite3.Connection,
        *,
        activated_at: datetime,
        activated_by: str,
        result: DrawdownResult,
        snapshot: ExposureLedgerSnapshot,
        risk_config: RiskConfig,
        high_water_mark: HighWaterMarkRecord,
    ) -> ControlEpochRecord:
        """Narrow internal primitive: the complete `mint_drawdown_breach_epoch`
        behavior, but assuming `conn` already has an active, caller-owned
        transaction -- see `mint_daily_loss_breach_epoch_using_connection`'s
        docstring for why this exists."""
        activated_by = _require_nonempty_text("activated_by", activated_by)
        evidence_json = self._prepare_drawdown_breach_evidence(
            activated_at=activated_at,
            result=result,
            snapshot=snapshot,
            risk_config=risk_config,
            high_water_mark=high_water_mark,
        )
        return self._mint_drawdown_breach_epoch_using_connection(
            conn,
            activated_at=activated_at,
            activated_by=activated_by,
            high_water_mark=high_water_mark,
            evidence_json=evidence_json,
        )

    def activate_kill_switch(
        self,
        *,
        activated_at: datetime,
        activated_by: str,
        reason: str,
    ) -> ControlEpochRecord:
        """Mints (or, on replay, verifies) the `control_epochs` row for
        one manual kill-switch activation. `activated_at` must be the
        activation command's own caller-supplied timestamp -- see
        `execution.kill_switch_file_boundary` -- never a fresh
        `datetime.now()` read here. Rejects a stale/out-of-order
        activation (an `activated_at` older than the most recently known
        `kill_switch` epoch) fail-closed via `StaleControlCommandError`."""
        _require_utc("activated_at", activated_at)
        activated_by = _require_nonempty_text("activated_by", activated_by)
        reason = _require_nonempty_text("reason", reason)
        evidence_json = _dumps(
            {"schema_version": 1, "cause_type": "kill_switch_file", "reason": reason}
        )
        with self._uow.transaction() as conn:
            self._reject_stale_activation(
                conn, control_type="kill_switch", activated_at=activated_at
            )
            return self._mint_control_epoch(
                conn,
                control_type="kill_switch",
                activated_at=activated_at,
                activated_by=activated_by,
                cause_type="kill_switch_file",
                evidence_json=evidence_json,
            )

    @staticmethod
    def _reject_stale_activation(
        conn: sqlite3.Connection, *, control_type: str, activated_at: datetime
    ) -> None:
        latest_row = conn.execute(
            "SELECT activated_at FROM control_epochs WHERE control_type = ? "
            "ORDER BY activated_at DESC LIMIT 1",
            (control_type,),
        ).fetchone()
        if latest_row is None:
            return
        latest_activated_at = _parse_utc("control_epochs.activated_at", latest_row["activated_at"])
        if activated_at < latest_activated_at:
            raise StaleControlCommandError(
                f"{control_type}: activated_at {activated_at!r} is older than the most recently "
                f"known epoch's activated_at {latest_activated_at!r} -- a stale or out-of-order "
                "activation command is rejected fail-closed"
            )

    @staticmethod
    def _verify_anchor_row_matches(
        conn: sqlite3.Connection,
        *,
        table: str,
        equity_column: str,
        event_id: str,
        record_equity: Decimal,
        record_scale: int,
    ) -> None:
        row = conn.execute(
            f"SELECT {equity_column}, money_scale FROM {table} WHERE event_id = ?", (event_id,)
        ).fetchone()
        if row is None:
            raise CapitalControlPersistenceInvariantError(
                f"{table}: no row for event_id {event_id!r} -- the supplied anchor record does "
                "not correspond to any persisted anchor event"
            )
        persisted_scale = _require_stored_scale(f"{table}.money_scale", row["money_scale"])
        persisted_equity = from_scaled_int(
            _require_stored_int(f"{table}.{equity_column}", row[equity_column]), persisted_scale
        )
        if persisted_scale != record_scale or persisted_equity != record_equity:
            raise CapitalControlPersistenceInvariantError(
                f"{table}: the persisted anchor event {event_id!r} disagrees with the supplied "
                "anchor record -- possible stale or fabricated evidence"
            )

    def _mint_control_epoch(
        self,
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

            # Recompute the deterministic identity from the row's own
            # persisted (control_type, activated_at) basis -- a row whose
            # own control_epoch_id no longer matches what its own content
            # would derive (e.g. an out-of-band UPDATE of activated_at
            # that bypassed the schema's immutable-identity trigger) is
            # corruption, never silently trusted as a valid replay target.
            existing_activated_at = _parse_utc(
                "control_epochs.activated_at", existing_epoch["activated_at"]
            )
            recomputed_id = build_control_epoch_id(
                existing_epoch["control_type"], existing_activated_at
            )
            if recomputed_id != existing_epoch["control_epoch_id"]:
                raise CapitalControlPersistenceInvariantError(
                    f"control_epochs row {existing_epoch['control_epoch_id']!r} does not match "
                    f"the deterministic id recomputed from its own persisted control_type/"
                    f"activated_at ({recomputed_id!r}) -- possible identity/basis corruption"
                )

            # Never trust the persisted evidence_hash column at face
            # value: re-parse the persisted evidence_json (duplicate-key
            # rejecting) and recompute its canonical hash, so a row whose
            # evidence_json was tampered independently of its evidence_hash
            # column is detected here, not silently accepted as a replay.
            try:
                recomputed_evidence_hash = _recompute_canonical_evidence_hash(
                    existing_causation["evidence_json"]
                )
            except ValueError as exc:
                raise CapitalControlPersistenceInvariantError(
                    f"control_epoch_causation_evidence row {control_epoch_id!r}: "
                    f"evidence_json does not parse as duplicate-key-free canonical JSON: {exc}"
                ) from exc
            if recomputed_evidence_hash != existing_causation["evidence_hash"]:
                raise CapitalControlPersistenceInvariantError(
                    f"control_epoch_causation_evidence row {control_epoch_id!r}: recomputed "
                    f"canonical evidence hash {recomputed_evidence_hash!r} disagrees with the "
                    f"persisted evidence_hash {existing_causation['evidence_hash']!r} -- "
                    "possible tampering"
                )

            if (
                existing_epoch["control_type"] != control_type
                or existing_activated_at != activated_at
                or existing_epoch["activated_by"] != activated_by
                or existing_causation["cause_type"] != cause_type
                or existing_causation["evidence_hash"] != evidence_hash
            ):
                raise ControlEpochConflictError(
                    f"control_epoch_id {control_epoch_id!r} already exists and disagrees with "
                    "the freshly requested mint"
                )
            return _row_to_control_epoch_record(existing_epoch)

        recorded_at = activated_at.isoformat()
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
        """Fail-closed deactivation targeting an explicit
        `control_epoch_id`: raises `ControlEpochNotFoundError` for an
        unknown epoch, `ControlEpochInvalidTimeRangeError` if
        `deactivated_at` precedes the epoch's own `activated_at`, and
        `ControlEpochConflictError` if it is already deactivated with a
        different `deactivated_at`/`operator`/`justification` -- a
        repeated call with all four identical is a pure no-op replay.
        Records one `operator_actions` audit row on first deactivation
        only."""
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
            return self._deactivate_epoch_row(
                conn,
                row,
                deactivated_at=deactivated_at,
                operator=operator,
                justification=justification,
            )

    def deactivate_active_kill_switch(
        self, *, deactivated_at: datetime, operator: str, justification: str
    ) -> ControlEpochRecord | None:
        """Atomically selects-and-deactivates the sole currently-active
        `kill_switch` control epoch inside one transaction -- this is the
        one store entry point `execution.kill_switch_file_boundary` must
        use for a DEACTIVATE command instead of composing
        `get_active_kill_switch_epoch()`/`get_latest_kill_switch_epoch()`
        with `deactivate_control_epoch()` across two separate store calls
        (two separate transactions), which would leave a genuine
        select-then-deactivate TOCTOU window for a concurrent activation.
        Returns `None` only when no `kill_switch` epoch has ever existed
        at all -- genuinely nothing to do. If the latest known epoch is
        already deactivated, this still verifies the request against it:
        an identical `deactivated_at` (and matching operator/
        justification) resolves idempotently to the same record; a
        genuinely different `deactivated_at` raises
        `ControlEpochConflictError` fail-closed rather than silently
        no-op'ing a request that disagrees with recorded history."""
        _require_utc("deactivated_at", deactivated_at)
        operator = _require_nonempty_text("operator", operator)
        justification = _require_nonempty_text("justification", justification)

        with self._uow.transaction() as conn:
            active_row = conn.execute(
                "SELECT * FROM control_epochs WHERE control_type = 'kill_switch' "
                "AND deactivated_at IS NULL ORDER BY activated_at DESC LIMIT 1"
            ).fetchone()
            if active_row is not None:
                return self._deactivate_epoch_row(
                    conn,
                    active_row,
                    deactivated_at=deactivated_at,
                    operator=operator,
                    justification=justification,
                )

            latest_row = conn.execute(
                "SELECT * FROM control_epochs WHERE control_type = 'kill_switch' "
                "ORDER BY activated_at DESC LIMIT 1"
            ).fetchone()
            if latest_row is None:
                return None
            return self._deactivate_epoch_row(
                conn,
                latest_row,
                deactivated_at=deactivated_at,
                operator=operator,
                justification=justification,
            )

    @staticmethod
    def _deactivate_epoch_row(
        conn: sqlite3.Connection,
        row: sqlite3.Row,
        *,
        deactivated_at: datetime,
        operator: str,
        justification: str,
    ) -> ControlEpochRecord:
        control_epoch_id = row["control_epoch_id"]
        action_type = _OPERATOR_ACTION_TYPE_BY_CONTROL_TYPE[row["control_type"]]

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
            action_row = conn.execute(
                "SELECT operator, justification FROM operator_actions WHERE target_table = "
                "'control_epochs' AND target_id = ? AND action_type = ? "
                "ORDER BY performed_at DESC LIMIT 1",
                (control_epoch_id, action_type),
            ).fetchone()
            if (
                action_row is None
                or action_row["operator"] != operator
                or action_row["justification"] != justification
            ):
                raise ControlEpochConflictError(
                    f"control_epoch_id {control_epoch_id!r} was already deactivated at "
                    f"{deactivated_at!r} by a different operator/justification than the "
                    "freshly requested replay"
                )
            return _row_to_control_epoch_record(row)

        activated_at = _parse_utc("control_epochs.activated_at", row["activated_at"])
        if deactivated_at < activated_at:
            raise ControlEpochInvalidTimeRangeError(
                f"deactivated_at {deactivated_at!r} precedes control_epochs row "
                f"{control_epoch_id!r}'s own activated_at {activated_at!r}"
            )

        # The operator_actions audit row is written *before* the
        # control_epochs UPDATE -- deliberately reversed from the more
        # obvious "update then audit" ordering. `phase_7d_v5`'s
        # `trg_control_epochs_deactivation_authorized` trigger requires a
        # matching, already-persisted operator_actions row to exist
        # before it permits a first (NULL -> value) deactivation UPDATE
        # to proceed at all -- so the audit row must already be visible
        # to that BEFORE UPDATE trigger's own subquery when the UPDATE
        # statement below executes. Both statements remain inside the
        # same Phase7BUnitOfWork transaction, so this ordering has no
        # atomicity or rollback implications: either both land or neither
        # does.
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
                deactivated_at.isoformat(),
            ),
        )
        conn.execute(
            "UPDATE control_epochs SET deactivated_at = ? WHERE control_epoch_id = ?",
            (deactivated_at.isoformat(), control_epoch_id),
        )
        updated_row = conn.execute(
            "SELECT * FROM control_epochs WHERE control_epoch_id = ?", (control_epoch_id,)
        ).fetchone()
        return _row_to_control_epoch_record(updated_row)

    # --- liquidation-batch prerequisites -------------------------------

    def mint_liquidation_batch_for_control_epoch(
        self, *, control_epoch_id: str
    ) -> LiquidationBatchRecord:
        """For a still-*active* `daily_loss_breach`/`drawdown_breach`
        control epoch, idempotently mints exactly one `liquidation_batches`
        row -- the immutable, non-dispatchable liquidation mandate itself.
        Mints nothing else (see module docstring for the full carry-
        forward: per-episode trigger/hold/safety-authorization creation
        against fresh, broker-grounded open-position evidence is the
        still-unbuilt, final trusted orchestrator's job). Raises
        `UnsupportedControlTypeForLiquidationError` for a `kill_switch`
        epoch, which never by itself mandates liquidation.

        The target epoch's `deactivated_at IS NULL` is checked *before*
        any existing-batch lookup, and applies identically to a genuinely
        new mint and to a replay of an already-existing batch alike --
        this is a strict, documented choice (the objective's offered
        alternative, atomically transitioning the batch to `COMPLETE` on
        a deactivated epoch, was not taken): this MINT entry point must
        never hand back an `OPEN`, dispatch-looking mandate for a control
        epoch that is no longer authorizing liquidation, even if that
        exact batch was validly minted earlier while the epoch was still
        active. Raises `ControlEpochNotActiveError` in that case. Use
        `get_liquidation_batch_for_control_epoch` for a pure historical
        read that never enforces this and never mints."""
        control_epoch_id = _require_nonempty_text("control_epoch_id", control_epoch_id)

        with self._uow.transaction() as conn:
            return self._mint_liquidation_batch_for_control_epoch_using_connection(
                conn, control_epoch_id=control_epoch_id
            )

    def _mint_liquidation_batch_for_control_epoch_using_connection(
        self, conn: sqlite3.Connection, *, control_epoch_id: str
    ) -> LiquidationBatchRecord:
        """Narrow internal primitive: identical body to
        `mint_liquidation_batch_for_control_epoch`, but assumes `conn`
        already has an active, caller-owned transaction. Exists so a
        trusted orchestrator can compose a liquidation-batch mint with
        other admission-table writes inside one retained transaction."""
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
        if epoch_row["deactivated_at"] is not None:
            raise ControlEpochNotActiveError(
                f"control_epoch_id {control_epoch_id!r} was deactivated at "
                f"{epoch_row['deactivated_at']!r} -- mint_liquidation_batch_for_control_epoch "
                "always requires the target epoch to be currently active, including a "
                "replay of an already-existing batch; use "
                "get_liquidation_batch_for_control_epoch for a historical, "
                "non-authorizing read"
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
            return _row_to_liquidation_batch_record(existing_batch)

        created_at_iso = self._now_iso()
        conn.execute(
            "INSERT INTO liquidation_batches "
            "(liquidation_batch_id, control_epoch_id, created_at, state) "
            "VALUES (?, ?, ?, 'OPEN')",
            (liquidation_batch_id, control_epoch_id, created_at_iso),
        )
        batch_row = conn.execute(
            "SELECT * FROM liquidation_batches WHERE liquidation_batch_id = ?",
            (liquidation_batch_id,),
        ).fetchone()
        return _row_to_liquidation_batch_record(batch_row)

    def get_liquidation_batch_for_control_epoch(
        self, *, control_epoch_id: str
    ) -> LiquidationBatchRecord | None:
        """Pure historical read: the `liquidation_batches` row minted for
        `control_epoch_id`, if any -- regardless of whether that epoch is
        still active. Never mints, never raises for a deactivated epoch,
        never requires the epoch to exist at all (returns `None` for an
        unknown `control_epoch_id` exactly like a never-minted one).
        Distinct from `mint_liquidation_batch_for_control_epoch`, which
        both mints and enforces the epoch is still active as a precondition
        of returning anything -- this method enforces neither."""
        control_epoch_id = _require_nonempty_text("control_epoch_id", control_epoch_id)
        liquidation_batch_id = build_liquidation_batch_id(control_epoch_id)
        row = self._uow.conn.execute(
            "SELECT * FROM liquidation_batches WHERE liquidation_batch_id = ?",
            (liquidation_batch_id,),
        ).fetchone()
        return None if row is None else _row_to_liquidation_batch_record(row)


def _canonical_money_scale(conn: sqlite3.Connection, table: str, *, requested: int) -> int:
    """Returns the single money_scale every row in `table` (an anchor
    series) shares: the scale of the most recent existing row, or
    `requested` (establishing it) if the series has no rows yet. Never
    lets a later caller silently pick a different storage scale for the
    same series -- the schema's own `trg_*_scale_canonical` triggers
    (phase7d_schema v2) enforce this identical invariant a second time at
    the database layer."""
    row = conn.execute(
        f"SELECT money_scale FROM {table} ORDER BY applied_order DESC LIMIT 1"
    ).fetchone()
    if row is None:
        if type(requested) is not int:
            raise CapitalControlInputError(f"money_scale must be an exact int, got {requested!r}")
        return requested
    return _require_stored_scale(f"{table}.money_scale", row["money_scale"])
