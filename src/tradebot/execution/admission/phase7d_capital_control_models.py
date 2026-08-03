"""Typed inputs/outputs and domain exceptions for
tradebot.execution.admission.phase7d_capital_control_store.

Plain typed containers only, mirroring phase7b_signal_intake_models.py's
own convention: no custom cross-field validators here beyond what pydantic
gives for free -- the store's own replay-conflict invariants are enforced
by explicit comparison in phase7d_capital_control_store.py, not here.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict

ControlEpochType = Literal["daily_loss_breach", "drawdown_breach", "kill_switch"]
DailyBaselineBasis = Literal["SESSION_ROLLOVER", "ACCOUNT_ACTIVITY_ADJUSTMENT"]
HighWaterMarkBasis = Literal["INITIALIZE", "NEW_EQUITY_HIGH", "ACCOUNT_ACTIVITY_ADJUSTMENT"]


class DailyBaselineRecord(BaseModel):
    """One `daily_baseline_events` row: the exact absolute daily-loss
    baseline anchor resulting after applying it -- never a delta."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: str
    applied_order: int
    trading_day: str
    baseline_equity: Decimal
    money_scale: int
    account_snapshot_identity: str
    basis: DailyBaselineBasis
    source_activity_id: str | None
    recorded_at: datetime


class HighWaterMarkRecord(BaseModel):
    """One `high_water_mark_events` row: the exact absolute drawdown
    high-water-mark anchor resulting after applying it."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: str
    applied_order: int
    high_water_mark_equity: Decimal
    money_scale: int
    account_snapshot_identity: str
    basis: HighWaterMarkBasis
    source_activity_id: str | None
    recorded_at: datetime


class AccountActivityAdjustmentResult(BaseModel):
    """The two anchor rows one broker account-activity's adjustment
    produced, applied atomically."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    daily_baseline: DailyBaselineRecord
    high_water_mark: HighWaterMarkRecord


class ControlEpochRecord(BaseModel):
    """One `control_epochs` row."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    control_epoch_id: str
    control_type: ControlEpochType
    activated_at: datetime
    deactivated_at: datetime | None
    activated_by: str | None


class LiquidationBatchRecord(BaseModel):
    """One `liquidation_batches` row -- the immutable liquidation mandate
    a `daily_loss_breach`/`drawdown_breach` control epoch authorizes.
    Deliberately carries no member/HSA data: this store mints only the
    non-dispatchable batch/mandate itself; reconciling it against fresh,
    broker-grounded open-position evidence and minting per-episode
    triggers/holds/safety-authorizations is the still-unbuilt, final
    trusted orchestrator's job (see
    `Phase7DCapitalControlStore.mint_liquidation_batch_for_control_epoch`'s
    own docstring for the full carry-forward)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    liquidation_batch_id: str
    control_epoch_id: str
    created_at: datetime
    state: Literal["OPEN", "COMPLETE"]


class CapitalControlError(Exception):
    """Base class for every domain exception this module raises. Never
    raised directly."""


class CapitalControlInputError(CapitalControlError):
    """Raised when a caller-supplied argument cannot become valid store
    input, before any database access."""


class DailyBaselineConflictError(CapitalControlError):
    """Raised when an already-persisted `daily_baseline_events` rollover
    row for a trading_day disagrees with freshly supplied values."""


class DailyBaselineNotInitializedError(CapitalControlError):
    """Raised when an account-activity adjustment is requested before any
    daily baseline has ever been initialized."""


class HighWaterMarkNotInitializedError(CapitalControlError):
    """Raised when an account-activity adjustment is requested before the
    high-water mark has ever been initialized."""


class AccountActivityAdjustmentConflictError(CapitalControlError):
    """Raised when an already-persisted account-activity adjustment for a
    given `activity_id` disagrees with freshly recomputed expected
    values."""


class AccountActivityNotFoundError(CapitalControlError):
    """Raised when `apply_account_activity_adjustment` is given an
    `activity_id` with no matching, already-persisted
    `account_activity_applications` row. This store never accepts a
    caller-supplied adjustment amount -- only a reference to an amount
    some other, earlier, idempotent write already committed."""


class ControlEpochConflictError(CapitalControlError):
    """Raised when an already-persisted `control_epochs`/
    `control_epoch_causation_evidence` row disagrees with a freshly
    requested mint or deactivation."""


class ControlEpochNotFoundError(CapitalControlError):
    """Raised when a caller references a `control_epoch_id` that does not
    exist."""


class ControlEpochNotActiveError(CapitalControlError):
    """Raised when new liquidation-batch work is requested against a
    control epoch that has already been deactivated -- a deactivated
    epoch can never authorize *new* liquidation work, even if it was
    active when the underlying breach occurred. An already-minted batch
    for a since-deactivated epoch remains readable/replayable as an
    immutable historical record; only a genuinely new mint is refused."""


class ControlEpochInvalidTimeRangeError(CapitalControlError):
    """Raised when a requested `deactivated_at` precedes the epoch's own
    `activated_at` -- an epoch can never be deactivated before it began."""


class StaleControlCommandError(CapitalControlError):
    """Raised when an activation command's `activated_at` is older than
    the most recently known epoch of the same `control_type` -- a stale
    or out-of-order command (e.g. a kill-switch file re-applied after a
    newer one already superseded it) is rejected fail-closed rather than
    minting a second, out-of-order epoch alongside a newer one."""


class UnsupportedControlTypeForLiquidationError(CapitalControlError):
    """Raised when a liquidation batch is requested for a control epoch
    whose control_type never mandates liquidation (`kill_switch` alone --
    see `risk.control_state`'s own docstring)."""


class BreachEvidenceMismatchError(CapitalControlError):
    """Raised when a caller-supplied `DailyLossResult`/`DrawdownResult`
    does not match the canonical result this store independently
    recomputes from the caller-supplied snapshot/risk_config/anchor, or
    when the supplied anchor record disagrees with what is actually
    persisted -- an arbitrary or stale string/Decimal can never mint a
    control epoch."""


class CapitalControlPersistenceInvariantError(CapitalControlError):
    """Raised when persisted evidence this store depends on is not in a
    state application logic can safely reconcile -- a partially-written
    atomic co-creation, or a row this store just wrote inside the current
    transaction that disagrees with what was requested."""
