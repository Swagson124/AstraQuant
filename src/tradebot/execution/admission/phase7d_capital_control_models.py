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


class LiquidationBatchMemberRecord(BaseModel):
    """One reconciled open `position_episodes` row's liquidation
    prerequisites: its dedicated trigger, integrity hold, and safety
    authorization -- everything the objective requires except
    `safety_consumption_evidence` itself, which requires a live
    broker/exposure-ledger verifier this store does not have (see
    `Phase7DCapitalControlStore.mint_liquidation_batch_for_control_epoch`'s
    own docstring)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    position_episode_id: str
    symbol: str
    strategy_id: str
    trigger_key: str
    hold_id: str
    safety_authorization_id: str


class LiquidationBatchRecord(BaseModel):
    """One `liquidation_batches` row plus every reconciled member it
    covers."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    liquidation_batch_id: str
    control_epoch_id: str
    created_at: datetime
    state: Literal["OPEN", "COMPLETE"]
    members: tuple[LiquidationBatchMemberRecord, ...]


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


class ControlEpochConflictError(CapitalControlError):
    """Raised when an already-persisted `control_epochs`/
    `control_epoch_causation_evidence` row disagrees with a freshly
    requested mint or deactivation."""


class ControlEpochNotFoundError(CapitalControlError):
    """Raised when a caller references a `control_epoch_id` that does not
    exist."""


class UnsupportedControlTypeForLiquidationError(CapitalControlError):
    """Raised when a liquidation batch is requested for a control epoch
    whose control_type never mandates liquidation (`kill_switch` alone --
    see `risk.control_state`'s own docstring)."""


class CapitalControlPersistenceInvariantError(CapitalControlError):
    """Raised when persisted evidence this store depends on is not in a
    state application logic can safely reconcile -- a partially-written
    atomic co-creation, or a row this store just wrote inside the current
    transaction that disagrees with what was requested."""
