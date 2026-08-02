"""Core domain models.

Bar, Order, Fill, Position, Signal, and their supporting enums.

Order/Fill/Position are broker-agnostic by design: fields and enum values
(OrderSide, OrderType, TimeInForce, OrderStatus) reflect standard brokerage
concepts, not Alpaca's API shape specifically. Alpaca-specific mapping
(e.g. translating Alpaca's own order-status strings to OrderStatus) lives
in brokers/alpaca/, never here — this is what lets a second broker be added
later without touching this file.

Signal is strategy-agnostic and, more importantly, sizing-and-broker-free
by design (D2/D3): it represents only a strategy's decision to enter or
exit a position, never a quantity, price, order type, or stop distance —
those are what the RiskManager (Phase 7) derives from a Signal, never what
a Signal carries itself. A Strategy that wanted to smuggle sizing into a
Signal would have nowhere to put it; the field doesn't exist here.
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.core.timeframe import Timeframe


class Bar(BaseModel):
    """A single OHLCV bar for one symbol and timeframe.

    start/end are always timezone-aware UTC (CLAUDE.md rule #6). is_partial
    marks a bar shorter than its timeframe's nominal_duration — this is
    expected at the end of a session-anchored equity session (see
    Timeframe's SESSION_OPEN docstring), and must never be dropped or
    treated as an error by anything that consumes bars.
    """

    model_config = ConfigDict(frozen=True)

    symbol: str
    timeframe: Timeframe
    start: datetime
    end: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    is_partial: bool = False

    @model_validator(mode="after")
    def _validate(self) -> Bar:
        for field_name, value in (("start", self.start), ("end", self.end)):
            if value.tzinfo is None or value.utcoffset() != timedelta(0):
                raise ValueError(f"Bar.{field_name} must be timezone-aware UTC, got {value!r}")
        if self.end <= self.start:
            raise ValueError(f"Bar.end ({self.end}) must be after Bar.start ({self.start})")
        for field_name, numeric_value in (
            ("open", self.open),
            ("high", self.high),
            ("low", self.low),
            ("close", self.close),
            ("volume", self.volume),
        ):
            if not math.isfinite(numeric_value):
                raise ValueError(f"Bar.{field_name} must be finite, got {numeric_value!r}")
        if self.high < max(self.open, self.close, self.low):
            raise ValueError(f"Bar.high ({self.high}) must be >= open/close/low")
        if self.low > min(self.open, self.close, self.high):
            raise ValueError(f"Bar.low ({self.low}) must be <= open/close/high")
        if self.volume < 0:
            raise ValueError(f"Bar.volume must be >= 0, got {self.volume}")
        return self


class OrderSide(StrEnum):
    """Direction of an order."""

    BUY = "buy"
    SELL = "sell"


class OrderType(StrEnum):
    """Standard order types. Not every broker/asset-class combination
    supports every value — e.g. Alpaca crypto has no STOP or TRAILING_STOP
    (PROJECT.md §11); that's an execution-layer/broker concern, not modeled
    as a restriction here."""

    MARKET = "market"
    LIMIT = "limit"
    STOP = "stop"
    STOP_LIMIT = "stop_limit"
    TRAILING_STOP = "trailing_stop"


class TimeInForce(StrEnum):
    """Standard time-in-force values."""

    DAY = "day"
    GTC = "gtc"
    OPG = "opg"
    CLS = "cls"
    IOC = "ioc"
    FOK = "fok"


class OrderStatus(StrEnum):
    """Our own reduced order lifecycle — not any single broker's status
    vocabulary. Each broker implementation maps its native statuses onto
    this set."""

    PENDING_SUBMIT = "pending_submit"
    SUBMITTED = "submitted"
    HELD = "held"
    """A contingent child order (e.g. an OTO stop-loss leg) accepted by the
    broker but not yet live/workable because its parent hasn't reached the
    fill condition that activates it. Nonterminal. Distinct from SUBMITTED
    (a working order) — conflating the two was Phase 7's own Step 0
    empirical spike finding (2026-07-19): Alpaca reports a held OTO child
    with its own real status value, not as an ordinary open order."""
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    PENDING_CANCEL = "pending_cancel"
    CANCELED = "canceled"
    REJECTED = "rejected"
    EXPIRED = "expired"

    @property
    def is_terminal(self) -> bool:
        """True once no further state transition is possible."""
        return self in _TERMINAL_ORDER_STATUSES


_TERMINAL_ORDER_STATUSES = frozenset(
    {OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.REJECTED, OrderStatus.EXPIRED}
)


class Order(BaseModel):
    """A trading order, broker-agnostic.

    Frozen, like Bar: a state transition (e.g. SUBMITTED -> FILLED) produces
    a new Order via `.model_copy(update={...})`, not in-place mutation. This
    makes every lifecycle transition an explicit, independently-validated
    step — important for the order manager and reconciliation, which must
    reason about "the order as it was" vs. "the order as the broker now
    reports it" as distinct values, not a single mutable object.

    client_order_id is assigned once, deterministically, by the order
    manager (not here) — see execution/ — and is what makes retries after a
    network error idempotent (CLAUDE.md rule #9): re-deriving the same ID
    for the same logical decision means a broker's own
    duplicate-client-order-id rejection becomes the safety net, not
    something this model enforces.
    """

    model_config = ConfigDict(frozen=True)

    client_order_id: str
    symbol: str
    side: OrderSide
    quantity: float
    order_type: OrderType
    time_in_force: TimeInForce
    status: OrderStatus = OrderStatus.PENDING_SUBMIT
    limit_price: float | None = None
    stop_price: float | None = None
    broker_order_id: str | None = None
    filled_quantity: float = 0.0
    filled_avg_price: float | None = None
    submitted_at: datetime | None = None
    updated_at: datetime | None = None

    @model_validator(mode="after")
    def _validate(self) -> Order:
        if not self.client_order_id.strip():
            raise ValueError("Order.client_order_id must not be empty")
        if self.quantity <= 0:
            raise ValueError(f"Order.quantity must be positive, got {self.quantity}")
        if self.order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT) and self.limit_price is None:
            raise ValueError(f"Order.limit_price is required for order_type={self.order_type}")
        if self.order_type in (OrderType.STOP, OrderType.STOP_LIMIT) and self.stop_price is None:
            raise ValueError(f"Order.stop_price is required for order_type={self.order_type}")
        if self.limit_price is not None and self.limit_price <= 0:
            raise ValueError(f"Order.limit_price must be positive, got {self.limit_price}")
        if self.stop_price is not None and self.stop_price <= 0:
            raise ValueError(f"Order.stop_price must be positive, got {self.stop_price}")
        if self.filled_quantity < 0:
            raise ValueError(f"Order.filled_quantity must be >= 0, got {self.filled_quantity}")
        if self.filled_quantity > self.quantity:
            raise ValueError(
                f"Order.filled_quantity ({self.filled_quantity}) "
                f"cannot exceed quantity ({self.quantity})"
            )
        return self


class Fill(BaseModel):
    """A single fill (partial or full) against an order."""

    model_config = ConfigDict(frozen=True)

    client_order_id: str
    fill_id: str
    symbol: str
    side: OrderSide
    quantity: float
    price: float
    filled_at: datetime

    @model_validator(mode="after")
    def _validate(self) -> Fill:
        if self.filled_at.tzinfo is None or self.filled_at.utcoffset() != timedelta(0):
            raise ValueError(f"Fill.filled_at must be timezone-aware UTC, got {self.filled_at!r}")
        if self.quantity <= 0:
            raise ValueError(f"Fill.quantity must be positive, got {self.quantity}")
        if self.price <= 0:
            raise ValueError(f"Fill.price must be positive, got {self.price}")
        return self


class Position(BaseModel):
    """A held position for one symbol, as reported by the broker.

    The broker is always the source of truth for positions (CLAUDE.md rule
    #5) — this model represents that reported truth, not a locally-derived
    calculation. quantity may be negative to represent a short; whether
    shorting is actually permitted for a given symbol/strategy is a risk/
    policy decision (SPEC.md, Phase 6/7), not something this model enforces.
    A flat (zero) position is the absence of a Position, not a
    zero-quantity one.
    """

    model_config = ConfigDict(frozen=True)

    symbol: str
    quantity: float
    avg_entry_price: float
    current_price: float

    @model_validator(mode="after")
    def _validate(self) -> Position:
        if not math.isfinite(self.quantity):
            raise ValueError(f"Position.quantity must be finite, got {self.quantity}")
        if not math.isfinite(self.avg_entry_price):
            raise ValueError(
                "Position.avg_entry_price must be finite, " f"got {self.avg_entry_price}"
            )
        if self.quantity == 0:
            raise ValueError(
                "Position.quantity must not be zero — a flat position is the "
                "absence of a Position, not a zero-quantity one"
            )
        if self.avg_entry_price <= 0:
            raise ValueError(
                f"Position.avg_entry_price must be positive, got {self.avg_entry_price}"
            )
        if not math.isfinite(self.current_price) or self.current_price <= 0:
            raise ValueError(
                "Position.current_price must be finite and positive, " f"got {self.current_price}"
            )
        return self


class AccountInfo(BaseModel):
    """A broker-agnostic account snapshot.

    Every broker implementation of BrokerInterface.get_account() returns
    this same shape — no Alpaca-specific fields (e.g. Alpaca's
    pattern_day_trader flag) leak in here; a broker maps its own account
    representation onto this model internally.
    """

    model_config = ConfigDict(frozen=True)

    account_id: str
    is_active: bool
    is_trading_blocked: bool
    currency: str
    cash: float
    equity: float
    buying_power: float

    @model_validator(mode="after")
    def _validate(self) -> AccountInfo:
        if not self.account_id.strip():
            raise ValueError("AccountInfo.account_id must not be empty")
        if not self.currency.strip():
            raise ValueError("AccountInfo.currency must not be empty")
        if self.cash < 0:
            raise ValueError(f"AccountInfo.cash must be >= 0, got {self.cash}")
        if self.equity < 0:
            raise ValueError(f"AccountInfo.equity must be >= 0, got {self.equity}")
        if self.buying_power < 0:
            raise ValueError(f"AccountInfo.buying_power must be >= 0, got {self.buying_power}")
        return self


class SignalAction(StrEnum):
    """What a Strategy is deciding to do — direction and intent, nothing
    more. ENTER_SHORT/EXIT_SHORT are unused by any current strategy
    (SPEC.md's initial 5 are long-only), but shorting policy is an open
    PROJECT.md question; this vocabulary doesn't preempt that answer."""

    ENTER_LONG = "enter_long"
    EXIT_LONG = "exit_long"
    ENTER_SHORT = "enter_short"
    EXIT_SHORT = "exit_short"


class Signal(BaseModel):
    """A strategy's decision to enter or exit a position — nothing about
    how large, at what price, or through which broker. See module
    docstring: those fields don't exist here by design (D2/D3), not by
    convention a Strategy could work around.

    decision_time shares its name and semantics with
    execution.order_manager.OrderRequest.decision_time — it is the
    triggering bar's close, and becomes that exact value once Phase 7
    risk sizing turns this Signal into an order.
    """

    model_config = ConfigDict(frozen=True)

    strategy_id: str
    symbol: str
    timeframe: Timeframe
    action: SignalAction
    decision_time: datetime
    reason: str | None = None
    """Human-readable rationale (e.g. "close > mean + 1.5 sigma"), for
    logging/audit only (CLAUDE.md D7) — never evaluated by anything."""

    @model_validator(mode="after")
    def _validate(self) -> Signal:
        if not self.strategy_id.strip():
            raise ValueError("Signal.strategy_id must not be empty")
        if not self.symbol.strip():
            raise ValueError("Signal.symbol must not be empty")
        if self.decision_time.tzinfo is None or self.decision_time.utcoffset() != timedelta(0):
            raise ValueError(
                f"Signal.decision_time must be timezone-aware UTC, got {self.decision_time!r}"
            )
        return self
