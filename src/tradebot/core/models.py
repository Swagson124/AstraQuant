"""Core domain models.

Bar, Order, Fill, Position, and their supporting enums. Signal is added in
Phase 5 (strategy framework), not preemptively.

Order/Fill/Position are broker-agnostic by design: fields and enum values
(OrderSide, OrderType, TimeInForce, OrderStatus) reflect standard brokerage
concepts, not Alpaca's API shape specifically. Alpaca-specific mapping
(e.g. translating Alpaca's own order-status strings to OrderStatus) lives
in brokers/alpaca/, never here — this is what lets a second broker be added
later without touching this file.
"""

from __future__ import annotations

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

    @model_validator(mode="after")
    def _validate(self) -> Position:
        if self.quantity == 0:
            raise ValueError(
                "Position.quantity must not be zero — a flat position is the "
                "absence of a Position, not a zero-quantity one"
            )
        if self.avg_entry_price <= 0:
            raise ValueError(
                f"Position.avg_entry_price must be positive, got {self.avg_entry_price}"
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
