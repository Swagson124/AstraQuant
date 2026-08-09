"""PortfolioLedger: the backtest simulator's own source of truth for cash,
FIFO lots, and realized P&L (Phase 8 Task 3).

Mirrors a real broker's shape at its two read boundaries -- ``account_info()``
returns the same ``AccountInfo`` a live broker adapter would, ``positions()``
the same ``Position`` tuple -- so nothing downstream (metrics, artifacts) can
tell a simulated account from a real one.

Every cash/price/quantity/commission/notional figure this ledger stores or
combines is a plain Python ``int``, scaled by exactly ``MAX_SUPPORTED_SCALE``
(8) fractional places -- the exact signed-64-bit domain
``core.scaled_decimal`` already defines for persisted money/quantity/price.
No ``Decimal`` arithmetic, comparison, division, or ``quantize`` ever runs on
a caller-supplied value before that value has been proven to lie in this
domain (finite, non-subclass, at most 8 fractional digits, magnitude bounded
to fit a signed 64-bit integer); ``core.scaled_decimal.to_scaled_int``/
``from_scaled_int`` are the only conversion points, and both read a Decimal's
own ``(sign, digits, exponent)`` tuple directly rather than performing a
context-consulting operation, so a hostile ambient ``decimal`` context (low
precision, non-default rounding, or trapped ``Inexact``/``Rounded``) can
never influence a result. A float only ever reappears at a public read
boundary (``account_info()``, ``positions()``, ``RoundTripTrade``/
``EquityPoint`` construction), built from an already-scaled integer via
``from_scaled_int`` -- never from arithmetic performed directly on a float.

``apply_fill``/``mark`` never trust their own caller's ``Fill``/``Bar``/
``BacktestConfig`` instance at face value: each is re-derived through
ordinary validated construction from its own dumped fields first (defeating
an unsafe ``model_construct``/``model_copy(update=...)`` bypass), and a
fill's price/quantity and a bar's close additionally require a genuine
built-in, finite, positive ``float`` -- Fill's own validator lets NaN/
Infinity through (its check is ``price <= 0``, which is ``False`` for both),
so this module re-checks ``math.isfinite`` itself before ever converting to
Decimal.

FIFO lots are tracked per (strategy_id, symbol) -- a fill's own ``Fill``
model carries no strategy_id, so ``apply_fill`` takes it as an explicit
keyword argument -- so two strategies trading the same symbol never share or
cross-match each other's round trips; oversell/insufficient-lot checks are
scoped the same way. ``positions()`` then aggregates across strategies by
symbol only, since a real broker has no strategy dimension.

A BUY fill's notional is the exact integer product of its scaled price and
quantity, divided by the unit scale with CEIL (never favorable to the
trader); a SELL fill's notional uses FLOOR. A single SELL fill that closes
more than one FIFO lot (or a lot larger than the sell) allocates that fill's
already-rounded notional and commission, and each matched lot's own
already-rounded entry notional and entry commission, across the matched
quantities by plain integer quotient -- every share but the last takes the
floor share, and the last takes whatever remains -- so every split always
sums back to its original total exactly, with no drift, regardless of how
many pieces it is cut into.

Every mutating call (``apply_fill``, ``mark``) validates and computes an
entire plan on local values first and mutates never until every derived
value -- including every ``RoundTripTrade`` this fill produces, each
independently pydantic-validated, and each round trip's ``realized_pnl``
bounded to the signed-64-bit money domain via ``from_scaled_int`` -- has
been built and proven valid: a rejected fill or bar leaves the ledger
(cash, lots, round-trip-trade history, applied-fill-id history, and clock)
exactly as it was.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.models import EquityPoint, RoundTripTrade
from tradebot.core.models import AccountInfo, Bar, Fill, OrderSide, Position
from tradebot.core.scaled_decimal import (
    MAX_SCALED_INT,
    MAX_SUPPORTED_SCALE,
    MIN_SCALED_INT,
    RoundingDirection,
    from_scaled_int,
    to_scaled_int,
)

_UNIT_SCALE = 10**MAX_SUPPORTED_SCALE
"""One whole unit, expressed in ``MAX_SUPPORTED_SCALE``-scaled integer
terms -- the divisor every price*quantity -> notional conversion uses."""


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


def _require_exact_scale(name: str, value: Decimal, scale: int) -> None:
    """Cheaply reject a Decimal with more than `scale` fractional digits,
    reading its own (sign, digits, exponent) tuple directly -- never `10 **
    exponent` or a context-consulting comparison -- before any arithmetic on
    it ever runs (mirrors backtest.config._canonicalize_bounded_decimal)."""
    _sign, digits, exponent = value.as_tuple()
    if all(digit == 0 for digit in digits):
        return
    if -exponent > scale:
        raise ValueError(f"{name} must have at most {scale} fractional digits, got {value!r}")


def _float_to_scaled_units(name: str, value: object, scale: int) -> int:
    """Convert a genuine, finite, positive built-in `float` to a
    `scale`-scaled integer, exactly: `Decimal(str(value))` reads the float's
    own shortest round-tripping decimal representation (never a
    context-consulting operation), `_require_exact_scale` rejects it outright
    if that representation needs more than `scale` fractional digits, and
    `to_scaled_int` -- itself context-independent and bounded to a signed
    64-bit integer -- performs the (now always exact, remainder-free)
    conversion."""
    if type(value) is not float:
        raise ValueError(f"{name} must be a built-in float, got {type(value).__name__}")
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite float, got {value!r}")
    decimal_value = Decimal(str(value))
    _require_exact_scale(name, decimal_value, scale)
    return to_scaled_int(decimal_value, scale, RoundingDirection.FLOOR)


def _commission_to_scaled_units(value: object) -> int:
    """Convert a genuine, finite, non-negative, non-subclass built-in
    `Decimal` commission to `MAX_SUPPORTED_SCALE`-scaled integer units,
    exactly -- rejecting a Decimal subclass, a non-finite value, a negative
    or negative-zero sign, more than `MAX_SUPPORTED_SCALE` fractional
    digits, or a magnitude that would overflow a signed 64-bit integer,
    before any arithmetic on it ever runs."""
    if type(value) is not Decimal:
        raise ValueError(f"commission must be an exact Decimal, got {type(value).__name__}")
    if not value.is_finite():
        raise ValueError(f"commission must be finite, got {value!r}")
    if value.as_tuple().sign:
        raise ValueError(f"commission must be >= 0, got {value!r}")
    _require_exact_scale("commission", value, MAX_SUPPORTED_SCALE)
    return to_scaled_int(value, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR)


def _ceil_div(numerator: int, denominator: int) -> int:
    """Exact ceiling division of two non-negative Python ints -- plain
    integer arithmetic, never Decimal, so it cannot be influenced by the
    ambient Decimal context."""
    return -(-numerator // denominator)


def _require_cash_in_domain(cash_after: int, fill_id: str) -> None:
    """Reject a would-be resulting cash balance atomically, before any
    ledger state is mutated: negative (the existing business rule -- this
    ledger never goes into debt) or, independently, outside the signed
    64-bit `[MIN_SCALED_INT, MAX_SCALED_INT]` money domain `from_scaled_int`
    itself would reject. Plain Python `int` comparison never overflows, so
    this check runs (and can reject) before the caller ever passes
    `cash_after` to `from_scaled_int` -- unlike the caller committing it to
    `self._cash` first and only discovering the violation later, at the
    next `account_info()`/`mark()` read."""
    if cash_after < 0:
        raise ValueError(f"apply_fill: fill {fill_id!r} would leave cash negative ({cash_after!r})")
    if not (MIN_SCALED_INT <= cash_after <= MAX_SCALED_INT):
        raise ValueError(
            f"apply_fill: fill {fill_id!r} would leave cash {cash_after!r} outside the "
            f"signed 64-bit money domain [{MIN_SCALED_INT!r}, {MAX_SCALED_INT!r}]"
        )


def _require_canonical_string(name: str, value: object) -> str:
    """Reject anything but a genuine, non-empty, built-in `str` that is
    already its own stripped form -- an empty/whitespace or
    noncanonical (leading/trailing-whitespace) identity must never enter
    the ledger, e.g. as a dict key or a `Position.symbol`."""
    if type(value) is not str or not value or value != value.strip():
        raise ValueError(
            f"{name} must be a non-empty, canonical (unstripped-equal) string, got {value!r}"
        )
    return value


@dataclass(frozen=True)
class _Lot:
    """One open FIFO lot. Immutable: a partial SELL match produces a new
    `_Lot` (see `_plan_sell`), it never mutates an existing one -- so a
    lot's replacement is only ever visible after the SELL that produced it
    has been fully validated and committed."""

    quantity_units: int
    entry_price_units: int
    entry_time: datetime
    entry_notional_units: int
    entry_commission_units: int


class PortfolioLedger:
    """Exact cash, FIFO lot, and round-trip-trade accounting for one
    backtest run. See module docstring for the accounting model."""

    def __init__(self, config: BacktestConfig) -> None:
        if type(config) is not BacktestConfig:
            raise ValueError(f"PortfolioLedger: config must be a BacktestConfig, got {config!r}")
        config = BacktestConfig.model_validate(config.model_dump(warnings=False))
        self._currency = config.currency
        self._cash = to_scaled_int(
            config.starting_cash, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR
        )
        self._lots: dict[tuple[str, str], list[_Lot]] = {}
        self._marks: dict[str, int] = {}
        self._symbol_times: dict[str, datetime] = {}
        self._seen_fill_ids: set[str] = set()
        self._applied_fill_ids: list[str] = []
        self._round_trip_trades: list[RoundTripTrade] = []
        self._clock: datetime | None = None

    @property
    def round_trip_trades(self) -> tuple[RoundTripTrade, ...]:
        """Every completed round trip this ledger has produced, in the
        stable order they were applied."""
        return tuple(self._round_trip_trades)

    @property
    def applied_fill_ids(self) -> tuple[str, ...]:
        """Every fill_id this ledger has accepted, in stable application
        order."""
        return tuple(self._applied_fill_ids)

    def apply_fill(
        self, fill: Fill, commission: Decimal, *, strategy_id: str
    ) -> tuple[RoundTripTrade, ...]:
        if type(fill) is not Fill:
            raise ValueError(f"apply_fill: fill must be a Fill, got {type(fill).__name__}")
        fill = Fill.model_validate(fill.model_dump(warnings=False))
        _require_canonical_string("apply_fill: strategy_id", strategy_id)
        _require_canonical_string("apply_fill: fill.client_order_id", fill.client_order_id)
        _require_canonical_string("apply_fill: fill.fill_id", fill.fill_id)
        _require_canonical_string("apply_fill: fill.symbol", fill.symbol)
        commission_units = _commission_to_scaled_units(commission)
        _require_utc("apply_fill.fill.filled_at", fill.filled_at)
        if fill.fill_id in self._seen_fill_ids:
            raise ValueError(f"apply_fill: duplicate fill_id {fill.fill_id!r}")
        # Per-symbol chronology, exactly like `mark` (Finding 1 remediation):
        # two symbols' bars ending at the same merged timestamp fill at that
        # timestamp's own bar-open, which can legitimately precede a mark
        # already committed for a *different* symbol -- rejecting on the
        # global high-water clock would wrongly block that valid fill.
        # `self._clock` itself only ever moves forward (see below) and stays
        # the account-wide non-regressing clock `account_info` reads.
        previous_symbol_time = self._symbol_times.get(fill.symbol)
        if previous_symbol_time is not None and fill.filled_at < previous_symbol_time:
            raise ValueError(
                f"apply_fill: fill.filled_at {fill.filled_at!r} precedes the prior "
                f"{fill.symbol!r} event {previous_symbol_time!r}"
            )

        price_units = _float_to_scaled_units(
            "apply_fill.fill.price", fill.price, MAX_SUPPORTED_SCALE
        )
        quantity_units = _float_to_scaled_units(
            "apply_fill.fill.quantity", fill.quantity, MAX_SUPPORTED_SCALE
        )
        product_units = price_units * quantity_units
        key = (strategy_id, fill.symbol)

        if fill.side is OrderSide.BUY:
            notional_units = _ceil_div(product_units, _UNIT_SCALE)
            cash_after = self._cash - notional_units - commission_units
            _require_cash_in_domain(cash_after, fill.fill_id)
            aggregate_symbol_quantity = quantity_units + sum(
                lot.quantity_units
                for (_existing_strategy, existing_symbol), existing_lots in self._lots.items()
                if existing_symbol == fill.symbol
                for lot in existing_lots
            )
            if aggregate_symbol_quantity > MAX_SCALED_INT:
                raise ValueError(
                    f"apply_fill: aggregate open quantity for symbol {fill.symbol!r} would "
                    f"exceed the signed 64-bit scaled domain ({aggregate_symbol_quantity!r})"
                )
            new_lot = _Lot(
                quantity_units=quantity_units,
                entry_price_units=price_units,
                entry_time=fill.filled_at,
                entry_notional_units=notional_units,
                entry_commission_units=commission_units,
            )
            self._cash = cash_after
            self._lots.setdefault(key, []).append(new_lot)
            round_trips: tuple[RoundTripTrade, ...] = ()
        elif fill.side is OrderSide.SELL:
            lots = self._lots.get(key, [])
            available_units = sum(lot.quantity_units for lot in lots)
            if quantity_units > available_units:
                raise ValueError(
                    f"apply_fill: oversell for strategy_id={strategy_id!r} symbol={fill.symbol!r}: "
                    f"requested {quantity_units!r}, available {available_units!r}"
                )
            notional_units = product_units // _UNIT_SCALE
            trades, final_lots = _plan_sell(
                strategy_id,
                fill.symbol,
                lots,
                fill,
                price_units,
                quantity_units,
                notional_units,
                commission_units,
            )
            cash_after = self._cash + notional_units - commission_units
            _require_cash_in_domain(cash_after, fill.fill_id)
            self._cash = cash_after
            if final_lots:
                self._lots[key] = final_lots
            else:
                self._lots.pop(key, None)
            self._round_trip_trades.extend(trades)
            round_trips = trades
        else:
            raise ValueError(f"apply_fill: unsupported fill.side {fill.side!r}")

        self._seen_fill_ids.add(fill.fill_id)
        self._applied_fill_ids.append(fill.fill_id)
        self._symbol_times[fill.symbol] = fill.filled_at
        if self._clock is None or fill.filled_at > self._clock:
            self._clock = fill.filled_at
        return round_trips

    def preflight_bar(self, fills: Sequence[tuple[Fill, Decimal, str]], bar: Bar) -> None:
        """Read-only: raises exactly what applying `fills` (in this exact
        order, each an explicit `(fill, commission, strategy_id)` tuple) via
        `apply_fill`, followed by `mark(bar)`, would raise against this
        ledger's *current* state -- without mutating this ledger, or
        anything it has ever returned, in any way. This is what lets a
        caller (`SimulatedExecutionHandler.on_bar`) prove an entire bar's
        fill-then-mark sequence -- including any equity-overflow condition
        that only arises from *this* bar's own prospective fills, not from
        this ledger's state before them -- will succeed before committing a
        single fill. Repeating the identical `apply_fill`/`mark` calls for
        real immediately afterward, against this same still-unmutated
        ledger, cannot then newly fail: nothing about this ledger's state
        changes between this call and that repeat in a single-threaded run
        (see module docstring)."""
        scratch = self._clone_state()
        for fill, commission, strategy_id in fills:
            scratch.apply_fill(fill, commission, strategy_id=strategy_id)
        scratch.mark(bar)

    def _clone_state(self) -> PortfolioLedger:
        """A cheap, independent copy of this ledger's own mutable internal
        state -- every dict/list/set copied one level deep; every value
        those containers hold (frozen dataclasses/pydantic models, plain
        ints/strings) is reused by reference since none of them is ever
        mutated in place -- used only by `preflight_bar`'s scratch run.
        Mutating the clone can never touch `self`."""
        clone = object.__new__(PortfolioLedger)
        clone._currency = self._currency
        clone._cash = self._cash
        clone._lots = {key: list(lots) for key, lots in self._lots.items()}
        clone._marks = dict(self._marks)
        clone._symbol_times = dict(self._symbol_times)
        clone._seen_fill_ids = set(self._seen_fill_ids)
        clone._applied_fill_ids = list(self._applied_fill_ids)
        clone._round_trip_trades = list(self._round_trip_trades)
        clone._clock = self._clock
        return clone

    def mark(self, bar: Bar) -> EquityPoint:
        if type(bar) is not Bar:
            raise ValueError(f"mark: bar must be a Bar, got {type(bar).__name__}")
        bar = Bar.model_validate(bar.model_dump(warnings=False))
        _require_canonical_string("mark: bar.symbol", bar.symbol)
        _require_utc("mark.bar.end", bar.end)
        previous_symbol_time = self._symbol_times.get(bar.symbol)
        if previous_symbol_time is not None and bar.end < previous_symbol_time:
            raise ValueError(
                f"mark: bar.end {bar.end!r} precedes the prior {bar.symbol!r} event "
                f"{previous_symbol_time!r}"
            )
        close_units = _float_to_scaled_units("mark.bar.close", bar.close, MAX_SUPPORTED_SCALE)
        equity_units = self._cash + self._unrealized_value_units({bar.symbol: close_units})
        point = EquityPoint(
            at=bar.end,
            cash=from_scaled_int(self._cash, MAX_SUPPORTED_SCALE),
            equity=from_scaled_int(equity_units, MAX_SUPPORTED_SCALE),
        )
        self._marks[bar.symbol] = close_units
        self._symbol_times[bar.symbol] = bar.end
        if self._clock is None or bar.end > self._clock:
            self._clock = bar.end
        return point

    def _unrealized_value_units(self, overrides: dict[str, int] | None = None) -> int:
        """Sum every open lot's mark-to-market value, symbol by symbol.

        A symbol with a known mark price (this call's own `overrides`, or
        this ledger's last stored `mark()`) has its lots' quantities summed
        first and is floored exactly once per symbol -- never once per lot
        -- so splitting one logical holding across several FIFO lots (e.g.
        two BUY fills, or two strategies trading the same symbol) can never
        manufacture extra valuation loss purely from where the lot
        boundaries happen to fall. A symbol with no mark price yet has no
        single price to aggregate by, so each of its lots values at its own
        entry price individually (this can never differ from the
        aggregate-then-floor result once every lot shares one price)."""
        overrides = overrides or {}
        total = 0
        marked_quantity_units: dict[str, int] = {}
        for (_strategy_id, symbol), lots in self._lots.items():
            mark_units = overrides.get(symbol, self._marks.get(symbol))
            if mark_units is None:
                for lot in lots:
                    total += (lot.quantity_units * lot.entry_price_units) // _UNIT_SCALE
                continue
            marked_quantity_units[symbol] = marked_quantity_units.get(symbol, 0) + sum(
                lot.quantity_units for lot in lots
            )
        for symbol, quantity_units in marked_quantity_units.items():
            mark_units = overrides.get(symbol, self._marks.get(symbol))
            total += (quantity_units * mark_units) // _UNIT_SCALE
        return total

    def account_info(self, at: datetime) -> AccountInfo:
        _require_utc("account_info.at", at)
        if self._clock is not None and at < self._clock:
            raise ValueError(f"account_info: at {at!r} precedes the ledger clock {self._clock!r}")
        equity_units = self._cash + self._unrealized_value_units()
        return AccountInfo(
            account_id="backtest",
            is_active=True,
            is_trading_blocked=False,
            currency=self._currency,
            cash=float(from_scaled_int(self._cash, MAX_SUPPORTED_SCALE)),
            equity=float(from_scaled_int(equity_units, MAX_SUPPORTED_SCALE)),
            buying_power=float(from_scaled_int(self._cash, MAX_SUPPORTED_SCALE)),
        )

    def positions(self) -> tuple[Position, ...]:
        """Aggregate every open lot into one broker-shaped `Position` per
        symbol (across strategies -- a real broker has no strategy
        dimension). `avg_entry_price` is the exact quantity-weighted average
        of each lot's own *fill* price -- `entry_price_units *
        quantity_units` summed as the numerator, `quantity_units` summed as
        the denominator -- never a lot's pessimistically-rounded
        (CEIL'd) entry *notional*, which was computed once, for the BUY
        fill's own cash debit, and must not silently leak into a reported
        average price."""
        aggregated: dict[str, tuple[int, int]] = {}
        for (_strategy_id, symbol), lots in self._lots.items():
            total_quantity, weighted_price_numerator = aggregated.get(symbol, (0, 0))
            for lot in lots:
                total_quantity += lot.quantity_units
                weighted_price_numerator += lot.entry_price_units * lot.quantity_units
            aggregated[symbol] = (total_quantity, weighted_price_numerator)
        positions: list[Position] = []
        for symbol in sorted(aggregated):
            total_quantity, weighted_price_numerator = aggregated[symbol]
            if total_quantity == 0:
                continue
            # Exact integer division, never a context-consulting Decimal
            # divide: the float this produces only ever appears at this
            # Position construction boundary, via `from_scaled_int`.
            avg_entry_price_units = weighted_price_numerator // total_quantity
            avg_entry_price = float(from_scaled_int(avg_entry_price_units, MAX_SUPPORTED_SCALE))
            mark_units = self._marks.get(symbol)
            current_price = (
                float(from_scaled_int(mark_units, MAX_SUPPORTED_SCALE))
                if mark_units is not None
                else avg_entry_price
            )
            positions.append(
                Position(
                    symbol=symbol,
                    quantity=float(from_scaled_int(total_quantity, MAX_SUPPORTED_SCALE)),
                    avg_entry_price=avg_entry_price,
                    current_price=current_price,
                )
            )
        return tuple(positions)


def _plan_sell(
    strategy_id: str,
    symbol: str,
    lots: list[_Lot],
    fill: Fill,
    price_units: int,
    quantity_units: int,
    notional_units: int,
    commission_units: int,
) -> tuple[tuple[RoundTripTrade, ...], list[_Lot]]:
    """Compute the entire FIFO match plan for one SELL fill against local
    values only -- `lots` is read, never mutated, and no `PortfolioLedger`
    attribute is touched. Every `RoundTripTrade` is built (and, by ordinary
    pydantic construction, validated -- including `realized_pnl` fitting the
    signed-64-bit money domain via `from_scaled_int`) before this function
    returns; the caller commits `final_lots`/cash/history only after this
    entire plan has succeeded (see module docstring)."""
    remaining_to_sell = quantity_units
    remaining_proceeds = notional_units
    remaining_commission = commission_units
    updated_lots: list[_Lot | None] = list(lots)
    trades: list[RoundTripTrade] = []
    index = 0
    while remaining_to_sell > 0:
        lot = updated_lots[index]
        if lot is None:
            raise ValueError("apply_fill: internal FIFO match-plan invariant violated")
        matched_qty = min(lot.quantity_units, remaining_to_sell)
        is_last_match = matched_qty == remaining_to_sell

        if is_last_match:
            exit_proceeds_alloc = remaining_proceeds
            exit_commission_alloc = remaining_commission
        else:
            exit_proceeds_alloc = (notional_units * matched_qty) // quantity_units
            exit_commission_alloc = (commission_units * matched_qty) // quantity_units
            remaining_proceeds -= exit_proceeds_alloc
            remaining_commission -= exit_commission_alloc

        if matched_qty == lot.quantity_units:
            entry_notional_alloc = lot.entry_notional_units
            entry_commission_alloc = lot.entry_commission_units
            updated_lots[index] = None
        else:
            entry_notional_alloc = (lot.entry_notional_units * matched_qty) // lot.quantity_units
            entry_commission_alloc = (
                lot.entry_commission_units * matched_qty
            ) // lot.quantity_units
            updated_lots[index] = _Lot(
                quantity_units=lot.quantity_units - matched_qty,
                entry_price_units=lot.entry_price_units,
                entry_time=lot.entry_time,
                entry_notional_units=lot.entry_notional_units - entry_notional_alloc,
                entry_commission_units=lot.entry_commission_units - entry_commission_alloc,
            )

        realized_pnl_units = (
            exit_proceeds_alloc
            - entry_notional_alloc
            - entry_commission_alloc
            - exit_commission_alloc
        )
        trades.append(
            RoundTripTrade(
                strategy_id=strategy_id,
                symbol=symbol,
                side=OrderSide.BUY,
                quantity=float(from_scaled_int(matched_qty, MAX_SUPPORTED_SCALE)),
                entry_time=lot.entry_time,
                entry_price=float(from_scaled_int(lot.entry_price_units, MAX_SUPPORTED_SCALE)),
                entry_commission=from_scaled_int(entry_commission_alloc, MAX_SUPPORTED_SCALE),
                exit_time=fill.filled_at,
                exit_price=float(from_scaled_int(price_units, MAX_SUPPORTED_SCALE)),
                exit_commission=from_scaled_int(exit_commission_alloc, MAX_SUPPORTED_SCALE),
                realized_pnl=from_scaled_int(realized_pnl_units, MAX_SUPPORTED_SCALE),
            )
        )
        remaining_to_sell -= matched_qty
        index += 1

    final_lots = [lot for lot in updated_lots if lot is not None]
    return tuple(trades), final_lots
