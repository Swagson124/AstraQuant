"""Deterministic all-five-strategy fixture corpus (Phase 8 fixture lane).

Builds a reusable, byte-deterministic bar corpus for SPY, QQQ, BTC/USD, GLD,
and USO from the real committed `config/strategies/*.yaml` parameter values,
routed through the real production pipeline: `tradebot.data.aggregation.
aggregate()` (real session anchoring for equities via `MarketCalendar`, real
calendar anchoring for crypto), the real concrete `Strategy` subclasses
(instantiated directly from the strategy-type registry so a committed
`enabled: false` flag is never read or flipped — see `_instantiate_strategy`),
and the real `tradebot.backtest.feed.MergedDataFeed`.

Every entry/exit boundary close is computed by replaying the exact same
`tradebot.strategies.indicators` classes the production strategies use
(`EMA`, `ATR`, `RollingMeanStd`, `RollingHighLow`, `RollingVolumeAverage`),
in the same update order the real `on_bar()` implementations use, so a
fixture's expected close is never hand-computed arithmetic that could drift
from the production formula — see `mean_reversion.py`/`momentum_breakout.py`/
`trend_following.py` for the orderings mirrored here. This lane stops before
risk/admission/orders/fills: it only proves Signal-level determinism.
"""

from __future__ import annotations

import hashlib
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from functools import cache
from pathlib import Path

from tradebot.backtest.feed import MergedDataFeed
from tradebot.core.calendar import MarketCalendar, Session
from tradebot.core.config import (
    DEFAULT_CONFIG_DIR,
    StrategyConfig,
    load_settings,
    load_strategy_configs,
)
from tradebot.core.models import Bar, Signal
from tradebot.core.timeframe import Timeframe
from tradebot.data.aggregation import RAW_MINUTE, aggregate
from tradebot.data.feed import DataFeed
from tradebot.strategies.base import _STRATEGY_REGISTRY, Strategy
from tradebot.strategies.indicators import (
    ATR,
    EMA,
    RollingHighLow,
    RollingMeanStd,
    RollingVolumeAverage,
)
from tradebot.strategies.registry_bootstrap import bootstrap_strategy_registry


class _FixedCalendarBackend:
    """A `CalendarBackend` over an in-memory session map (mirrors the
    pattern already established in tests/test_aggregation.py's
    `_FixedCalendarBackend`) — real `MarketCalendar`/`aggregate()` session
    anchoring logic runs unmodified; only the raw session source is fake."""

    def __init__(self, sessions: dict[date, Session]) -> None:
        self._sessions = sessions

    def get_sessions(self, start: date, end: date) -> dict[date, Session]:
        return {d: s for d, s in self._sessions.items() if start <= d <= end}


def _new_calendar_cache_dir() -> Path:
    """A fresh, process-owned temp dir for MarketCalendar's on-disk cache —
    never the repository's real data/cache/calendar/."""
    return Path(tempfile.mkdtemp(prefix="phase8-fixture-calendar-"))


def _business_days(start: date, count: int) -> list[date]:
    days: list[date] = []
    current = start
    while len(days) < count:
        if current.weekday() < 5:
            days.append(current)
        current += timedelta(days=1)
    return days


def _predict_next_atr(
    atr_before: float, period: int, prev_close: float, high: float, low: float
) -> float:
    """The Wilder-ATR recurrence `ATR.update()` applies, isolated as a pure
    function so a fixture can solve for the exact close that lands exactly
    on a trailing-stop boundary without mutating the live scratch
    indicator. True range never depends on the bar's own close (only on
    high/low and the prior bar's close), matching indicators.py's ATR."""
    true_range = max(high - low, abs(high - prev_close), abs(low - prev_close))
    return (atr_before * (period - 1) + true_range) / period


def _quantize_price(value: float, *, rounding: str) -> float:
    """Quantize a computed (non-literal) price to `risk_context_service.
    PRICE_SCALE`'s own 2 fractional digits (Task 9) -- `mean - sigma * std`/
    ATR-trailing-stop float arithmetic otherwise leaves an 13-14-fractional-
    digit binary-float artifact (e.g. `97.72448979591837`) that fails
    `SimulatedExecutionHandler`'s own `_positive_float_to_exact_decimal`
    scale guard the first time a fixture bar is actually replayed through
    real admission/execution (this module's earlier Signal-only lane never
    exercised that guard). Applied once, at the exact point each computed
    close is produced, so every downstream indicator update (this module's
    own `rolling`/`atr` scratch state) and the real strategy replaying the
    same bars both observe the identical, already-rounded value -- never a
    silent late rounding that could let the two drift apart.

    Directional, never nearest/banker's rounding: `round(value, 2)` can move
    a computed close to the *wrong* side of the exact strategy inequality it
    must satisfy (e.g. rounding a mean-reversion exit's `mean_after_dip`
    down below the live strategy's own recomputed `mean`, silently breaking
    `bar.close >= mean` and dropping the fixture's own guaranteed EXIT_LONG).
    Every call site here picks the one rounding direction that can only ever
    make its own exact inequality *more* true, never less: `ROUND_FLOOR` for
    a `<=` threshold (mean-reversion entry dip; momentum/trend-following
    trailing-stop exit), `ROUND_CEILING` for a `>=` threshold (mean-
    reversion exit back to the mean). Uses `Decimal(str(value))` (the same
    shortest-round-trip-string idiom `backtest.execution`'s own exact-Decimal
    helpers use), never the binary-float-context-consulting `round()`
    builtin, so the direction is exact at the decimal-string level, not
    merely "usually right"."""
    return float(Decimal(str(value)).quantize(Decimal("0.01"), rounding=rounding))


def _round_price_floor(value: float) -> float:
    """Round DOWN to 2 decimals -- safe wherever the rounded close must
    stay `<=` an exact unrounded threshold (see `_quantize_price`)."""
    return _quantize_price(value, rounding=ROUND_FLOOR)


def _round_price_ceiling(value: float) -> float:
    """Round UP to 2 decimals -- safe wherever the rounded close must stay
    `>=` an exact unrounded threshold (see `_quantize_price`)."""
    return _quantize_price(value, rounding=ROUND_CEILING)


def _minute_bar(
    symbol: str,
    start: datetime,
    *,
    open_: float,
    high: float,
    low: float,
    close: float,
    volume: float = 1000.0,
) -> Bar:
    return Bar(
        symbol=symbol,
        timeframe=RAW_MINUTE,
        start=start,
        end=start + timedelta(minutes=1),
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=volume,
    )


def _load_config(name: str) -> StrategyConfig:
    configs = {c.name: c for c in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    return configs[name]


def _market_type_for(symbol: str) -> str:
    settings = load_settings(DEFAULT_CONFIG_DIR)
    return {s.symbol: s.market_type for s in settings.symbols}[symbol]


def _instantiate_strategy(config: StrategyConfig, timeframe: Timeframe) -> Strategy:
    """Instantiate the real registered `Strategy` subclass directly from a
    validated `StrategyConfig`, exactly like `build_strategies_from_config`
    (base.py) does internally — deliberately skipping only its `enabled`
    filter, since every committed strategy YAML is `enabled: false` (Gate A
    pending) and this fixture lane must never flip that flag to exercise
    the real strategy classes."""
    bootstrap_strategy_registry()
    strategy_cls = _STRATEGY_REGISTRY[config.strategy_type]
    return strategy_cls(
        strategy_id=config.name,
        symbol=config.symbol,
        timeframe=timeframe,
        parameters=config.parameters,
    )


@dataclass(frozen=True)
class FixtureStream:
    """One symbol's deterministic aggregated-bar corpus plus the exact
    canonical UTC bar-end timestamps a fresh real strategy instance is
    expected to emit its one ENTER_LONG/EXIT_LONG at."""

    name: str
    symbol: str
    timeframe: Timeframe
    config: StrategyConfig
    raw_bars: tuple[Bar, ...]
    bars: tuple[Bar, ...]
    enter_at: datetime
    exit_at: datetime

    def new_strategy(self) -> Strategy:
        return _instantiate_strategy(self.config, self.timeframe)


def run_strategy(stream: FixtureStream) -> list[Signal]:
    """Drive `stream.bars` through one fresh strategy instance, in order,
    collecting every emitted Signal."""
    strategy = stream.new_strategy()
    signals: list[Signal] = []
    for bar in stream.bars:
        signals.extend(strategy.on_bar(bar))
    return signals


# --- Mean reversion: SPY, QQQ (15min, session-anchored) ---


def _mean_reversion_raw_bars_and_targets(
    symbol: str, session_open: datetime, period: int, sigma: float
) -> tuple[list[Bar], datetime, datetime]:
    if period % 2 != 0:
        raise ValueError(f"fixture construction: period must be even, got {period}")

    warmup_closes = [99.0, 101.0] * (period // 2)
    rolling = RollingMeanStd(period)
    raw_bars: list[Bar] = []
    for index, close in enumerate(warmup_closes):
        window_start = session_open + timedelta(minutes=15 * index)
        raw_bars.append(
            _minute_bar(
                symbol, window_start, open_=close, high=close + 0.5, low=close - 0.5, close=close
            )
        )
        rolling.update(close)

    current = rolling.value()
    if current is None:
        raise ValueError("fixture construction: rolling mean/std not seeded after warm-up")
    mean, std = current
    dip_close = _round_price_floor(mean - sigma * std)
    entry_start = session_open + timedelta(minutes=15 * period)
    raw_bars.append(
        _minute_bar(
            symbol,
            entry_start,
            open_=dip_close,
            high=dip_close + 0.5,
            low=dip_close - 0.5,
            close=dip_close,
        )
    )
    rolling.update(dip_close)

    mean_after_dip, _ = rolling.value()
    exit_close = _round_price_ceiling(mean_after_dip)
    exit_start = session_open + timedelta(minutes=15 * (period + 1))
    # This exit bar's own `low` is widened down to at most `dip_close - 0.5`
    # (never its `open`/`close`, which stay exactly at the strategy's own
    # rolling-mean recovery target -- mean reversion never reads high/low;
    # see `MeanReversionStrategy.on_bar`) so a real risk-sized entry LIMIT
    # order (`floor(entry_bar.close)`, i.e. `floor(dip_close)`) can actually
    # fill against it: `advance(bar)` always runs before that same bar's
    # own strategy dispatch (`EventDrivenEngine`'s own architecture), so
    # this bar's own `advance()` durably fills the entry -- materializing
    # the OTO protective stop -- strictly before the strategy's own real
    # EXIT_LONG signal for this identical bar is ever dispatched. Without
    # this widening, a real admission-layer replay of this fixture (Task 9)
    # would see the strategy emit EXIT_LONG for a position that was never
    # actually admitted/filled, which `AdmissionExecutionGateway.
    # _route_exit_long` correctly raises `ProtectiveExitHandoffStateError`
    # for -- a genuine fixture-construction defect, not a production one,
    # since `dip_close` is by construction the lowest close in this whole
    # stream (mean reversion's own entry condition), so widening down to it
    # never crosses back above any earlier bar's own low/high range.
    exit_low = min(exit_close - 0.5, dip_close - 0.5)
    raw_bars.append(
        _minute_bar(
            symbol,
            exit_start,
            open_=exit_close,
            high=exit_close + 0.5,
            low=exit_low,
            close=exit_close,
        )
    )

    # One more bar strictly after the exit bar. A still-live protective stop
    # at exit time makes `AdmissionExecutionGateway._route_exit_long`'s own
    # CONFIRMED outcome submit a standalone replacement MARKET SELL -- it is
    # never filled synchronously; it only fills on this symbol's own *next*
    # `advance()` call (`EventDrivenEngine`'s architecture: `advance(bar)`
    # always runs before that same bar's own strategy dispatch). Without a
    # bar after the exit bar, that replacement order stays SUBMITTED forever
    # and the local position never actually closes -- `risk.
    # account_exclusivity` (compared against a backtest's own flat-starting
    # broker double) then blocks any later entry for a different symbol
    # sharing the same run. This settle bar's own close intentionally stays
    # at `exit_close` -- already close to the rolling mean, safely above
    # `lower_threshold` -- so it never itself re-triggers a fresh ENTER_LONG
    # (proven by `test_stream_emits_exactly_one_enter_and_one_exit`).
    settle_start = session_open + timedelta(minutes=15 * (period + 2))
    raw_bars.append(
        _minute_bar(
            symbol,
            settle_start,
            open_=exit_close,
            high=exit_close + 0.5,
            low=exit_close - 0.5,
            close=exit_close,
        )
    )

    enter_at = entry_start + timedelta(minutes=15)
    exit_at = exit_start + timedelta(minutes=15)
    return raw_bars, enter_at, exit_at


def _build_mean_reversion_stream(name: str, symbol: str, session_date: date) -> FixtureStream:
    config = _load_config(name)
    timeframe = Timeframe.from_config(config.timeframe, _market_type_for(symbol))
    session = Session(
        open=datetime(session_date.year, session_date.month, session_date.day, 13, 30, tzinfo=UTC),
        close=datetime(session_date.year, session_date.month, session_date.day, 20, 0, tzinfo=UTC),
    )
    calendar = MarketCalendar(
        _FixedCalendarBackend({session_date: session}), cache_dir=_new_calendar_cache_dir()
    )

    raw_bars, enter_at, exit_at = _mean_reversion_raw_bars_and_targets(
        symbol,
        session.open,
        config.parameters.moving_average_period,
        config.parameters.entry_threshold_sigma,
    )
    bars = aggregate(raw_bars, symbol, timeframe, calendar=calendar, session_dates=[session_date])

    return FixtureStream(
        name=name,
        symbol=symbol,
        timeframe=timeframe,
        config=config,
        raw_bars=tuple(raw_bars),
        bars=tuple(bars),
        enter_at=enter_at,
        exit_at=exit_at,
    )


# --- Momentum breakout: BTC/USD (1hour, calendar-anchored, no session) ---


def _build_momentum_breakout_stream() -> FixtureStream:
    name = "btc_momentum_breakout"
    symbol = "BTC/USD"
    config = _load_config(name)
    timeframe = Timeframe.from_config(config.timeframe, _market_type_for(symbol))
    params = config.parameters

    warm_n = max(params.breakout_period, params.volume_period)
    breakout = RollingHighLow(params.breakout_period)
    volume_avg = RollingVolumeAverage(params.volume_period)
    atr = ATR(params.atr_period)

    start = datetime(2026, 3, 2, 0, 0, tzinfo=UTC)
    raw_bars: list[Bar] = []
    for index in range(warm_n):
        high, low, close, volume = 101.0, 99.0, 100.0, 1000.0
        breakout.update(high, low)
        volume_avg.update(volume)
        atr.update(high, low, close)
        raw_bars.append(
            _minute_bar(
                symbol,
                start + timedelta(hours=index),
                open_=close,
                high=high,
                low=low,
                close=close,
                volume=volume,
            )
        )

    prior_high = breakout.high()
    prior_avg_volume = volume_avg.average()
    if prior_high is None or prior_avg_volume is None:
        raise ValueError("fixture construction: breakout/volume window not seeded after warm-up")

    entry_high, entry_low, entry_close = 103.0, 100.0, 102.0
    entry_volume = params.volume_multiple * prior_avg_volume
    atr.update(entry_high, entry_low, entry_close)
    current_atr = atr.value()
    if not (
        entry_close > prior_high
        and entry_volume >= params.volume_multiple * prior_avg_volume
        and current_atr is not None
    ):
        raise ValueError("fixture construction: momentum-breakout entry conditions not satisfied")
    entry_start = start + timedelta(hours=warm_n)
    raw_bars.append(
        _minute_bar(
            symbol,
            entry_start,
            open_=entry_close,
            high=entry_high,
            low=entry_low,
            close=entry_close,
            volume=entry_volume,
        )
    )
    breakout.update(entry_high, entry_low)
    volume_avg.update(entry_volume)
    peak = entry_high

    exit_high, exit_low = peak, peak - 10.0
    atr_after = _predict_next_atr(
        current_atr, params.atr_period, prev_close=entry_close, high=exit_high, low=exit_low
    )
    peak_after = max(peak, exit_high)
    trailing_stop = _round_price_floor(peak_after - params.atr_trail_multiple * atr_after)
    if not (exit_low <= trailing_stop <= exit_high):
        raise ValueError("fixture construction: momentum-breakout exit stop out of high/low range")
    exit_close = trailing_stop
    exit_start = start + timedelta(hours=warm_n + 1)
    raw_bars.append(
        _minute_bar(
            symbol,
            exit_start,
            open_=entry_close,
            high=exit_high,
            low=exit_low,
            close=exit_close,
            volume=1000.0,
        )
    )

    enter_at = entry_start + timedelta(hours=1)
    exit_at = exit_start + timedelta(hours=1)
    bars = aggregate(raw_bars, symbol, timeframe)

    return FixtureStream(
        name=name,
        symbol=symbol,
        timeframe=timeframe,
        config=config,
        raw_bars=tuple(raw_bars),
        bars=tuple(bars),
        enter_at=enter_at,
        exit_at=exit_at,
    )


# --- Trend following: GLD, USO (4hour, session-anchored) ---


def _build_trend_following_stream(name: str, symbol: str, session_start: date) -> FixtureStream:
    config = _load_config(name)
    timeframe = Timeframe.from_config(config.timeframe, _market_type_for(symbol))
    params = config.parameters

    warm_n = max(params.slow_ema_period, params.atr_period)
    session_dates = _business_days(session_start, warm_n + 2)
    sessions = {
        d: Session(
            open=datetime(d.year, d.month, d.day, 13, 30, tzinfo=UTC),
            close=datetime(d.year, d.month, d.day, 20, 0, tzinfo=UTC),
        )
        for d in session_dates
    }
    calendar = MarketCalendar(_FixedCalendarBackend(sessions), cache_dir=_new_calendar_cache_dir())

    fast = EMA(params.fast_ema_period)
    slow = EMA(params.slow_ema_period)
    atr = ATR(params.atr_period)

    raw_bars: list[Bar] = []
    for d in session_dates[:warm_n]:
        high, low, close = 101.0, 99.0, 100.0
        fast.update(close)
        slow.update(close)
        atr.update(high, low, close)
        raw_bars.append(
            _minute_bar(symbol, sessions[d].open, open_=close, high=high, low=low, close=close)
        )

    entry_date = session_dates[warm_n]
    entry_high, entry_low, entry_close = 110.0, 95.0, 105.0
    fast.update(entry_close)
    slow.update(entry_close)
    atr.update(entry_high, entry_low, entry_close)
    fast_value, slow_value, current_atr = fast.value(), slow.value(), atr.value()
    if not (
        fast_value is not None
        and slow_value is not None
        and current_atr is not None
        and fast_value > slow_value
        and entry_close > fast_value
        and entry_close > slow_value
    ):
        raise ValueError("fixture construction: trend-following entry conditions not satisfied")
    raw_bars.append(
        _minute_bar(
            symbol,
            sessions[entry_date].open,
            open_=100.0,
            high=entry_high,
            low=entry_low,
            close=entry_close,
        )
    )
    peak = entry_high

    exit_date = session_dates[warm_n + 1]
    exit_high, exit_low = peak, peak - 20.0
    atr_after = _predict_next_atr(
        current_atr, params.atr_period, prev_close=entry_close, high=exit_high, low=exit_low
    )
    peak_after = max(peak, exit_high)
    trailing_stop = _round_price_floor(peak_after - params.atr_trail_multiple * atr_after)
    if not (exit_low <= trailing_stop <= exit_high):
        raise ValueError("fixture construction: trend-following exit stop out of high/low range")
    exit_close = trailing_stop
    raw_bars.append(
        _minute_bar(
            symbol,
            sessions[exit_date].open,
            open_=entry_close,
            high=exit_high,
            low=exit_low,
            close=exit_close,
        )
    )

    # A second raw bar late in the exit session lands in the session's
    # trailing partial window, exercising real session-anchored partial-bar
    # production end to end; the strategy's own gate (base.py `_advance`)
    # must ignore it (partial bars never reach concrete on_bar logic).
    partial_start = sessions[exit_date].open + timedelta(hours=4, minutes=30)
    raw_bars.append(
        _minute_bar(
            symbol,
            partial_start,
            open_=exit_close,
            high=exit_close + 0.5,
            low=exit_close - 0.5,
            close=exit_close,
        )
    )

    enter_at = sessions[entry_date].open + timeframe.nominal_duration
    exit_at = sessions[exit_date].open + timeframe.nominal_duration
    bars = aggregate(raw_bars, symbol, timeframe, calendar=calendar, session_dates=session_dates)

    return FixtureStream(
        name=name,
        symbol=symbol,
        timeframe=timeframe,
        config=config,
        raw_bars=tuple(raw_bars),
        bars=tuple(bars),
        enter_at=enter_at,
        exit_at=exit_at,
    )


# --- Public, cached accessors (the reusable corpus) ---


@cache
def spy_mean_reversion_stream() -> FixtureStream:
    return _build_mean_reversion_stream("spy_mean_reversion", "SPY", date(2026, 6, 15))


@cache
def qqq_mean_reversion_stream() -> FixtureStream:
    return _build_mean_reversion_stream("qqq_mean_reversion", "QQQ", date(2026, 6, 16))


@cache
def btc_momentum_breakout_stream() -> FixtureStream:
    return _build_momentum_breakout_stream()


@cache
def gld_trend_following_stream() -> FixtureStream:
    return _build_trend_following_stream("gld_trend_following", "GLD", date(2026, 1, 5))


@cache
def uso_trend_following_stream() -> FixtureStream:
    return _build_trend_following_stream("uso_trend_following", "USO", date(2026, 6, 1))


def all_streams() -> tuple[FixtureStream, ...]:
    return (
        spy_mean_reversion_stream(),
        qqq_mean_reversion_stream(),
        btc_momentum_breakout_stream(),
        gld_trend_following_stream(),
        uso_trend_following_stream(),
    )


# --- Determinism proof helpers: canonical digest and merged-feed replay ---


def canonical_digest(bars: Sequence[Bar]) -> str:
    """A stable sha256 digest over a Bar sequence's economically
    meaningful fields — proves two independently built corpora (or two
    orderings of the same corpus) are byte-for-byte identical."""
    hasher = hashlib.sha256()
    for bar in bars:
        timeframe = bar.timeframe
        fields = (
            bar.symbol,
            timeframe.anchor.value,
            timeframe.unit.value,
            str(timeframe.amount),
            bar.start.isoformat(),
            bar.end.isoformat(),
            repr(bar.open),
            repr(bar.high),
            repr(bar.low),
            repr(bar.close),
            repr(bar.volume),
            str(bar.is_partial),
        )
        hasher.update("|".join(fields).encode("utf-8"))
        hasher.update(b"\n")
    return hasher.hexdigest()


class _ListDataFeed(DataFeed):
    """A minimal fixed-list DataFeed adapter (mirrors tests/backtest/
    test_feed.py's `_ListFeed`), used only to replay an already-aggregated
    fixture stream through the real `MergedDataFeed`."""

    def __init__(self, bars: Sequence[Bar]) -> None:
        self._bars = list(bars)
        self._index = 0

    def next_bar(self) -> Bar | None:
        if self._index >= len(self._bars):
            return None
        bar = self._bars[self._index]
        self._index += 1
        return bar


def merged_feed(streams: Sequence[FixtureStream]) -> MergedDataFeed:
    return MergedDataFeed(tuple(_ListDataFeed(stream.bars) for stream in streams))


def drain(feed: MergedDataFeed) -> list[Bar]:
    bars: list[Bar] = []
    while (bar := feed.next_bar()) is not None:
        bars.append(bar)
    return bars


# --- Hostile-case builders ---


def with_duplicate_bar(bars: Sequence[Bar], index: int = 0) -> list[Bar]:
    """Insert an exact duplicate of `bars[index]` immediately after it."""
    result = list(bars)
    result.insert(index + 1, result[index])
    return result


def with_missing_bar(bars: Sequence[Bar], index: int) -> list[Bar]:
    """Delete `bars[index]`, simulating a data gap."""
    result = list(bars)
    del result[index]
    return result


def with_swapped_adjacent_bars(bars: Sequence[Bar], index: int) -> list[Bar]:
    """Swap `bars[index]` and `bars[index + 1]`, simulating out-of-order
    delivery."""
    result = list(bars)
    result[index], result[index + 1] = result[index + 1], result[index]
    return result
