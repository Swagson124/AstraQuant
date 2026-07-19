"""Phase 6 done-when integration test (PROJECT.md §13.11).

Exercises all five real, committed strategy configurations end to end
through the actual production path — never mocked strategies, never
hand-constructed Signals:

    real config/strategies/*.yaml (copied to an isolated tmp dir, enabled
    there only)
    -> typed StrategyConfig parsing (tradebot.core.config)
    -> the production registration bootstrap (strategies.registry_bootstrap,
       invoked implicitly by build_strategies_from_config())
    -> build_strategies_from_config()
    -> HistoricalDataFeed (real aggregation + a fake MarketCalendar backend,
       since no network/Alpaca credentials exist in tests)
    -> each real Strategy.on_bar()
    -> immutable, broker-agnostic Signals

Bar sequences are generated programmatically from each strategy's own real
YAML periods/thresholds — never hundreds of hardcoded rows — using exactly
one raw 1-minute Bar per target aggregated bar (aggregate() only reads a raw
bar's start/OHLCV; with a single raw bar per bucket, the merged bar's OHLCV
is that raw bar's own values verbatim), which keeps this test cheap even
for GLD/USO's 200-bar EMA warm-up.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
import yaml

from tradebot.core.calendar import MarketCalendar, Session
from tradebot.core.config import (
    MeanReversionParameters,
    MomentumBreakoutParameters,
    TrendFollowingParameters,
)
from tradebot.core.models import Bar, Signal, SignalAction
from tradebot.core.timeframe import Timeframe
from tradebot.data.aggregation import RAW_MINUTE
from tradebot.data.feed import HistoricalDataFeed
from tradebot.strategies.base import build_strategies_from_config
from tradebot.strategies.mean_reversion import MeanReversionStrategy
from tradebot.strategies.momentum_breakout import MomentumBreakoutStrategy
from tradebot.strategies.trend_following import TrendFollowingStrategy

REPO_ROOT = Path(__file__).resolve().parent.parent


# --- Fakes: no broker/execution/portfolio/risk/journal dependency anywhere
# in this file, only DataFeed + calendar plumbing to drive real strategies. ---


class _FakeHistoricalClient:
    def __init__(self, raw_bars: list[Bar]) -> None:
        self._raw_bars = raw_bars

    def fetch_raw_bars(self, symbol, market_type, start, end, calendar=None):
        return self._raw_bars


class _FixedWeekdaySessionBackend:
    """Every weekday gets an identical fixed 6.5-hour session on a plain UTC
    clock (14:30-21:00 UTC) — no real exchange/DST conversion, since this
    deliberately bypasses AlpacaCalendarBackend for deterministic tests."""

    _OPEN = (14, 30)
    _DURATION = timedelta(hours=6, minutes=30)

    def get_sessions(self, start: date, end: date) -> dict[date, Session]:
        sessions: dict[date, Session] = {}
        d = start
        while d <= end:
            if d.weekday() < 5:
                open_dt = datetime(d.year, d.month, d.day, *self._OPEN, tzinfo=UTC)
                sessions[d] = Session(open=open_dt, close=open_dt + self._DURATION)
            d += timedelta(days=1)
        return sessions


def _raw_bar(symbol: str, start: datetime, *, open_, high, low, close, volume) -> Bar:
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


def _weekdays(start: date, count: int) -> list[date]:
    dates: list[date] = []
    d = start
    while len(dates) < count:
        if d.weekday() < 5:
            dates.append(d)
        d += timedelta(days=1)
    return dates


def _copy_real_config_dir(tmp_path: Path) -> Path:
    """Copies the real committed config/ directory into an isolated tmp_path,
    enabling all five Phase 6 strategies there only — the repository's own
    config/strategies/*.yaml files are never modified."""
    config_dir = tmp_path / "config"
    config_dir.mkdir(parents=True)
    (config_dir / "strategies").mkdir()

    (config_dir / "settings.yaml").write_text(
        (REPO_ROOT / "config" / "settings.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    for source in sorted((REPO_ROOT / "config" / "strategies").glob("*.yaml")):
        data = yaml.safe_load(source.read_text(encoding="utf-8"))
        data["enabled"] = True
        (config_dir / "strategies" / source.name).write_text(yaml.safe_dump(data), encoding="utf-8")

    return config_dir


def _drive(
    strategy,
    *,
    symbol: str,
    market_type: str,
    timeframe: Timeframe,
    raw_bars: list[Bar],
    calendar: MarketCalendar,
    start: date,
    end: date,
) -> list[tuple[Bar, Signal]]:
    """Feeds every bar from a real HistoricalDataFeed to strategy.on_bar(),
    in deterministic chronological order, asserting per-bar contract
    invariants along the way. Returns (bar, signal) pairs for every emitted
    Signal, in emission order."""
    feed = HistoricalDataFeed(
        symbol=symbol,
        market_type=market_type,
        timeframe=timeframe,
        historical_client=_FakeHistoricalClient(raw_bars),
        start=start,
        end=end,
        calendar=calendar,
    )

    records: list[tuple[Bar, Signal]] = []
    last_end: datetime | None = None
    while (bar := feed.next_bar()) is not None:
        if last_end is not None:
            assert bar.start >= last_end, "bars must arrive in chronological order"
        last_end = bar.end

        signals = strategy.on_bar(bar)

        assert isinstance(signals, list)
        assert len(signals) <= 1  # at most one Signal per bar
        for signal in signals:
            assert isinstance(signal, Signal)
            assert signal.action in (SignalAction.ENTER_LONG, SignalAction.EXIT_LONG)
            assert signal.strategy_id == strategy.strategy_id
            assert signal.symbol == symbol
            assert signal.timeframe == timeframe
            assert signal.decision_time == bar.end
            records.append((bar, signal))

        if bar.is_partial:
            assert signals == []

    # Historical feed exhaustion terminates cleanly and idempotently.
    assert feed.next_bar() is None
    return records


# --- Deterministic bar-sequence builders, one per strategy family ---


def _mean_reversion_raw_bars(symbol: str, session: Session, timeframe: Timeframe, baseline: float):
    """20 warm-up bars alternating baseline+/-1 (population std exactly 1.0,
    mean exactly baseline) -> bar 21 breaches baseline-10 (ENTER_LONG for
    any real threshold_sigma <= 10) -> bar 22 spikes to baseline+50 (>= any
    plausible post-entry mean, EXIT_LONG). The 15-min session divides its
    6.5h session evenly (26 windows) so every bar here is full, never
    partial."""
    bars = []
    window_start = session.open
    for k in range(22):
        if k < 20:
            close = baseline + (1.0 if k % 2 == 0 else -1.0)
        elif k == 20:
            close = baseline - 10.0
        else:
            close = baseline + 50.0
        bars.append(
            _raw_bar(
                symbol,
                window_start,
                open_=close,
                high=close + 0.5,
                low=close - 0.5,
                close=close,
                volume=1_000.0,
            )
        )
        window_start += timeframe.nominal_duration
    return bars


def _momentum_breakout_raw_bars(symbol: str, base_start: datetime):
    """20 flat warm-up bars (rolling high/avg volume settle at 101/1000) ->
    bar 21 closes at 200 with 2x volume (breakout + volume confirmation,
    ENTER_LONG) -> bar 22 continues up (peak ratchets to 216) -> bar 23
    crashes to 50 (unambiguously below any plausible ATR trailing stop,
    EXIT_LONG)."""
    bars = []
    for k in range(23):
        start = base_start + timedelta(hours=k)
        if k < 20:
            o = c = 100.0
            h, low, vol = 101.0, 99.0, 1_000.0
        elif k == 20:
            o = c = 200.0
            h, low, vol = 205.0, 195.0, 2_000.0
        elif k == 21:
            o = c = 210.0
            h, low, vol = 215.0, 205.0, 2_000.0
        else:
            o = c = 50.0
            h, low, vol = 55.0, 45.0, 2_000.0
        bars.append(_raw_bar(symbol, start, open_=o, high=h, low=low, close=c, volume=vol))
    return bars


def _trend_following_raw_bars(
    symbol: str,
    session_dates: list[date],
    calendar: MarketCalendar,
    timeframe: Timeframe,
    scale: float,
):
    """200 flat warm-up full 4h bars (both EMAs settle at exactly
    100*scale, ATR settles at 2*scale) -> bar 201 jumps to 110*scale (fast
    EMA > slow EMA and close above both, ENTER_LONG) -> bar 202 continues up
    to 115*scale (peak ratchets) -> bar 203 crashes to 90*scale
    (unambiguously below the ATR trailing stop, EXIT_LONG). Day index 5 also
    gets an extra raw bar in that session's second (partial, 2.5h) window
    with an outlandish price -- if partial bars ever leaked into indicator
    state, this would corrupt every later EMA/ATR value and shift or break
    the entry/exit timing asserted below."""
    bars = []
    for i, d in enumerate(session_dates):
        session = calendar.session_for_date(d)
        assert session is not None
        window_start = session.open

        if i < 200:
            close, high, low = 100.0 * scale, 101.0 * scale, 99.0 * scale
        elif i == 200:
            close, high, low = 110.0 * scale, 111.0 * scale, 109.0 * scale
        elif i == 201:
            close, high, low = 115.0 * scale, 116.0 * scale, 114.0 * scale
        else:
            close, high, low = 90.0 * scale, 91.0 * scale, 89.0 * scale

        bars.append(
            _raw_bar(
                symbol, window_start, open_=close, high=high, low=low, close=close, volume=1_000.0
            )
        )

        if i == 5:
            partial_start = session.open + timeframe.nominal_duration
            poison = 5_000.0 * scale
            bars.append(
                _raw_bar(
                    symbol,
                    partial_start,
                    open_=poison,
                    high=poison + 1.0,
                    low=poison - 1.0,
                    close=poison,
                    volume=1.0,
                )
            )
    return bars


@pytest.fixture
def phase6_strategies(tmp_path):
    config_dir = _copy_real_config_dir(tmp_path)
    strategies = build_strategies_from_config(config_dir)
    return {s.strategy_id: s for s in strategies}


def test_exactly_five_strategies_built_with_correct_classes_and_typed_parameters(
    phase6_strategies,
):
    by_id = phase6_strategies
    assert set(by_id) == {
        "spy_mean_reversion",
        "qqq_mean_reversion",
        "btc_momentum_breakout",
        "gld_trend_following",
        "uso_trend_following",
    }

    spy, qqq = by_id["spy_mean_reversion"], by_id["qqq_mean_reversion"]
    btc = by_id["btc_momentum_breakout"]
    gld, uso = by_id["gld_trend_following"], by_id["uso_trend_following"]

    assert type(spy) is MeanReversionStrategy
    assert type(qqq) is MeanReversionStrategy
    assert type(btc) is MomentumBreakoutStrategy
    assert type(gld) is TrendFollowingStrategy
    assert type(uso) is TrendFollowingStrategy

    assert isinstance(spy.parameters, MeanReversionParameters)
    assert spy.parameters.moving_average_period == 20
    assert spy.parameters.entry_threshold_sigma == 1.5

    assert isinstance(qqq.parameters, MeanReversionParameters)
    assert qqq.parameters.moving_average_period == 20
    assert qqq.parameters.entry_threshold_sigma == 1.8

    assert isinstance(btc.parameters, MomentumBreakoutParameters)
    assert btc.parameters.breakout_period == 20
    assert btc.parameters.volume_multiple == 1.5
    assert btc.parameters.volume_period == 20
    assert btc.parameters.atr_trail_multiple == 2.0
    assert btc.parameters.atr_period == 14

    for tf_strategy, symbol in ((gld, "GLD"), (uso, "USO")):
        assert isinstance(tf_strategy.parameters, TrendFollowingParameters)
        assert tf_strategy.parameters.fast_ema_period == 50
        assert tf_strategy.parameters.slow_ema_period == 200
        assert tf_strategy.parameters.atr_trail_multiple == 3.0
        assert tf_strategy.parameters.atr_period == 14
        assert tf_strategy.symbol == symbol

    # SPY and QQQ are independent instances of the same class.
    assert spy is not qqq
    assert spy._rolling_mean_std is not qqq._rolling_mean_std
    # GLD and USO are independent instances of the same class.
    assert gld is not uso
    assert gld._fast_ema is not uso._fast_ema
    assert gld._slow_ema is not uso._slow_ema


def test_all_five_strategies_emit_expected_signals_end_to_end(phase6_strategies, tmp_path):
    by_id = phase6_strategies
    calendar = MarketCalendar(
        backend=_FixedWeekdaySessionBackend(),
        cache_dir=tmp_path / "calendar_cache",
        cache_ttl=timedelta(days=7),
    )

    equity_day = date(2024, 1, 2)
    equity_session = calendar.session_for_date(equity_day)
    assert equity_session is not None

    trend_dates = _weekdays(date(2024, 1, 1), 203)
    btc_start = datetime(2024, 1, 2, 0, 0, tzinfo=UTC)

    spy = by_id["spy_mean_reversion"]
    qqq = by_id["qqq_mean_reversion"]
    btc = by_id["btc_momentum_breakout"]
    gld = by_id["gld_trend_following"]
    uso = by_id["uso_trend_following"]

    spy_bars = _mean_reversion_raw_bars("SPY", equity_session, spy.timeframe, baseline=100.0)
    qqq_bars = _mean_reversion_raw_bars("QQQ", equity_session, qqq.timeframe, baseline=600.0)
    btc_bars = _momentum_breakout_raw_bars("BTC/USD", btc_start)
    gld_bars = _trend_following_raw_bars("GLD", trend_dates, calendar, gld.timeframe, scale=1.0)
    uso_bars = _trend_following_raw_bars("USO", trend_dates, calendar, uso.timeframe, scale=0.5)

    spy_signals = _drive(
        spy,
        symbol="SPY",
        market_type="equity",
        timeframe=spy.timeframe,
        raw_bars=spy_bars,
        calendar=calendar,
        start=equity_day,
        end=equity_day,
    )
    qqq_signals = _drive(
        qqq,
        symbol="QQQ",
        market_type="equity",
        timeframe=qqq.timeframe,
        raw_bars=qqq_bars,
        calendar=calendar,
        start=equity_day,
        end=equity_day,
    )
    btc_signals = _drive(
        btc,
        symbol="BTC/USD",
        market_type="crypto",
        timeframe=btc.timeframe,
        raw_bars=btc_bars,
        calendar=calendar,
        start=btc_start.date(),
        end=btc_start.date(),
    )
    gld_signals = _drive(
        gld,
        symbol="GLD",
        market_type="equity",
        timeframe=gld.timeframe,
        raw_bars=gld_bars,
        calendar=calendar,
        start=trend_dates[0],
        end=trend_dates[-1],
    )
    uso_signals = _drive(
        uso,
        symbol="USO",
        market_type="equity",
        timeframe=uso.timeframe,
        raw_bars=uso_bars,
        calendar=calendar,
        start=trend_dates[0],
        end=trend_dates[-1],
    )

    for records in (spy_signals, qqq_signals, btc_signals, gld_signals, uso_signals):
        assert len(records) == 2
        (_, entry), (_, exit_) = records
        assert entry.action == SignalAction.ENTER_LONG
        assert exit_.action == SignalAction.EXIT_LONG
        assert {entry.action, exit_.action} == {SignalAction.ENTER_LONG, SignalAction.EXIT_LONG}
        assert SignalAction.ENTER_SHORT not in (entry.action, exit_.action)
        assert SignalAction.EXIT_SHORT not in (entry.action, exit_.action)

    assert spy_signals[0][0].close == 90.0
    assert spy_signals[1][0].close == 150.0
    assert qqq_signals[0][0].close == 590.0
    assert qqq_signals[1][0].close == 650.0

    assert btc_signals[0][0].close == 200.0
    assert btc_signals[1][0].close == 50.0

    assert gld_signals[0][0].close == 110.0
    assert gld_signals[1][0].close == 90.0
    assert uso_signals[0][0].close == 55.0  # 110 * 0.5
    assert uso_signals[1][0].close == 45.0  # 90 * 0.5


def test_replaying_the_same_sequence_through_a_fresh_instance_is_identical(
    phase6_strategies, tmp_path
):
    """Determinism: a completely fresh set of strategy instances, built
    independently from the same real config, replaying the same GLD bar
    sequence, must produce byte-for-byte identical Signals."""
    calendar = MarketCalendar(
        backend=_FixedWeekdaySessionBackend(),
        cache_dir=tmp_path / "calendar_cache_replay",
        cache_ttl=timedelta(days=7),
    )
    trend_dates = _weekdays(date(2024, 1, 1), 203)

    gld_first = phase6_strategies["gld_trend_following"]
    gld_bars = _trend_following_raw_bars(
        "GLD", trend_dates, calendar, gld_first.timeframe, scale=1.0
    )

    first_signals = _drive(
        gld_first,
        symbol="GLD",
        market_type="equity",
        timeframe=gld_first.timeframe,
        raw_bars=gld_bars,
        calendar=calendar,
        start=trend_dates[0],
        end=trend_dates[-1],
    )

    config_dir = _copy_real_config_dir(tmp_path / "second_config")
    fresh_strategies = {s.strategy_id: s for s in build_strategies_from_config(config_dir)}
    gld_second = fresh_strategies["gld_trend_following"]
    assert gld_second is not gld_first

    second_signals = _drive(
        gld_second,
        symbol="GLD",
        market_type="equity",
        timeframe=gld_second.timeframe,
        raw_bars=gld_bars,
        calendar=calendar,
        start=trend_dates[0],
        end=trend_dates[-1],
    )

    assert [s for _, s in first_signals] == [s for _, s in second_signals]
