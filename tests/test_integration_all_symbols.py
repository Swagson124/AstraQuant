"""End-to-end integration test: real config -> correct bars for all 5 symbols.

Ties together core.config, core.timeframe, core.calendar, data.aggregation,
and data.validation using the project's actual config/settings.yaml and
config/strategies/*.yaml — this is the direct proof of PROJECT.md's Phase 3
done-criterion: "Correct bars for all 5 symbols incl. session-anchored 4h."
"""

from datetime import UTC, datetime, timedelta

from tradebot.core.calendar import MarketCalendar, Session
from tradebot.core.config import load_settings, load_strategy_configs
from tradebot.core.models import Bar
from tradebot.core.timeframe import AnchorMode, Timeframe
from tradebot.data.aggregation import RAW_MINUTE, aggregate
from tradebot.data.validation import validate_bar_series

SESSION_DATE = datetime(2026, 6, 15).date()
SESSION = Session(
    open=datetime(2026, 6, 15, 13, 30, tzinfo=UTC),
    close=datetime(2026, 6, 15, 20, 0, tzinfo=UTC),
)


class _FixedCalendarBackend:
    def get_sessions(self, start, end):
        return {SESSION_DATE: SESSION} if start <= SESSION_DATE <= end else {}


def _raw_minute_bars(symbol: str, start: datetime, count: int):
    return [
        Bar(
            symbol=symbol,
            timeframe=RAW_MINUTE,
            start=start + timedelta(minutes=i),
            end=start + timedelta(minutes=i + 1),
            open=100.0 + i * 0.01,
            high=100.5 + i * 0.01,
            low=99.5 + i * 0.01,
            close=100.2 + i * 0.01,
            volume=500.0,
        )
        for i in range(count)
    ]


def test_all_five_configured_symbols_produce_correct_bars(tmp_path):
    settings = load_settings()
    strategies = {s.symbol: s for s in load_strategy_configs()}
    market_types = {s.symbol: s.market_type for s in settings.symbols}

    assert set(market_types) == {"SPY", "QQQ", "BTC/USD", "GLD", "USO"}
    calendar = MarketCalendar(_FixedCalendarBackend(), cache_dir=tmp_path)

    for symbol, strategy in strategies.items():
        market_type = market_types[symbol]
        timeframe = Timeframe.from_config(strategy.timeframe, market_type)

        if timeframe.anchor == AnchorMode.SESSION_OPEN:
            raw = _raw_minute_bars(symbol, SESSION.open, 390)  # a full 6.5h RTH session
            bars = aggregate(
                raw, symbol, timeframe, calendar=calendar, session_dates=[SESSION_DATE]
            )
        else:
            raw = _raw_minute_bars(symbol, datetime(2026, 6, 15, 0, 0, tzinfo=UTC), 180)
            bars = aggregate(raw, symbol, timeframe)

        assert bars, f"{symbol} produced no bars"
        assert all(b.symbol == symbol for b in bars)
        assert all(b.timeframe == timeframe for b in bars)
        assert validate_bar_series(bars) == [], f"{symbol} bars failed validation"

    # The specific PROJECT.md §3 expectation for GLD/USO 4h bars:
    # a 6.5h session splits into exactly one full 4h bar and one partial 2.5h bar.
    for symbol in ("GLD", "USO"):
        timeframe = Timeframe.from_config(strategies[symbol].timeframe, "equity")
        raw = _raw_minute_bars(symbol, SESSION.open, 390)
        bars = aggregate(raw, symbol, timeframe, calendar=calendar, session_dates=[SESSION_DATE])
        assert len(bars) == 2
        assert bars[0].is_partial is False
        assert bars[1].is_partial is True
