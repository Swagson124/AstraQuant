"""Read-only empirical verification of Alpaca's live paper API behavior.

Phase 4 step 1 (per Cowork's Phase 3 review, PROJECT.md §12): nothing in the
data layer has touched the real Alpaca API yet — core/calendar.py and
data/alpaca_historical.py were built from Alpaca's documented/source-verified
behavior, never exercised live. This script checks those assumptions against
real paper-account data and prints findings. It places no orders, cancels
nothing, and does not modify account state — the only writes are to the
local Parquet cache under data/cache/, exactly as production code would do.

Requires ALPACA_API_KEY/ALPACA_SECRET_KEY in .env (see .env.example).
"""

from __future__ import annotations

import os
from datetime import date, timedelta

from dotenv import load_dotenv

load_dotenv()

SYMBOLS = [
    ("SPY", "equity"),
    ("QQQ", "equity"),
    ("GLD", "equity"),
    ("USO", "equity"),
    ("BTC/USD", "crypto"),
]


def check_calendar_raw(trading_client) -> None:
    """Bypass our AlpacaCalendarBackend to inspect Alpaca's raw Calendar
    field types directly — this is the assumption core/calendar.py was
    built on (naive exchange-local datetimes), verified here before trusting
    our own wrapper around it."""
    from alpaca.trading.requests import GetCalendarRequest

    print("\n=== Raw calendar field check (core/calendar.py's naive-ET assumption) ===")
    days = trading_client.get_calendar(
        GetCalendarRequest(start=date(2026, 6, 1), end=date(2026, 6, 5))
    )
    for day in days[:3]:
        print(
            f"date={day.date}  open={day.open!r} tzinfo={day.open.tzinfo!r}  "
            f"close={day.close!r} tzinfo={day.close.tzinfo!r}"
        )
    print(
        "ASSUMPTION HELD"
        if all(d.open.tzinfo is None for d in days)
        else "ASSUMPTION VIOLATED: open/close are not naive — core/calendar.py's "
        "AlpacaCalendarBackend needs fixing"
    )


def check_calendar_wrapped(calendar) -> None:
    print("\n=== Our MarketCalendar (AlpacaCalendarBackend) sanity check ===")
    session = calendar.session_for_date(date(2026, 6, 15))
    print(f"2026-06-15 session: {session}")
    if session is not None:
        print(f"open tzinfo={session.open.tzinfo}  close tzinfo={session.close.tzinfo}")


def check_end_date_inclusivity(historical_client, calendar) -> None:
    """The critical, easy-to-get-wrong check: does requesting a single-day
    range [end, end] with end as a bare date actually return that day's
    bars, or does the API/SDK treat a bare date as midnight (excluding the
    whole session, which starts well after midnight UTC)?"""
    print("\n=== End-date inclusivity check ===")
    single_day = date(2026, 6, 15)
    bars = historical_client.fetch_raw_bars(
        "SPY", "equity", single_day, single_day, calendar=calendar
    )
    print(f"Requested [start=end={single_day}] for SPY -> {len(bars)} bars")
    if bars:
        print(f"  first={bars[0].start}  last={bars[-1].start}")
        print("  END-DATE IS INCLUSIVE (our fetch_raw_bars passes bare dates correctly)")
    else:
        print(
            "  NO BARS RETURNED — investigate: either the date is a real gap, or "
            "end-as-bare-date is being truncated to midnight and excluding the session"
        )


def check_bars_and_gaps(historical_client, calendar) -> None:
    from tradebot.data.validation import validate_bar_series

    print("\n=== Per-symbol coverage, gaps (watch USO), tz, volume ===")
    end = date.today() - timedelta(days=1)
    start = end - timedelta(days=6)

    for symbol, market_type in SYMBOLS:
        print(f"\n--- {symbol} ({market_type}) ---")
        cal = calendar if market_type == "equity" else None
        bars = historical_client.fetch_raw_bars(symbol, market_type, start, end, calendar=cal)
        print(f"requested [{start}, {end}] -> {len(bars)} raw 1-min bars")

        if not bars:
            print("NO BARS RETURNED")
            continue

        print(f"first.start={bars[0].start!r} (tzinfo={bars[0].start.tzinfo})")
        print(f"last.start={bars[-1].start!r} (tzinfo={bars[-1].start.tzinfo})")

        volumes = [b.volume for b in bars]
        zero_volume_count = sum(1 for v in volumes if v == 0)
        print(
            f"volume: min={min(volumes)} max={max(volumes)} "
            f"zero_count={zero_volume_count}/{len(volumes)}"
        )

        days_covered = sorted({b.start.date() for b in bars})
        print(f"distinct days with data: {days_covered}")

        warnings = validate_bar_series(bars)
        print(f"validate_bar_series: {len(warnings)} warning(s)")
        for w in warnings[:10]:
            print(f"  - {w}")
        if len(warnings) > 10:
            print(f"  ... and {len(warnings) - 10} more")


def check_order_types() -> None:
    """Sourced from Alpaca's documentation, not live-tested — this script is
    read-only and places no orders. Verified 2026-07 against
    docs.alpaca.markets/docs/crypto-orders and /us/docs/orders-at-alpaca."""
    print("\n=== Order type support per asset class (documentation, not live-tested) ===")
    print(
        "Equity:  market, limit, stop, stop_limit, trailing_stop, bracket, OCO, OTO\n"
        "         time_in_force: day, gtc, opg, cls, ioc, fok"
    )
    print(
        "Crypto:  market, limit, stop_limit ONLY — no plain stop, no trailing_stop\n"
        "         time_in_force: gtc, ioc ONLY"
    )
    print(
        "=> BTC momentum breakout's 2x ATR trailing stop (SPEC.md) has no native "
        "crypto order type.\n"
        "=> The execution engine must synthesize trailing-stop / stop-loss behavior "
        "for crypto by monitoring price and submitting market or stop_limit orders "
        "when triggered — this is engine-side logic, not something Alpaca provides."
    )


def check_account(trading_client) -> None:
    print("\n=== Account status ===")
    account = trading_client.get_account()
    print(f"status={account.status}  currency={account.currency}")
    print(f"pattern_day_trader={account.pattern_day_trader}")
    print(f"trading_blocked={account.trading_blocked}")
    print(f"cash={account.cash}  equity={account.equity}  buying_power={account.buying_power}")


def main() -> None:
    from alpaca.data.historical import CryptoHistoricalDataClient, StockHistoricalDataClient
    from alpaca.trading.client import TradingClient

    from tradebot.core.calendar import AlpacaCalendarBackend, MarketCalendar
    from tradebot.data.alpaca_historical import AlpacaHistoricalClient

    api_key = os.environ["ALPACA_API_KEY"]
    secret_key = os.environ["ALPACA_SECRET_KEY"]

    trading_client = TradingClient(api_key, secret_key, paper=True)
    stock_client = StockHistoricalDataClient(api_key, secret_key)
    crypto_client = CryptoHistoricalDataClient(api_key, secret_key)

    calendar = MarketCalendar(AlpacaCalendarBackend(trading_client=trading_client))
    historical_client = AlpacaHistoricalClient(
        stock_client=stock_client, crypto_client=crypto_client, feed="iex"
    )

    check_calendar_raw(trading_client)
    check_calendar_wrapped(calendar)
    check_end_date_inclusivity(historical_client, calendar)
    check_bars_and_gaps(historical_client, calendar)
    check_order_types()
    check_account(trading_client)


if __name__ == "__main__":
    main()
