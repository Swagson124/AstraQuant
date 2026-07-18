"""Validate a bar series: ordering, duplicates, gaps, and consistency.

Bar itself already enforces OHLC/volume invariants at construction time
(core.models.Bar). This module checks properties only visible across a
*series* of bars. Issues are returned as warnings, never raised — real
market data has legitimate gaps (halts, thin trading), and Phase 3 is data
plumbing, not a policy layer that decides what's tradeable.

`bars` is expected to be one contiguous run — one session's aggregated
bars, or one day's raw bars — not multiple non-contiguous sessions. Passing
bars from several separate sessions concatenated together will report the
overnight/weekend boundary as a spurious gap; validate per session instead.
"""

from __future__ import annotations

from tradebot.core.models import Bar


def validate_bar_series(bars: list[Bar]) -> list[str]:
    """Return human-readable warnings for issues found in `bars`.

    Does not mutate or filter `bars` — callers decide what to do with the
    warnings (e.g. log them via core.logging_config).
    """
    warnings: list[str] = []
    if not bars:
        return warnings

    first = bars[0]
    seen_starts: set = set()
    previous: Bar | None = None

    for bar in bars:
        if bar.symbol != first.symbol:
            warnings.append(f"Mixed symbols in series: {first.symbol!r} and {bar.symbol!r}")
        if bar.timeframe != first.timeframe:
            warnings.append(
                f"Mixed timeframes in series: {first.timeframe!r} and {bar.timeframe!r}"
            )

        if bar.start in seen_starts:
            warnings.append(f"Duplicate bar start timestamp: {bar.start.isoformat()}")
        seen_starts.add(bar.start)

        if previous is not None:
            if bar.start < previous.start:
                warnings.append(
                    f"Out-of-order bars: {bar.start.isoformat()} "
                    f"appears after {previous.start.isoformat()}"
                )
            elif bar.start > previous.end:
                warnings.append(
                    f"Gap detected between {previous.end.isoformat()} and {bar.start.isoformat()}"
                )
        previous = bar

    return warnings
