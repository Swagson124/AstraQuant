"""Local Parquet cache for raw 1-minute bars, keyed by symbol + year.

Deterministic: the merged result for a given (symbol, year) is a function
only of what's been written to it — same bars in, same bars out, regardless
of write order (merge key is bar.start; writing the same bars in a
different order produces an identical cached file). Cache files live under
data/cache/bars/ (gitignored — see .gitignore's /data/ rule; never
committed). Corruption (unreadable/malformed Parquet) is detected on read
and treated as a full miss for that file, never a crash.

Deciding *which* sub-range is missing and needs fetching from Alpaca is the
historical client's job (it has calendar access to know what "should"
exist) — this module only reads and writes what it's given.
"""

from __future__ import annotations

import re
from pathlib import Path

import pandas as pd

from tradebot.core.models import Bar
from tradebot.data.aggregation import RAW_MINUTE

DEFAULT_CACHE_DIR = Path(__file__).resolve().parents[3] / "data" / "cache" / "bars"

_COLUMNS = ["start", "end", "open", "high", "low", "close", "volume"]
_SAFE_NAMESPACE = re.compile(r"^[A-Za-z0-9_.-]+$")


def _safe_symbol(symbol: str) -> str:
    """Filesystem-safe symbol name — e.g. "BTC/USD" -> "BTC_USD"."""
    return symbol.replace("/", "_")


class BarCache:
    """Per-(symbol, year) Parquet cache of raw 1-minute bars."""

    def __init__(self, cache_dir: Path = DEFAULT_CACHE_DIR) -> None:
        self._cache_dir = cache_dir

    def _path(self, symbol: str, year: int, *, namespace: str | None = None) -> Path:
        base = self._cache_dir
        if namespace is not None:
            if not _SAFE_NAMESPACE.fullmatch(namespace):
                raise ValueError("cache namespace must be one safe path component")
            base /= namespace
        return base / _safe_symbol(symbol) / f"{year}.parquet"

    def read(self, symbol: str, year: int, *, namespace: str | None = None) -> list[Bar]:
        """Return cached raw 1-min bars for symbol/year, sorted by start.

        Returns [] on a cache miss or on a corrupt/unreadable file — corruption
        is never raised as an error, only treated as if nothing were cached.
        """
        path = self._path(symbol, year, namespace=namespace)
        if not path.exists():
            return []
        try:
            df = pd.read_parquet(path)
            if list(df.columns) != _COLUMNS:
                raise ValueError("unexpected cache schema")
        except Exception:
            return []

        try:
            return [
                Bar(
                    symbol=symbol,
                    timeframe=RAW_MINUTE,
                    start=row.start.to_pydatetime(),
                    end=row.end.to_pydatetime(),
                    open=row.open,
                    high=row.high,
                    low=row.low,
                    close=row.close,
                    volume=row.volume,
                )
                for row in df.itertuples()
            ]
        except Exception:
            return []

    def write(
        self,
        symbol: str,
        year: int,
        bars: list[Bar],
        *,
        namespace: str | None = None,
    ) -> None:
        """Merge `bars` into the existing cache for symbol/year.

        Merge is keyed by bar.start and always re-sorted before writing, so
        the resulting cache is independent of write order or call count.
        """
        merged = {b.start: b for b in self.read(symbol, year, namespace=namespace)}
        for b in bars:
            merged[b.start] = b
        self._write_exact(symbol, year, list(merged.values()), namespace=namespace)

    def replace(
        self,
        symbol: str,
        year: int,
        bars: list[Bar],
        *,
        namespace: str | None = None,
    ) -> None:
        """Replace one cache partition with exactly `bars`, sorted by start."""
        deduplicated = {bar.start: bar for bar in bars}
        self._write_exact(symbol, year, list(deduplicated.values()), namespace=namespace)

    def _write_exact(
        self,
        symbol: str,
        year: int,
        bars: list[Bar],
        *,
        namespace: str | None,
    ) -> None:
        ordered = sorted(bars, key=lambda b: b.start)

        path = self._path(symbol, year, namespace=namespace)
        path.parent.mkdir(parents=True, exist_ok=True)
        df = pd.DataFrame(
            {
                "start": [b.start for b in ordered],
                "end": [b.end for b in ordered],
                "open": [b.open for b in ordered],
                "high": [b.high for b in ordered],
                "low": [b.low for b in ordered],
                "close": [b.close for b in ordered],
                "volume": [b.volume for b in ordered],
            }
        )
        df.to_parquet(path, index=False)
