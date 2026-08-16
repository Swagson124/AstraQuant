"""Market calendar: session open/close per date, DST-safe by construction.

Source of truth is Alpaca's calendar endpoint (per PROJECT.md §11, we don't
hand-maintain a holiday table). alpaca-py's Calendar model returns `open`/
`close` as naive datetimes representing exchange-local (America/New_York)
wall-clock time — Alpaca's raw REST schema is just "09:30"/"16:00" strings
with no timezone attached. We attach America/New_York here and convert to
UTC; this is the only place DST logic lives, because Python's zoneinfo
resolves the correct UTC offset for any date automatically. Everything
downstream only ever sees UTC.

Early closes and holidays need no special-casing: whatever open/close (or
absence of an entry) Alpaca's calendar returns for a date is trusted as-is.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Protocol
from zoneinfo import ZoneInfo

EASTERN = ZoneInfo("America/New_York")

DEFAULT_CACHE_DIR = Path(__file__).resolve().parents[3] / "data" / "cache" / "calendar"
DEFAULT_CACHE_TTL = timedelta(days=7)


@dataclass(frozen=True)
class Session:
    """A single trading session's open/close, both timezone-aware UTC."""

    open: datetime
    close: datetime


class CalendarBackend(Protocol):
    """Source of raw session data for a date range."""

    def get_sessions(self, start: date, end: date) -> dict[date, Session]:
        """Return sessions for every trading day in [start, end]. Closed
        days (weekends, holidays) are simply absent from the result."""
        ...


class AlpacaCalendarBackend:
    """Wraps alpaca-py's TradingClient.get_calendar().

    Requires ALPACA_API_KEY/ALPACA_SECRET_KEY (see .env.example). Not yet
    exercised against the live endpoint — no credentials exist in this repo
    yet (PROJECT.md §11). Verify empirically once .env is populated.
    """

    def __init__(self, trading_client: object | None = None) -> None:
        self._trading_client = trading_client

    def _client(self):
        if self._trading_client is not None:
            return self._trading_client

        import os

        from alpaca.trading.client import TradingClient

        self._trading_client = TradingClient(
            api_key=os.environ["ALPACA_API_KEY"],
            secret_key=os.environ["ALPACA_SECRET_KEY"],
            paper=True,
        )
        return self._trading_client

    def get_sessions(self, start: date, end: date) -> dict[date, Session]:
        from alpaca.trading.requests import GetCalendarRequest

        days = self._client().get_calendar(GetCalendarRequest(start=start, end=end))
        return {
            day.date: Session(
                open=day.open.replace(tzinfo=EASTERN).astimezone(UTC),
                close=day.close.replace(tzinfo=EASTERN).astimezone(UTC),
            )
            for day in days
        }


class MarketCalendar:
    """Session lookup for equities, with a local per-year JSON cache."""

    def __init__(
        self,
        backend: CalendarBackend,
        cache_dir: Path = DEFAULT_CACHE_DIR,
        cache_ttl: timedelta = DEFAULT_CACHE_TTL,
    ) -> None:
        self._backend = backend
        self._cache_dir = cache_dir
        self._cache_ttl = cache_ttl
        self._memory_cache: dict[int, dict[date, Session]] = {}

    def session_for_date(self, d: date) -> Session | None:
        """Return the session for `d`, or None if the market is closed."""
        return self._sessions_for_year(d.year).get(d)

    def _sessions_for_year(self, year: int) -> dict[date, Session]:
        if year in self._memory_cache:
            return self._memory_cache[year]

        cache_file = self._cache_dir / f"{year}.json"
        cached = self._read_cache_if_fresh(cache_file)
        if cached is not None:
            self._memory_cache[year] = cached
            return cached

        sessions = self._backend.get_sessions(date(year, 1, 1), date(year, 12, 31))
        self._memory_cache[year] = sessions
        self._write_cache(cache_file, sessions)
        return sessions

    def _read_cache_if_fresh(self, cache_file: Path) -> dict[date, Session] | None:
        if not cache_file.exists():
            return None
        age = datetime.now(UTC) - datetime.fromtimestamp(cache_file.stat().st_mtime, tz=UTC)
        if age >= self._cache_ttl:
            return None
        try:
            raw = json.loads(cache_file.read_text(encoding="utf-8"))
            return {
                date.fromisoformat(k): Session(
                    open=datetime.fromisoformat(v["open"]),
                    close=datetime.fromisoformat(v["close"]),
                )
                for k, v in raw.items()
            }
        except (json.JSONDecodeError, KeyError, ValueError):
            # Corrupt cache file: treat as a miss and refetch from the backend.
            return None

    @staticmethod
    def _write_cache(cache_file: Path, sessions: dict[date, Session]) -> None:
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            d.isoformat(): {"open": s.open.isoformat(), "close": s.close.isoformat()}
            for d, s in sorted(sessions.items())
        }
        cache_file.write_text(
            json.dumps(payload, sort_keys=True, separators=(",", ":")), encoding="utf-8"
        )
