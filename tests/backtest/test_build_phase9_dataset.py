"""Tests for scripts/build_phase9_dataset.py (Phase 9 Task 8: the
historical-dataset builder CLI).

Every test fakes every provider client (stock/crypto/trading) -- no real
Alpaca credentials, no real network call, ever. An autouse fixture
(`_deny_real_sockets`) replaces `socket.socket`/`socket.create_connection`
for the whole module, so any test that forgets to inject a fake and lets
`run_build`/`main` fall through to real client construction fails loudly
with `_RealNetworkAttempted` instead of silently reaching a real endpoint --
`test_forgetting_to_inject_a_client_is_caught_by_the_socket_denial_fixture`
proves the net itself actually catches that mistake.
"""

from __future__ import annotations

import ast
import json
import socket
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from alpaca.common.exceptions import APIError

import scripts.build_phase9_dataset as builder_module
import tradebot.backtest.dataset as dataset_module
from scripts.build_phase9_dataset import (
    _AUTHORIZED_BTC_GAP_WINDOWS,
    _BTC_GAP_POLICY_HASH,
    _BTC_GAP_POLICY_ID,
    BuildPhase9DatasetError,
    CredentialsMissingError,
    InvalidInputError,
    ManifestConflictError,
    _fetch_btc_bars,
    _fetch_equity_bars,
    _fill_calendar_gaps,
    _local_dir_path,
    _local_path,
    _parse_args,
    _ParsedArgs,
    _publish_dataset,
    _reject_url,
    _require_authorized_btc_gap_inventory,
    _require_credentials,
    _required_calendar_years,
    _validate_end,
    _validate_start,
    _write_bar_jsonl,
    main,
    run_build,
)
from tradebot.backtest.dataset import (
    DatasetFileMetadata,
    DatasetIntegrityError,
    DatasetMetadata,
    SyntheticGapRecord,
)
from tradebot.core.calendar import MarketCalendar, Session
from tradebot.core.models import Bar
from tradebot.core.timeframe import Timeframe
from tradebot.data.alpaca_historical import ALPACA_CRYPTO_LOCS, AlpacaFetchError
from tradebot.data.cache import DEFAULT_CACHE_DIR, BarCache

_EASTERN = ZoneInfo("America/New_York")
_SCRIPT_PATH = Path(__file__).resolve().parents[2] / "scripts" / "build_phase9_dataset.py"


class _RealNetworkAttempted(Exception):
    """Raised by the autouse socket-denial fixture below. If this ever
    surfaces, the test that raised it failed to inject every provider fake
    it needed before calling run_build/main."""


@pytest.fixture(autouse=True)
def _deny_real_sockets(monkeypatch):
    def _forbidden(*args, **kwargs):
        raise _RealNetworkAttempted("a test attempted to open a real network connection")

    monkeypatch.setattr(socket, "socket", _forbidden)
    monkeypatch.setattr(socket, "create_connection", _forbidden)


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


@dataclass
class _FakeAlpacaBar:
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float


class _FakeBarSet:
    def __init__(self, data: dict):
        self.data = data


class _FakeStockClient:
    """Returns the full canned bar list for whichever symbol is requested,
    regardless of the request's own start/end -- sufficient for tests whose
    fixed date range always resolves to exactly one missing sub-range per
    symbol against a fresh, empty BarCache. Records every StockBarsRequest
    for feed/adjustment/symbol assertions."""

    def __init__(self, bars_by_symbol: dict[str, list[_FakeAlpacaBar]]):
        self._bars_by_symbol = bars_by_symbol
        self.requests: list[object] = []

    def get_stock_bars(self, request):
        self.requests.append(request)
        symbol = request.symbol_or_symbols
        if symbol not in self._bars_by_symbol:
            raise AssertionError(f"unexpected symbol requested: {symbol!r}")
        return _FakeBarSet({symbol: list(self._bars_by_symbol[symbol])})


class _RejectingStockClient(_FakeStockClient):
    def get_stock_bars(self, request):
        self.requests.append(request)
        http_error = type("Resp", (), {"response": type("R", (), {"status_code": 401})()})()
        raise APIError('{"code": 40110000, "message": "unauthorized"}', http_error=http_error)


class _FakeCryptoClient:
    def __init__(self, bars_by_symbol: dict[str, list[_FakeAlpacaBar]]):
        self._bars_by_symbol = bars_by_symbol
        self.requests: list[object] = []
        self.feeds: list[object] = []

    def get_crypto_bars(self, request, feed=None):
        self.requests.append(request)
        self.feeds.append(feed)
        symbol = request.symbol_or_symbols
        if symbol not in self._bars_by_symbol:
            raise AssertionError(f"unexpected symbol requested: {symbol!r}")
        return _FakeBarSet({symbol: list(self._bars_by_symbol[symbol])})


class _FailIfCalled:
    """A stand-in for any client/factory object that must never be touched
    -- any attribute access proves a refusal happened too late."""

    def __getattr__(self, name):
        raise AssertionError(f"must not be accessed before validation: .{name}")


class _FixedCalendarBackend:
    def __init__(self, sessions: dict[date, Session]):
        self._sessions = sessions

    def get_sessions(self, start: date, end: date) -> dict[date, Session]:
        return {d: s for d, s in self._sessions.items() if start <= d <= end}


# ---------------------------------------------------------------------------
# Fixture builders
# ---------------------------------------------------------------------------


def _full_year_weekday_sessions(year: int) -> dict[date, Session]:
    sessions: dict[date, Session] = {}
    day = date(year, 1, 1)
    one_day = timedelta(days=1)
    while day.year == year:
        if day.weekday() < 5:
            open_ = datetime(day.year, day.month, day.day, 9, 30, tzinfo=_EASTERN).astimezone(UTC)
            close_ = datetime(day.year, day.month, day.day, 16, 0, tzinfo=_EASTERN).astimezone(UTC)
            sessions[day] = Session(open=open_, close=close_)
        day += one_day
    return sessions


def _flat_minute_bars(session: Session, price: float = 100.0) -> list[_FakeAlpacaBar]:
    bars = []
    minute = session.open
    while minute < session.close:
        bars.append(
            _FakeAlpacaBar(
                timestamp=minute, open=price, high=price, low=price, close=price, volume=100.0
            )
        )
        minute += timedelta(minutes=1)
    return bars


def _all_session_bars(sessions: dict[date, Session]) -> list[_FakeAlpacaBar]:
    bars = []
    for session in sessions.values():
        bars.extend(_flat_minute_bars(session))
    return bars


def _minute_crypto_bars(start: datetime, end_exclusive: datetime, price: float = 40000.0) -> list:
    bars = []
    moment = start
    while moment < end_exclusive:
        bars.append(
            _FakeAlpacaBar(
                timestamp=moment, open=price, high=price, low=price, close=price, volume=5.0
            )
        )
        moment += timedelta(minutes=1)
    return bars


def _minute_crypto_bars_with_gap(
    start: datetime,
    end_exclusive: datetime,
    gap: tuple[datetime, datetime],
    price: float = 40000.0,
) -> list:
    gap_start, gap_end = gap
    bars = []
    moment = start
    while moment < end_exclusive:
        if not (gap_start <= moment < gap_end):
            bars.append(
                _FakeAlpacaBar(
                    timestamp=moment, open=price, high=price, low=price, close=price, volume=5.0
                )
            )
        moment += timedelta(minutes=1)
    return bars


_ALL_2021_SESSIONS = _full_year_weekday_sessions(2021)
_JAN_2021_SESSIONS = {
    d: s for d, s in _ALL_2021_SESSIONS.items() if date(2021, 1, 4) <= d < date(2021, 2, 1)
}
_JAN_START = datetime(2021, 1, 4, tzinfo=UTC)
_FEB_START = datetime(2021, 2, 1, tzinfo=UTC)


def _calendar(tmp_path: Path) -> MarketCalendar:
    return MarketCalendar(
        _FixedCalendarBackend(_ALL_2021_SESSIONS), cache_dir=tmp_path / "calendar"
    )


def _minimal_args(tmp_path: Path, *, btc_loc: str = "us"):
    return _ParsedArgs(
        output_root=tmp_path,
        start=_JAN_START,
        end=_FEB_START,
        btc_loc=btc_loc,
        bar_cache_dir=tmp_path / "bar-cache",
    )


def _all_five_clients() -> tuple[_FakeStockClient, _FakeCryptoClient]:
    """January 2021 (`_minimal_args`' default range) genuinely intersects
    exactly one authorized Task 8 BTC/USD gap window (window 0,
    2021-01-11) -- `_require_authorized_btc_gap_inventory` now requires
    that exact window for any range that includes it, so this fixture's
    BTC/USD data reproduces the real outage rather than fabricating
    continuous coverage that no real acquisition run over this range could
    ever legitimately produce."""
    equity_bars = _all_session_bars(_JAN_2021_SESSIONS)
    stock_client = _FakeStockClient({s: equity_bars for s in ("SPY", "QQQ", "GLD", "USO")})
    crypto_client = _FakeCryptoClient(
        {
            "BTC/USD": _minute_crypto_bars_with_gap(
                _JAN_START, _FEB_START, _AUTHORIZED_BTC_GAP_WINDOWS[0]
            )
        }
    )
    return stock_client, crypto_client


# ---------------------------------------------------------------------------
# Pure validation functions
# ---------------------------------------------------------------------------


def test_validate_start_accepts_the_canonical_anchor():
    assert _validate_start("2021-01-04T00:00:00Z") == datetime(2021, 1, 4, tzinfo=UTC)


def test_validate_start_rejects_any_other_value():
    with pytest.raises(InvalidInputError, match="frozen"):
        _validate_start("2021-01-05T00:00:00Z")


def test_validate_end_requires_exact_utc_month_boundary():
    start = datetime(2021, 1, 4, tzinfo=UTC)
    with pytest.raises(InvalidInputError, match="month boundary"):
        _validate_end("2026-08-15T00:00:00Z", start)


def test_validate_end_rejects_naive_datetime():
    start = datetime(2021, 1, 4, tzinfo=UTC)
    with pytest.raises(InvalidInputError, match="UTC"):
        _validate_end("2026-08-01T00:00:00", start)


def test_validate_end_must_be_after_start():
    start = datetime(2021, 1, 4, tzinfo=UTC)
    with pytest.raises(InvalidInputError, match="after"):
        _validate_end("2020-01-01T00:00:00Z", start)


def test_validate_end_accepts_a_well_formed_month_boundary():
    start = datetime(2021, 1, 4, tzinfo=UTC)
    assert _validate_end("2026-08-01T00:00:00Z", start) == datetime(2026, 8, 1, tzinfo=UTC)


def test_require_credentials_raises_when_both_missing():
    with pytest.raises(CredentialsMissingError):
        _require_credentials({})


def test_require_credentials_raises_when_blank():
    with pytest.raises(CredentialsMissingError):
        _require_credentials({"ALPACA_API_KEY": "  ", "ALPACA_SECRET_KEY": "x"})


def test_require_credentials_raises_when_one_missing():
    with pytest.raises(CredentialsMissingError):
        _require_credentials({"ALPACA_API_KEY": "x"})


def test_require_credentials_returns_both_values_when_present():
    assert _require_credentials({"ALPACA_API_KEY": "a", "ALPACA_SECRET_KEY": "b"}) == ("a", "b")


def test_reject_url_rejects_url_shaped_value():
    with pytest.raises(InvalidInputError, match="URL"):
        _reject_url("https://evil.example/root", "--output-root")


def test_reject_url_accepts_a_plain_local_path():
    _reject_url("C:/Projects/TradingBot/data", "--output-root")


def test_local_dir_path_rejects_unc_path_before_filesystem_access(monkeypatch):
    def _unexpected_stat(_path):
        raise AssertionError("UNC paths must be refused before filesystem access")

    monkeypatch.setattr(Path, "is_dir", _unexpected_stat)
    with pytest.raises(InvalidInputError):
        _local_dir_path(r"\\server\share\root", "--output-root")


def test_local_cache_path_rejects_unc_path():
    with pytest.raises(InvalidInputError, match="local"):
        _local_path(r"\\server\share\cache", "--bar-cache-dir")


def test_local_cache_path_rejects_symlink(tmp_path: Path):
    target = tmp_path / "target"
    target.mkdir()
    link = tmp_path / "link"
    try:
        link.symlink_to(target, target_is_directory=True)
    except OSError:
        pytest.skip("symlink creation unavailable on this Windows host")

    with pytest.raises(InvalidInputError, match="reparse|symlink"):
        _local_path(str(link), "--bar-cache-dir")


def test_local_cache_path_rejects_mocked_reparse_ancestor(tmp_path: Path, monkeypatch):
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    original = builder_module._is_reparse_point

    def _cache_is_reparse(path: Path) -> bool:
        return path == cache_dir.absolute() or original(path)

    monkeypatch.setattr(builder_module, "_is_reparse_point", _cache_is_reparse)
    with pytest.raises(InvalidInputError, match="reparse"):
        _local_path(str(cache_dir), "--bar-cache-dir")


def test_local_dir_path_requires_existing_directory(tmp_path: Path):
    missing = tmp_path / "does-not-exist"
    with pytest.raises(InvalidInputError, match="does not exist"):
        _local_dir_path(str(missing), "--output-root")


def test_local_dir_path_accepts_an_existing_directory(tmp_path: Path):
    assert _local_dir_path(str(tmp_path), "--output-root") == tmp_path


def test_required_calendar_years_spans_start_through_last_included_year():
    start = datetime(2021, 1, 4, tzinfo=UTC)
    end = datetime(2026, 8, 1, tzinfo=UTC)
    assert _required_calendar_years(start, end) == (2021, 2022, 2023, 2024, 2025, 2026)


def test_required_calendar_years_excludes_the_boundary_year_itself():
    start = datetime(2021, 1, 4, tzinfo=UTC)
    end = datetime(2022, 1, 1, tzinfo=UTC)
    assert _required_calendar_years(start, end) == (2021,)


# ---------------------------------------------------------------------------
# CLI parsing
# ---------------------------------------------------------------------------


def test_help_exits_zero_and_never_needs_credentials(monkeypatch):
    monkeypatch.delenv("ALPACA_API_KEY", raising=False)
    monkeypatch.delenv("ALPACA_SECRET_KEY", raising=False)
    with pytest.raises(SystemExit) as excinfo:
        _parse_args(["--help"])
    assert excinfo.value.code == 0


def test_invalid_btc_loc_choice_exits_nonzero(tmp_path: Path):
    with pytest.raises(SystemExit) as excinfo:
        _parse_args(
            ["--output-root", str(tmp_path), "--end", "2026-08-01T00:00:00Z", "--btc-loc", "mars-1"]
        )
    assert excinfo.value.code != 0


def test_parse_args_builds_expected_namespace(tmp_path: Path):
    parsed = _parse_args(
        ["--output-root", str(tmp_path), "--end", "2026-08-01T00:00:00Z", "--btc-loc", "us"]
    )
    assert parsed.output_root == tmp_path
    assert parsed.start == datetime(2021, 1, 4, tzinfo=UTC)
    assert parsed.end == datetime(2026, 8, 1, tzinfo=UTC)
    assert parsed.btc_loc == "us"
    assert parsed.bar_cache_dir is None


# ---------------------------------------------------------------------------
# _fetch_equity_bars / _fetch_btc_bars / _write_bar_jsonl (composable pieces)
# ---------------------------------------------------------------------------


def test_fetch_equity_bars_requests_sip_feed_and_all_adjustment(tmp_path: Path):
    from tradebot.data.alpaca_historical import AlpacaHistoricalClient

    fake_stock = _FakeStockClient({"SPY": _all_session_bars(_JAN_2021_SESSIONS)})
    client = AlpacaHistoricalClient(
        stock_client=fake_stock,
        cache=BarCache(cache_dir=tmp_path / "cache"),
        feed="sip",
        adjustment="all",
    )
    calendar = _calendar(tmp_path)
    timeframe = Timeframe.from_config("15min", "equity")

    _fetch_equity_bars(client, calendar, "SPY", timeframe, _JAN_START, _FEB_START)

    assert len(fake_stock.requests) == 1
    request = fake_stock.requests[0]
    assert request.feed == "sip"
    assert request.adjustment == "all"
    assert request.symbol_or_symbols == "SPY"


@pytest.mark.parametrize("symbol", ["GLD", "USO"])
def test_fetch_equity_bars_preserves_the_trailing_partial_4hour_bar(tmp_path: Path, symbol: str):
    from tradebot.data.alpaca_historical import AlpacaHistoricalClient

    fake_stock = _FakeStockClient({symbol: _all_session_bars(_JAN_2021_SESSIONS)})
    client = AlpacaHistoricalClient(
        stock_client=fake_stock,
        cache=BarCache(cache_dir=tmp_path / "cache"),
        feed="sip",
        adjustment="all",
    )
    calendar = _calendar(tmp_path)
    timeframe = Timeframe.from_config("4hour", "equity")

    bars = _fetch_equity_bars(client, calendar, symbol, timeframe, _JAN_START, _FEB_START)

    first_day_bars = [b for b in bars if b.start.astimezone(_EASTERN).date() == date(2021, 1, 4)]
    assert len(first_day_bars) == 2
    assert first_day_bars[0].is_partial is False
    assert first_day_bars[0].end - first_day_bars[0].start == timedelta(hours=4)
    assert first_day_bars[1].is_partial is True
    assert first_day_bars[1].end - first_day_bars[1].start == timedelta(hours=2, minutes=30)


@pytest.mark.parametrize("loc", sorted(ALPACA_CRYPTO_LOCS))
def test_fetch_btc_bars_requests_the_exact_configured_loc(tmp_path: Path, loc):
    from tradebot.data.alpaca_historical import AlpacaHistoricalClient

    fake_crypto = _FakeCryptoClient(
        {"BTC/USD": _minute_crypto_bars(_JAN_START, _JAN_START + timedelta(hours=3))}
    )
    client = AlpacaHistoricalClient(
        crypto_client=fake_crypto, cache=BarCache(cache_dir=tmp_path / "cache"), crypto_loc=loc
    )
    timeframe = Timeframe.from_config("1hour", "crypto")

    bars = _fetch_btc_bars(client, timeframe, _JAN_START, _JAN_START + timedelta(hours=3))

    assert len(bars) == 3
    assert len(fake_crypto.feeds) == 1
    assert fake_crypto.feeds[0].value == loc


def test_fill_calendar_gaps_uses_previous_close_and_records_contiguous_run():
    timeframe = Timeframe.from_config("1hour", "crypto")
    first = Bar(
        symbol="BTC/USD",
        timeframe=timeframe,
        start=_JAN_START,
        end=_JAN_START + timedelta(hours=1),
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=2.0,
    )
    fourth = Bar(
        symbol="BTC/USD",
        timeframe=timeframe,
        start=_JAN_START + timedelta(hours=3),
        end=_JAN_START + timedelta(hours=4),
        open=104.0,
        high=105.0,
        low=103.0,
        close=104.5,
        volume=3.0,
    )

    bars, records = _fill_calendar_gaps(
        (first, fourth),
        symbol="BTC/USD",
        timeframe=timeframe,
        start=_JAN_START,
        end_exclusive=_JAN_START + timedelta(hours=4),
        raw_timeframe="1minute",
        policy_id="test-gap-policy-v1",
        policy_hash="deadbeef",
    )

    assert len(bars) == 4
    assert [bar.start for bar in bars] == [
        _JAN_START + timedelta(hours=offset) for offset in range(4)
    ]
    assert all(
        (bar.open, bar.high, bar.low, bar.close, bar.volume) == (100.5, 100.5, 100.5, 100.5, 0.0)
        for bar in bars[1:3]
    )
    assert len(records) == 1
    record = records[0]
    assert isinstance(record, SyntheticGapRecord)
    assert record.source == "alpaca"
    assert record.symbol == "BTC/USD"
    assert record.start == _JAN_START + timedelta(hours=1)
    assert record.end == _JAN_START + timedelta(hours=3)
    assert record.raw_timeframe == "1minute"
    assert record.target_timeframe == "1hour"
    assert record.missing_count == 2
    assert record.disposition == "carry_forward_previous_close"
    assert record.fill_method == "zero_volume_flat_ohlc"
    assert record.policy_id == "test-gap-policy-v1"
    assert record.policy_hash == "deadbeef"


def test_fill_calendar_gaps_refuses_when_first_bucket_has_no_price():
    timeframe = Timeframe.from_config("1hour", "crypto")
    first_available = Bar(
        symbol="BTC/USD",
        timeframe=timeframe,
        start=_JAN_START + timedelta(hours=1),
        end=_JAN_START + timedelta(hours=2),
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=2.0,
    )

    with pytest.raises(BuildPhase9DatasetError, match="cannot fill initial"):
        _fill_calendar_gaps(
            (first_available,),
            symbol="BTC/USD",
            timeframe=timeframe,
            start=_JAN_START,
            end_exclusive=_JAN_START + timedelta(hours=2),
            raw_timeframe="1minute",
            policy_id="test-gap-policy-v1",
            policy_hash="deadbeef",
        )


# ---------------------------------------------------------------------------
# _require_authorized_btc_gap_inventory: Task 8's exact observed BTC/USD
# carry-forward inventory (five runs, 14 total hours, max 7 contiguous
# hours -- reports/phase9/task8_acquisition_evidence.json)
# ---------------------------------------------------------------------------


def _gap_record_for_window(window: tuple[datetime, datetime], **overrides: object):
    window_start, window_end = window
    hours = int((window_end - window_start) / timedelta(hours=1))
    fields = dict(
        source="alpaca",
        symbol="BTC/USD",
        start=window_start,
        end=window_end,
        raw_timeframe="1minute",
        target_timeframe="1hour",
        missing_count=hours,
        disposition="carry_forward_previous_close",
        fill_method="zero_volume_flat_ohlc",
        policy_id=_BTC_GAP_POLICY_ID,
        policy_hash=_BTC_GAP_POLICY_HASH,
    )
    fields.update(overrides)
    return SyntheticGapRecord(**fields)


_FULL_TASK8_START = _JAN_START  # the canonical anchor, 2021-01-04T00:00:00Z
_FULL_TASK8_END = datetime(2026, 8, 1, tzinfo=UTC)


def test_authorized_btc_gap_inventory_is_exactly_five_runs_totaling_14_hours():
    assert len(_AUTHORIZED_BTC_GAP_WINDOWS) == 5
    total_hours = sum(
        int((end - start) / timedelta(hours=1)) for start, end in _AUTHORIZED_BTC_GAP_WINDOWS
    )
    assert total_hours == 14
    max_contiguous = max(
        int((end - start) / timedelta(hours=1)) for start, end in _AUTHORIZED_BTC_GAP_WINDOWS
    )
    assert max_contiguous == 7


def test_require_authorized_btc_gap_inventory_rejects_zero_records_over_the_full_task8_range():
    """TDD guard: the full canonical Task 8 range genuinely intersects all
    five authorized windows, so it requires all five -- an empty inventory
    is a *partial* reproduction of the real evidence and must never be
    silently accepted just because nothing was observed."""
    with pytest.raises(BuildPhase9DatasetError, match="missing"):
        _require_authorized_btc_gap_inventory(
            (), start=_FULL_TASK8_START, end_exclusive=_FULL_TASK8_END
        )


def test_require_authorized_btc_gap_inventory_rejects_a_single_authorized_window_as_incomplete():
    """A non-empty subset of what the requested range requires (even one
    drawn from the real inventory) must fail closed, never be silently
    accepted as a smaller-but-valid inventory."""
    record = _gap_record_for_window(_AUTHORIZED_BTC_GAP_WINDOWS[0])
    with pytest.raises(BuildPhase9DatasetError, match="missing"):
        _require_authorized_btc_gap_inventory(
            (record,), start=_FULL_TASK8_START, end_exclusive=_FULL_TASK8_END
        )


def test_require_authorized_btc_gap_inventory_accepts_zero_records_for_a_non_intersecting_range():
    """A narrow range that genuinely overlaps none of the five authorized
    windows legitimately requires zero records."""
    _require_authorized_btc_gap_inventory(
        (), start=datetime(2022, 3, 1, tzinfo=UTC), end_exclusive=datetime(2022, 4, 1, tzinfo=UTC)
    )  # must not raise


def test_require_authorized_btc_gap_inventory_accepts_a_narrow_range_matching_its_own_subset():
    """A narrow range must require exactly the authorized windows that
    intersect it -- not the full five-window inventory. Only window 0
    (2021-01-11) falls inside January 2021, so exactly that one record is
    the correct, complete reproduction for this range."""
    record = _gap_record_for_window(_AUTHORIZED_BTC_GAP_WINDOWS[0])
    _require_authorized_btc_gap_inventory(
        (record,), start=_JAN_START, end_exclusive=_FEB_START
    )  # must not raise


def test_require_authorized_btc_gap_inventory_rejects_a_window_outside_the_requested_range():
    """A genuinely authorized window that falls outside the requested
    range's own required subset must never be accepted just because it is
    authorized somewhere else in the Task 8 inventory."""
    record = _gap_record_for_window(_AUTHORIZED_BTC_GAP_WINDOWS[1])  # 2021-06-22, outside Jan 2021
    with pytest.raises(BuildPhase9DatasetError, match="outside the requested"):
        _require_authorized_btc_gap_inventory((record,), start=_JAN_START, end_exclusive=_FEB_START)


def test_require_authorized_btc_gap_inventory_accepts_the_complete_inventory():
    records = tuple(_gap_record_for_window(window) for window in _AUTHORIZED_BTC_GAP_WINDOWS)
    _require_authorized_btc_gap_inventory(
        records, start=_FULL_TASK8_START, end_exclusive=_FULL_TASK8_END
    )  # must not raise


def test_require_authorized_btc_gap_inventory_rejects_a_tampered_policy_id_or_hash():
    window = _AUTHORIZED_BTC_GAP_WINDOWS[0]
    records = tuple(_gap_record_for_window(w) for w in _AUTHORIZED_BTC_GAP_WINDOWS[1:])
    tampered = _gap_record_for_window(window, policy_id="tampered-policy-v1")
    with pytest.raises(BuildPhase9DatasetError, match="versioned Task 8 gap policy"):
        _require_authorized_btc_gap_inventory(
            (tampered, *records), start=_FULL_TASK8_START, end_exclusive=_FULL_TASK8_END
        )


def test_require_authorized_btc_gap_inventory_rejects_a_shifted_window():
    window_start, window_end = _AUTHORIZED_BTC_GAP_WINDOWS[0]
    shifted = _gap_record_for_window(
        (window_start + timedelta(hours=1), window_end + timedelta(hours=1))
    )
    with pytest.raises(BuildPhase9DatasetError, match="not part of the authorized"):
        _require_authorized_btc_gap_inventory(
            (shifted,), start=_FULL_TASK8_START, end_exclusive=_FULL_TASK8_END
        )


def test_require_authorized_btc_gap_inventory_rejects_an_excess_window():
    unauthorized = _gap_record_for_window(
        (datetime(2023, 3, 1, tzinfo=UTC), datetime(2023, 3, 1, 2, tzinfo=UTC))
    )
    with pytest.raises(BuildPhase9DatasetError, match="not part of the authorized"):
        _require_authorized_btc_gap_inventory(
            (unauthorized,), start=_FULL_TASK8_START, end_exclusive=_FULL_TASK8_END
        )


def test_require_authorized_btc_gap_inventory_rejects_a_trailing_extension():
    window_start, window_end = _AUTHORIZED_BTC_GAP_WINDOWS[0]
    extended = _gap_record_for_window((window_start, window_end + timedelta(hours=1)))
    with pytest.raises(BuildPhase9DatasetError, match="not part of the authorized"):
        _require_authorized_btc_gap_inventory(
            (extended,), start=_FULL_TASK8_START, end_exclusive=_FULL_TASK8_END
        )


def test_require_authorized_btc_gap_inventory_rejects_reusing_the_same_window_twice():
    record = _gap_record_for_window(_AUTHORIZED_BTC_GAP_WINDOWS[0])
    with pytest.raises(BuildPhase9DatasetError, match="authorized only once"):
        _require_authorized_btc_gap_inventory(
            (record, record), start=_FULL_TASK8_START, end_exclusive=_FULL_TASK8_END
        )


def test_write_bar_jsonl_is_deterministic_and_round_trips(tmp_path: Path):
    timeframe = Timeframe.from_config("15min", "equity")
    start = datetime(2021, 1, 4, 14, 30, tzinfo=UTC)
    bar = Bar(
        symbol="SPY",
        timeframe=timeframe,
        start=start,
        end=start + timedelta(minutes=15),
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1000.0,
    )
    path_a = tmp_path / "a.jsonl"
    path_b = tmp_path / "b.jsonl"
    _write_bar_jsonl(path_a, [bar])
    _write_bar_jsonl(path_b, [bar])
    assert path_a.read_bytes() == path_b.read_bytes()

    row = json.loads(path_a.read_text(encoding="utf-8").splitlines()[0])
    assert Bar.model_validate(row) == bar


def test_write_bar_jsonl_of_empty_sequence_writes_empty_file(tmp_path: Path):
    path = tmp_path / "empty.jsonl"
    _write_bar_jsonl(path, [])
    assert path.read_text(encoding="utf-8") == ""


# ---------------------------------------------------------------------------
# run_build orchestration
# ---------------------------------------------------------------------------


def test_run_build_refuses_missing_credentials_before_any_client_construction(tmp_path: Path):
    args = _minimal_args(tmp_path)
    with pytest.raises(CredentialsMissingError):
        run_build(
            args,
            env={},
            stock_client=_FailIfCalled(),
            crypto_client=_FailIfCalled(),
            trading_client=_FailIfCalled(),
            calendar_backend=_FailIfCalled(),
            bar_cache=_FailIfCalled(),
        )


def test_run_build_refuses_blank_credentials_before_any_client_construction(tmp_path: Path):
    args = _minimal_args(tmp_path)
    with pytest.raises(CredentialsMissingError):
        run_build(
            args,
            env={"ALPACA_API_KEY": "", "ALPACA_SECRET_KEY": "  "},
            stock_client=_FailIfCalled(),
            crypto_client=_FailIfCalled(),
            trading_client=_FailIfCalled(),
            calendar_backend=_FailIfCalled(),
        )


def test_run_build_revalidates_cache_path_after_parse_before_any_client_use(
    tmp_path: Path, monkeypatch
):
    args = _minimal_args(tmp_path)
    assert args.bar_cache_dir is not None
    args.bar_cache_dir.mkdir()
    original = builder_module._is_reparse_point

    def _cache_became_reparse(path: Path) -> bool:
        return path == args.bar_cache_dir.absolute() or original(path)

    monkeypatch.setattr(builder_module, "_is_reparse_point", _cache_became_reparse)
    with pytest.raises(InvalidInputError, match="reparse"):
        run_build(
            args,
            env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
            stock_client=_FailIfCalled(),
            crypto_client=_FailIfCalled(),
            calendar_backend=_FailIfCalled(),
        )


def test_run_build_validates_default_cache_path_before_any_client_use(tmp_path: Path, monkeypatch):
    args = _ParsedArgs(
        output_root=tmp_path,
        start=_JAN_START,
        end=_FEB_START,
        btc_loc="us",
        bar_cache_dir=None,
    )
    original = builder_module._is_reparse_point

    def _default_cache_is_reparse(path: Path) -> bool:
        return path == DEFAULT_CACHE_DIR.absolute() or original(path)

    monkeypatch.setattr(builder_module, "_is_reparse_point", _default_cache_is_reparse)
    with pytest.raises(InvalidInputError, match="reparse"):
        run_build(
            args,
            env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
            stock_client=_FailIfCalled(),
            crypto_client=_FailIfCalled(),
            calendar_backend=_FailIfCalled(),
        )


def test_forgetting_to_inject_a_client_is_caught_by_the_socket_denial_fixture(tmp_path: Path):
    """Proves the autouse net itself works: real credentials plus a missing
    calendar/trading_client injection must fall through to real
    TradingClient construction and a real network attempt -- caught here as
    _RealNetworkAttempted, never a silently-succeeding or hanging call."""
    args = _minimal_args(tmp_path)
    with pytest.raises(_RealNetworkAttempted):
        run_build(
            args,
            env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
            stock_client=_FailIfCalled(),
            crypto_client=_FailIfCalled(),
        )


def test_run_build_builds_and_publishes_all_five_symbols(tmp_path: Path):
    args = _minimal_args(tmp_path, btc_loc="us-1")
    fake_stock, fake_crypto = _all_five_clients()
    calendar_backend = _FixedCalendarBackend(_ALL_2021_SESSIONS)

    manifest = run_build(
        args,
        env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
        stock_client=fake_stock,
        crypto_client=fake_crypto,
        calendar_backend=calendar_backend,
        bar_cache=BarCache(cache_dir=tmp_path / "all-five-cache"),
    )

    assert {f.symbol for f in manifest.files} == {"SPY", "QQQ", "GLD", "USO", "BTC/USD"}
    expected_policies = {
        "SPY": ("sip", "all", 15, "minute"),
        "QQQ": ("sip", "all", 15, "minute"),
        "GLD": ("sip", "all", 4, "hour"),
        "USO": ("sip", "all", 4, "hour"),
        "BTC/USD": ("us-1", "none", 1, "hour"),
    }
    assert {
        evidence.symbol: (
            evidence.feed_or_venue,
            evidence.adjustment,
            evidence.timeframe.amount,
            evidence.timeframe.unit.value,
        )
        for evidence in manifest.files
    } == expected_policies
    assert {evidence.aggregation_policy for evidence in manifest.files} == {"exclude_partial"}
    btc_evidence = next(f for f in manifest.files if f.symbol == "BTC/USD")
    assert btc_evidence.feed_or_venue == "us-1"
    assert manifest.creation_boundary == _FEB_START
    assert (tmp_path / "phase9-dataset").is_dir()
    assert (tmp_path / "dataset_manifest.json").is_file()

    requested_equity_symbols = {r.symbol_or_symbols for r in fake_stock.requests}
    assert requested_equity_symbols == {"SPY", "QQQ", "GLD", "USO"}
    # 1 request for the whole month plus 1 sparse-coverage confirmation
    # retrieval for the one genuinely sparse day (window 0, 2021-01-11).
    assert len(fake_crypto.requests) == 2
    evidence_by_symbol = {evidence.symbol: evidence for evidence in manifest.files}
    for symbol in ("GLD", "USO"):
        rows = [
            json.loads(line)
            for line in (tmp_path / "phase9-dataset" / evidence_by_symbol[symbol].path)
            .read_text(encoding="utf-8")
            .splitlines()
        ]
        assert len(rows) == 2 * len(_JAN_2021_SESSIONS)
        assert sum(row["is_partial"] for row in rows) == len(_JAN_2021_SESSIONS)


def test_run_build_is_idempotent_on_an_identical_rerun(tmp_path: Path):
    args = _minimal_args(tmp_path, btc_loc="eu-1")
    calendar_backend = _FixedCalendarBackend(_ALL_2021_SESSIONS)

    stock_a, crypto_a = _all_five_clients()
    manifest_a = run_build(
        args,
        env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
        stock_client=stock_a,
        crypto_client=crypto_a,
        calendar_backend=calendar_backend,
    )
    bytes_a = (tmp_path / "dataset_manifest.json").read_bytes()

    stock_b, crypto_b = _all_five_clients()
    manifest_b = run_build(
        args,
        env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
        stock_client=stock_b,
        crypto_client=crypto_b,
        calendar_backend=calendar_backend,
    )
    bytes_b = (tmp_path / "dataset_manifest.json").read_bytes()

    assert bytes_a == bytes_b
    assert manifest_a.model_dump(mode="json") == manifest_b.model_dump(mode="json")


def test_run_build_bytes_are_independent_of_calendar_backend_order(tmp_path: Path):
    roots = (tmp_path / "forward", tmp_path / "reverse")
    for root in roots:
        root.mkdir()
    session_items = tuple(_ALL_2021_SESSIONS.items())
    manifests = []
    for root, sessions in zip(
        roots, (dict(session_items), dict(reversed(session_items))), strict=True
    ):
        stock, crypto = _all_five_clients()
        manifests.append(
            run_build(
                _minimal_args(root, btc_loc="bs-1"),
                env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
                stock_client=stock,
                crypto_client=crypto,
                calendar_backend=_FixedCalendarBackend(sessions),
                bar_cache=BarCache(cache_dir=root / "raw-cache"),
            )
        )

    assert (roots[0] / "dataset_manifest.json").read_bytes() == (
        roots[1] / "dataset_manifest.json"
    ).read_bytes()
    assert manifests[0].model_dump(mode="json") == manifests[1].model_dump(mode="json")


def test_run_build_refuses_a_different_btc_loc_without_changing_published_bytes(
    tmp_path: Path,
):
    stock, crypto = _all_five_clients()
    run_build(
        _minimal_args(tmp_path, btc_loc="us"),
        env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
        stock_client=stock,
        crypto_client=crypto,
        calendar_backend=_FixedCalendarBackend(_ALL_2021_SESSIONS),
        bar_cache=BarCache(cache_dir=tmp_path / "raw-cache"),
    )
    before = {
        path.relative_to(tmp_path).as_posix(): path.read_bytes()
        for path in tmp_path.rglob("*")
        if path.is_file() and "raw-cache" not in path.parts
    }
    stock, crypto = _all_five_clients()

    with pytest.raises((DatasetIntegrityError, ManifestConflictError)):
        run_build(
            _minimal_args(tmp_path, btc_loc="eu-1"),
            env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
            stock_client=stock,
            crypto_client=crypto,
            calendar_backend=_FixedCalendarBackend(_ALL_2021_SESSIONS),
            bar_cache=BarCache(cache_dir=tmp_path / "raw-cache"),
        )

    after = {
        path.relative_to(tmp_path).as_posix(): path.read_bytes()
        for path in tmp_path.rglob("*")
        if path.is_file() and "raw-cache" not in path.parts
    }
    assert after == before


def test_run_build_leaves_output_root_untouched_after_a_provider_failure(tmp_path: Path):
    before = sorted(tmp_path.iterdir())
    args = _minimal_args(tmp_path)
    fake_stock = _RejectingStockClient({})
    fake_crypto = _FakeCryptoClient({"BTC/USD": _minute_crypto_bars(_JAN_START, _FEB_START)})
    calendar_backend = _FixedCalendarBackend(_ALL_2021_SESSIONS)

    with pytest.raises(AlpacaFetchError):
        run_build(
            args,
            env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
            stock_client=fake_stock,
            crypto_client=fake_crypto,
            calendar_backend=calendar_backend,
        )

    after = sorted(tmp_path.iterdir())
    assert after == before
    assert not (tmp_path / "phase9-dataset").exists()
    assert not (tmp_path / "dataset_manifest.json").exists()
    assert not list(tmp_path.glob(".build-phase9-dataset-*"))


def test_incomplete_raw_day_is_not_published_and_a_complete_retry_heals(tmp_path: Path):
    args = _minimal_args(tmp_path)
    calendar_backend = _FixedCalendarBackend(_ALL_2021_SESSIONS)
    complete_equity = _all_session_bars(_JAN_2021_SESSIONS)
    incomplete_stock = _FakeStockClient(
        {
            "SPY": complete_equity[:1],
            **{symbol: complete_equity for symbol in ("QQQ", "GLD", "USO")},
        }
    )
    crypto = _FakeCryptoClient({"BTC/USD": _minute_crypto_bars(_JAN_START, _FEB_START)})
    cache = BarCache(cache_dir=tmp_path / "raw-cache")

    with pytest.raises(AlpacaFetchError, match="incomplete raw-minute coverage"):
        run_build(
            args,
            env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
            stock_client=incomplete_stock,
            crypto_client=crypto,
            calendar_backend=calendar_backend,
            bar_cache=cache,
        )

    assert not (tmp_path / "phase9-dataset").exists()
    assert not (tmp_path / "dataset_manifest.json").exists()
    complete_stock, complete_crypto = _all_five_clients()
    manifest = run_build(
        args,
        env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
        stock_client=complete_stock,
        crypto_client=complete_crypto,
        calendar_backend=calendar_backend,
        bar_cache=cache,
    )

    assert {evidence.symbol for evidence in manifest.files} == {
        "SPY",
        "QQQ",
        "GLD",
        "USO",
        "BTC/USD",
    }


def test_run_build_accepts_the_exact_gap_subset_its_narrow_range_requires(tmp_path: Path):
    """TDD guard: `_minimal_args`' range is January 2021 only, which
    intersects exactly one of the five authorized Task 8 BTC/USD gap
    windows -- a real provider outage matching that one window is the
    *complete*, correct reproduction for this narrow range, not a rejected
    partial one. `run_build` must publish it."""
    args = _minimal_args(tmp_path, btc_loc="us")
    stock_client, _ = _all_five_clients()
    window = _AUTHORIZED_BTC_GAP_WINDOWS[0]
    crypto_client = _FakeCryptoClient(
        {"BTC/USD": _minute_crypto_bars_with_gap(_JAN_START, _FEB_START, window)}
    )
    calendar_backend = _FixedCalendarBackend(_ALL_2021_SESSIONS)

    manifest = run_build(
        args,
        env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
        stock_client=stock_client,
        crypto_client=crypto_client,
        calendar_backend=calendar_backend,
        bar_cache=BarCache(cache_dir=tmp_path / "raw-cache"),
    )

    btc_evidence = next(f for f in manifest.files if f.symbol == "BTC/USD")
    assert len(btc_evidence.gap_summary) == 1
    assert (tmp_path / "phase9-dataset").is_dir()
    assert (tmp_path / "dataset_manifest.json").is_file()


def test_run_build_fails_closed_on_an_unauthorized_btc_gap_window(tmp_path: Path):
    args = _minimal_args(tmp_path, btc_loc="us")
    stock_client, _ = _all_five_clients()
    window_start, window_end = _AUTHORIZED_BTC_GAP_WINDOWS[0]
    shifted_window = (window_start + timedelta(hours=1), window_end + timedelta(hours=1))
    crypto_client = _FakeCryptoClient(
        {"BTC/USD": _minute_crypto_bars_with_gap(_JAN_START, _FEB_START, shifted_window)}
    )
    calendar_backend = _FixedCalendarBackend(_ALL_2021_SESSIONS)

    with pytest.raises(BuildPhase9DatasetError, match="not part of the authorized"):
        run_build(
            args,
            env={"ALPACA_API_KEY": "k", "ALPACA_SECRET_KEY": "s"},
            stock_client=stock_client,
            crypto_client=crypto_client,
            calendar_backend=calendar_backend,
            bar_cache=BarCache(cache_dir=tmp_path / "raw-cache"),
        )

    assert not (tmp_path / "phase9-dataset").exists()
    assert not (tmp_path / "dataset_manifest.json").exists()


# ---------------------------------------------------------------------------
# main() CLI wiring
# ---------------------------------------------------------------------------


def test_main_success_prints_summary_json_and_exits_0(tmp_path: Path, monkeypatch, capsys):
    monkeypatch.setenv("ALPACA_API_KEY", "fake-key-value")
    monkeypatch.setenv("ALPACA_SECRET_KEY", "fake-secret-value")
    fake_stock, fake_crypto = _all_five_clients()
    calendar_backend = _FixedCalendarBackend(_ALL_2021_SESSIONS)

    exit_code = main(
        ["--output-root", str(tmp_path), "--end", "2021-02-01T00:00:00Z", "--btc-loc", "us"],
        stock_client=fake_stock,
        crypto_client=fake_crypto,
        calendar_backend=calendar_backend,
        bar_cache=BarCache(cache_dir=tmp_path / "main-success-cache"),
    )

    assert exit_code == 0
    captured = capsys.readouterr()
    assert captured.err == ""
    summary = json.loads(captured.out)
    assert {f["symbol"] for f in summary["files"]} == {"SPY", "QQQ", "GLD", "USO", "BTC/USD"}
    assert "fake-key-value" not in captured.out
    assert "fake-secret-value" not in captured.out


def test_main_refuses_cleanly_without_credentials(monkeypatch, tmp_path: Path, capsys):
    monkeypatch.delenv("ALPACA_API_KEY", raising=False)
    monkeypatch.delenv("ALPACA_SECRET_KEY", raising=False)
    exit_code = main(
        ["--output-root", str(tmp_path), "--end", "2021-02-01T00:00:00Z", "--btc-loc", "us"],
        stock_client=_FailIfCalled(),
        crypto_client=_FailIfCalled(),
        trading_client=_FailIfCalled(),
        calendar_backend=_FailIfCalled(),
    )
    assert exit_code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "ALPACA_API_KEY" in captured.err


def test_main_never_leaks_credential_values_on_a_provider_refusal(
    tmp_path: Path, monkeypatch, capsys
):
    monkeypatch.setenv("ALPACA_API_KEY", "fake-key-value")
    monkeypatch.setenv("ALPACA_SECRET_KEY", "fake-secret-value")
    fake_stock = _RejectingStockClient({})
    fake_crypto = _FakeCryptoClient({"BTC/USD": _minute_crypto_bars(_JAN_START, _FEB_START)})
    calendar_backend = _FixedCalendarBackend(_ALL_2021_SESSIONS)

    exit_code = main(
        ["--output-root", str(tmp_path), "--end", "2021-02-01T00:00:00Z", "--btc-loc", "us"],
        stock_client=fake_stock,
        crypto_client=fake_crypto,
        calendar_backend=calendar_backend,
        bar_cache=BarCache(cache_dir=tmp_path / "main-refusal-cache"),
    )

    assert exit_code == 1
    captured = capsys.readouterr()
    assert "refused" in captured.err
    assert "fake-key-value" not in captured.err
    assert "fake-secret-value" not in captured.err


# ---------------------------------------------------------------------------
# _publish_dataset (build_dataset_manifest / verify_dataset_manifest wiring)
# ---------------------------------------------------------------------------


def _equity_bar_rows(
    symbol: str, timeframe: Timeframe, sessions: dict[date, Session], *, skip: date | None = None
) -> list[Bar]:
    bars: list[Bar] = []
    for day, session in sorted(sessions.items()):
        if day == skip:
            continue
        window_start = session.open
        while window_start < session.close:
            window_end = min(window_start + timeframe.nominal_duration, session.close)
            bars.append(
                Bar(
                    symbol=symbol,
                    timeframe=timeframe,
                    start=window_start,
                    end=window_end,
                    open=100.0,
                    high=100.0,
                    low=100.0,
                    close=100.0,
                    volume=1.0,
                    is_partial=(window_end - window_start) < timeframe.nominal_duration,
                )
            )
            window_start = window_end
    return bars


def _btc_bar_rows(timeframe: Timeframe) -> list[Bar]:
    """January 2021 genuinely intersects exactly one authorized Task 8
    BTC/USD gap window (window 0, 2021-01-11T06:00Z for 3 hours) --
    `verify_dataset_manifest` now unconditionally requires that exact
    window's gap_summary for any recorded range that includes it, so this
    fixture reproduces the real carry-forward bars for it rather than
    fabricating continuous coverage no real acquisition run over this range
    could ever legitimately produce."""
    gap_start, gap_end = _AUTHORIZED_BTC_GAP_WINDOWS[0]
    bars: list[Bar] = []
    previous_close = 40000.0
    moment = _JAN_START
    while moment < _FEB_START:
        if gap_start <= moment < gap_end:
            bars.append(
                Bar(
                    symbol="BTC/USD",
                    timeframe=timeframe,
                    start=moment,
                    end=moment + timeframe.nominal_duration,
                    open=previous_close,
                    high=previous_close,
                    low=previous_close,
                    close=previous_close,
                    volume=0.0,
                )
            )
        else:
            bars.append(
                Bar(
                    symbol="BTC/USD",
                    timeframe=timeframe,
                    start=moment,
                    end=moment + timeframe.nominal_duration,
                    open=40000.0,
                    high=40000.0,
                    low=40000.0,
                    close=40000.0,
                    volume=1.0,
                )
            )
        previous_close = bars[-1].close
        moment += timeframe.nominal_duration
    return bars


def _all_five_metadata_and_paths(
    root: Path, *, skip_day: date | None = None
) -> tuple[tuple[Path, ...], DatasetMetadata]:
    calendar_path = root / "calendar-2021.json"
    calendar_payload = {
        d.isoformat(): {"open": s.open.isoformat(), "close": s.close.isoformat()}
        for d, s in _ALL_2021_SESSIONS.items()
    }
    calendar_path.write_text(json.dumps(calendar_payload), encoding="utf-8")

    equity_15min = Timeframe.from_config("15min", "equity")
    equity_4hour = Timeframe.from_config("4hour", "equity")
    crypto_1hour = Timeframe.from_config("1hour", "crypto")

    spy_path = root / "spy.jsonl"
    qqq_path = root / "qqq.jsonl"
    gld_path = root / "gld.jsonl"
    uso_path = root / "uso.jsonl"
    btc_path = root / "btc.jsonl"

    _write_bar_jsonl(
        spy_path, _equity_bar_rows("SPY", equity_15min, _JAN_2021_SESSIONS, skip=skip_day)
    )
    _write_bar_jsonl(qqq_path, _equity_bar_rows("QQQ", equity_15min, _JAN_2021_SESSIONS))
    _write_bar_jsonl(gld_path, _equity_bar_rows("GLD", equity_4hour, _JAN_2021_SESSIONS))
    _write_bar_jsonl(uso_path, _equity_bar_rows("USO", equity_4hour, _JAN_2021_SESSIONS))
    _write_bar_jsonl(btc_path, _btc_bar_rows(crypto_1hour))

    paths = (btc_path, gld_path, qqq_path, spy_path, uso_path)
    files = (
        DatasetFileMetadata(
            source="alpaca",
            feed_or_venue="us",
            adjustment="none",
            symbol="BTC/USD",
            timeframe=crypto_1hour,
            gap_summary=(
                _gap_record_for_window(_AUTHORIZED_BTC_GAP_WINDOWS[0]).to_canonical_string(),
            ),
            aggregation_policy="exclude_partial",
        ),
        DatasetFileMetadata(
            source="alpaca",
            feed_or_venue="sip",
            adjustment="all",
            symbol="GLD",
            timeframe=equity_4hour,
            aggregation_policy="exclude_partial",
        ),
        DatasetFileMetadata(
            source="alpaca",
            feed_or_venue="sip",
            adjustment="all",
            symbol="QQQ",
            timeframe=equity_15min,
            aggregation_policy="exclude_partial",
        ),
        DatasetFileMetadata(
            source="alpaca",
            feed_or_venue="sip",
            adjustment="all",
            symbol="SPY",
            timeframe=equity_15min,
            aggregation_policy="exclude_partial",
        ),
        DatasetFileMetadata(
            source="alpaca",
            feed_or_venue="sip",
            adjustment="all",
            symbol="USO",
            timeframe=equity_4hour,
            aggregation_policy="exclude_partial",
        ),
    )
    metadata = DatasetMetadata(local_root=root, calendar_paths=(calendar_path,), files=files)
    return paths, metadata


def test_publish_dataset_builds_verifies_and_writes_manifest_json(tmp_path: Path):
    root = tmp_path / "root"
    root.mkdir()
    paths, metadata = _all_five_metadata_and_paths(root)

    manifest = _publish_dataset(root, paths, metadata)

    manifest_path = root / "dataset_manifest.json"
    assert manifest_path.exists()
    on_disk = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert "local_root" not in on_disk
    assert {f["symbol"] for f in on_disk["files"]} == {"SPY", "QQQ", "GLD", "USO", "BTC/USD"}
    assert {f.symbol for f in manifest.files} == {"SPY", "QQQ", "GLD", "USO", "BTC/USD"}


def test_publish_dataset_is_idempotent_on_identical_rerun(tmp_path: Path):
    root = tmp_path / "root"
    root.mkdir()
    paths, metadata = _all_five_metadata_and_paths(root)

    first = _publish_dataset(root, paths, metadata)
    before_bytes = (root / "dataset_manifest.json").read_bytes()
    second = _publish_dataset(root, paths, metadata)
    after_bytes = (root / "dataset_manifest.json").read_bytes()

    assert before_bytes == after_bytes
    assert first.model_dump(mode="json") == second.model_dump(mode="json")


def test_publish_dataset_refuses_a_divergent_rerun(tmp_path: Path):
    root = tmp_path / "root"
    root.mkdir()
    paths, metadata = _all_five_metadata_and_paths(root)
    _publish_dataset(root, paths, metadata)

    (root / "dataset_manifest.json").write_text(
        json.dumps({"schema_version": 1, "creation_boundary": "2099-01-01T00:00:00Z", "files": []}),
        encoding="utf-8",
    )

    with pytest.raises(ManifestConflictError):
        _publish_dataset(root, paths, metadata)


def test_publish_dataset_rejects_a_symlink_manifest_before_reading(tmp_path: Path):
    root = tmp_path / "root"
    root.mkdir()
    paths, metadata = _all_five_metadata_and_paths(root)
    target = tmp_path / "outside.json"
    target.write_text("{}", encoding="utf-8")
    manifest_path = root / "dataset_manifest.json"
    try:
        manifest_path.symlink_to(target)
    except OSError:
        pytest.skip("symlink creation unavailable on this Windows host")

    with pytest.raises(DatasetIntegrityError, match="reparse"):
        _publish_dataset(root, paths, metadata)
    assert not (root / "phase9-dataset").exists()


def test_publish_dataset_rejects_a_reparse_manifest_before_publication(tmp_path: Path, monkeypatch):
    root = tmp_path / "root"
    root.mkdir()
    paths, metadata = _all_five_metadata_and_paths(root)
    manifest_path = root / "dataset_manifest.json"
    manifest_path.write_text("{}", encoding="utf-8")
    original = dataset_module._is_reparse_point

    def _manifest_is_reparse(path: Path) -> bool:
        return path == manifest_path or original(path)

    monkeypatch.setattr(dataset_module, "_is_reparse_point", _manifest_is_reparse)
    with pytest.raises(DatasetIntegrityError, match="reparse"):
        _publish_dataset(root, paths, metadata)

    assert not (root / "phase9-dataset").exists()


def test_publish_dataset_propagates_a_gap_as_dataset_integrity_error(tmp_path: Path):
    root = tmp_path / "root"
    root.mkdir()
    ordered_days = sorted(_JAN_2021_SESSIONS)
    skipped_day = ordered_days[3]
    paths, metadata = _all_five_metadata_and_paths(root, skip_day=skipped_day)

    with pytest.raises(DatasetIntegrityError):
        _publish_dataset(root, paths, metadata)


def test_publish_dataset_never_publishes_or_writes_a_manifest_on_failure(tmp_path: Path):
    root = tmp_path / "root"
    root.mkdir()
    ordered_days = sorted(_JAN_2021_SESSIONS)
    skipped_day = ordered_days[3]
    paths, metadata = _all_five_metadata_and_paths(root, skip_day=skipped_day)
    before_after_fixture = {p.name for p in root.iterdir()}

    with pytest.raises(DatasetIntegrityError):
        _publish_dataset(root, paths, metadata)

    assert not (root / "phase9-dataset").exists()
    assert not (root / "dataset_manifest.json").exists()
    assert {p.name for p in root.iterdir()} == before_after_fixture


# ---------------------------------------------------------------------------
# Script purity / architecture-boundary style checks
# ---------------------------------------------------------------------------


def _module_ast() -> ast.Module:
    return ast.parse(_SCRIPT_PATH.read_text(encoding="utf-8"))


def _all_import_module_names(tree: ast.Module) -> set[str]:
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module)
    return modules


def test_script_has_no_execution_or_broker_import_surface():
    modules = _all_import_module_names(_module_ast())
    forbidden_roots = {"tradebot.execution", "tradebot.brokers"}
    offenders = [
        module
        for module in modules
        if any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert offenders == []


def test_script_never_calls_an_order_mutation_method():
    text = _SCRIPT_PATH.read_text(encoding="utf-8")
    forbidden_substrings = (
        "submit_order",
        "place_order",
        "cancel_order",
        "replace_order",
        "close_position",
    )
    offenders = [s for s in forbidden_substrings if s in text]
    assert offenders == []


def test_script_never_reads_wall_clock():
    tree = _module_ast()
    forbidden_calls = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            target = node.func
            name = target.attr if isinstance(target, ast.Attribute) else getattr(target, "id", None)
            if name in {"now", "today", "utcnow"}:
                forbidden_calls.append((name, node.lineno))
    assert forbidden_calls == []


def test_script_never_declares_a_paper_or_live_flag():
    tree = _module_ast()
    flag_names = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "add_argument"
        ):
            for arg in node.args:
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    flag_names.append(arg.value)
    forbidden_substrings = ("paper", "live", "gate-a", "gate_a")
    offenders = [
        flag
        for flag in flag_names
        if any(substring in flag.lower() for substring in forbidden_substrings)
    ]
    assert offenders == []
    assert flag_names, "build_phase9_dataset.py must declare its documented CLI flags"


def test_script_compiles_cleanly():
    compile(_SCRIPT_PATH.read_text(encoding="utf-8"), str(_SCRIPT_PATH), "exec")


def test_base_error_hierarchy():
    assert issubclass(CredentialsMissingError, BuildPhase9DatasetError)
    assert issubclass(InvalidInputError, BuildPhase9DatasetError)
    assert issubclass(ManifestConflictError, BuildPhase9DatasetError)
