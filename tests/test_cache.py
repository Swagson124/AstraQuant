"""Tests for tradebot.data.cache.BarCache: round-trip, determinism, corruption."""

from datetime import UTC, datetime, timedelta

from tradebot.core.models import Bar
from tradebot.data.aggregation import RAW_MINUTE
from tradebot.data.cache import BarCache

BASE = datetime(2026, 6, 15, 13, 30, tzinfo=UTC)


def _minute_bar(symbol: str, start: datetime, price: float = 100.0):
    return Bar(
        symbol=symbol,
        timeframe=RAW_MINUTE,
        start=start,
        end=start + timedelta(minutes=1),
        open=price,
        high=price + 0.1,
        low=price - 0.1,
        close=price + 0.05,
        volume=100.0,
    )


def test_read_on_empty_cache_returns_empty_list(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    assert cache.read("SPY", 2026) == []


def test_write_then_read_round_trip(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    bars = [_minute_bar("SPY", BASE + timedelta(minutes=i)) for i in range(5)]
    cache.write("SPY", 2026, bars)

    result = cache.read("SPY", 2026)
    assert len(result) == 5
    assert [b.start for b in result] == [b.start for b in bars]
    assert result[0].open == bars[0].open


def test_write_is_deterministic_regardless_of_input_order(tmp_path):
    bars = [_minute_bar("SPY", BASE + timedelta(minutes=i)) for i in range(5)]

    cache_a = BarCache(cache_dir=tmp_path / "a")
    cache_a.write("SPY", 2026, bars)

    cache_b = BarCache(cache_dir=tmp_path / "b")
    cache_b.write("SPY", 2026, list(reversed(bars)))

    assert cache_a.read("SPY", 2026) == cache_b.read("SPY", 2026)


def test_write_twice_is_idempotent(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    bars = [_minute_bar("SPY", BASE + timedelta(minutes=i)) for i in range(3)]
    cache.write("SPY", 2026, bars)
    cache.write("SPY", 2026, bars)

    assert cache.read("SPY", 2026) == bars


def test_write_merges_with_existing_cache_without_duplicating(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    first_batch = [_minute_bar("SPY", BASE + timedelta(minutes=i)) for i in range(3)]
    second_batch = [_minute_bar("SPY", BASE + timedelta(minutes=i)) for i in range(2, 5)]

    cache.write("SPY", 2026, first_batch)
    cache.write("SPY", 2026, second_batch)

    result = cache.read("SPY", 2026)
    assert len(result) == 5  # 0-4 minutes, overlap at 2 not duplicated
    assert [b.start for b in result] == [BASE + timedelta(minutes=i) for i in range(5)]


def test_replace_discards_stale_rows_in_a_namespace(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    namespace = "alpaca-crypto-us-none-complete-v1"
    stale = _minute_bar("BTC/USD", BASE.replace(second=30))
    canonical = _minute_bar("BTC/USD", BASE)
    cache.write("BTC/USD", 2026, [stale], namespace=namespace)

    cache.replace("BTC/USD", 2026, [canonical], namespace=namespace)

    assert cache.read("BTC/USD", 2026, namespace=namespace) == [canonical]


def test_separate_years_are_independent(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    cache.write("SPY", 2025, [_minute_bar("SPY", BASE.replace(year=2025))])
    cache.write("SPY", 2026, [_minute_bar("SPY", BASE)])

    assert len(cache.read("SPY", 2025)) == 1
    assert len(cache.read("SPY", 2026)) == 1


def test_provenance_namespaces_are_isolated(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    iex_bar = _minute_bar("SPY", BASE, price=100.0)
    sip_bar = _minute_bar("SPY", BASE, price=200.0)

    cache.write("SPY", 2026, [iex_bar], namespace="alpaca-equity-iex-raw")
    cache.write("SPY", 2026, [sip_bar], namespace="alpaca-equity-sip-all")

    assert cache.read("SPY", 2026, namespace="alpaca-equity-iex-raw") == [iex_bar]
    assert cache.read("SPY", 2026, namespace="alpaca-equity-sip-all") == [sip_bar]
    assert cache.read("SPY", 2026) == []


def test_symbol_with_slash_is_stored_safely(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    bars = [_minute_bar("BTC/USD", BASE)]
    cache.write("BTC/USD", 2026, bars)

    assert cache.read("BTC/USD", 2026) == bars
    # Filesystem path never contains the raw "/" from the symbol.
    assert (tmp_path / "BTC_USD" / "2026.parquet").exists()


def test_corrupt_cache_file_is_treated_as_a_miss_not_a_crash(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    corrupt_path = tmp_path / "SPY" / "2026.parquet"
    corrupt_path.parent.mkdir(parents=True)
    corrupt_path.write_bytes(b"not a real parquet file")

    assert cache.read("SPY", 2026) == []


def test_write_after_corruption_repairs_the_cache_file(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    corrupt_path = tmp_path / "SPY" / "2026.parquet"
    corrupt_path.parent.mkdir(parents=True)
    corrupt_path.write_bytes(b"not a real parquet file")

    bars = [_minute_bar("SPY", BASE)]
    cache.write("SPY", 2026, bars)

    assert cache.read("SPY", 2026) == bars
