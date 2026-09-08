"""Tests for tradebot.backtest.dataset: local JSONL dataset-manifest
construction and integrity verification (Phase 9 Task 4)."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from tradebot.backtest.dataset import (
    AUTHORIZED_BTC_GAP_WINDOWS,
    BTC_GAP_POLICY_HASH,
    BTC_GAP_POLICY_ID,
    DatasetFileMetadata,
    DatasetIntegrityError,
    DatasetMetadata,
    SyntheticGapRecord,
    build_dataset_manifest,
    required_btc_gap_windows,
    verify_dataset_manifest,
)
from tradebot.backtest.validation_models import DatasetManifest
from tradebot.core.timeframe import Timeframe

_TIMEFRAME = Timeframe.from_config("1hour", "crypto")
_EASTERN = ZoneInfo("America/New_York")
_ALPACA_CRYPTO_LOCS = ("bs-1", "eu-1", "us", "us-1", "us-2")


def _bar_row(hour: int, **overrides: object) -> dict:
    start = datetime(2021, 1, 4, hour, tzinfo=UTC)
    end = datetime(2021, 1, 4, hour + 1, tzinfo=UTC)
    row = {
        "symbol": "BTC/USD",
        "timeframe": _TIMEFRAME.model_dump(mode="json"),
        "start": start.isoformat(),
        "end": end.isoformat(),
        "open": 100.0,
        "high": 101.0,
        "low": 99.0,
        "close": 100.5,
        "volume": 10.0,
    }
    row.update(overrides)
    return row


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")


def _metadata(
    local_root: Path,
    symbol: str = "BTC/USD",
    timeframe: Timeframe = _TIMEFRAME,
    calendar_paths: tuple[Path, ...] = (),
) -> DatasetMetadata:
    return DatasetMetadata(
        local_root=local_root,
        calendar_paths=calendar_paths,
        files=(
            DatasetFileMetadata(
                source="alpaca",
                feed_or_venue="us",
                adjustment="none",
                symbol=symbol,
                timeframe=timeframe,
                aggregation_policy="exclude_partial",
            ),
        ),
    )


def _build_manifest(tmp_path: Path, rows: list[dict] | None = None, symbol: str = "BTC/USD"):
    path = tmp_path / "btc_usd_1hour.jsonl"
    _write_jsonl(path, rows if rows is not None else [_bar_row(h) for h in range(3)])
    return build_dataset_manifest((path,), _metadata(tmp_path, symbol=symbol))


def _equity_row(symbol: str, timeframe: Timeframe) -> dict:
    start = datetime(2021, 1, 4, 14, 30, tzinfo=UTC)
    return {
        **_bar_row(0),
        "symbol": symbol,
        "timeframe": timeframe.model_dump(mode="json"),
        "start": start.isoformat(),
        "end": (start + timeframe.nominal_duration).isoformat(),
    }


def _frozen_sessions(
    start: date = date(2021, 1, 4), end: date = date(2021, 12, 31)
) -> dict[date, tuple[datetime, datetime]]:
    sessions: dict[date, tuple[datetime, datetime]] = {}
    current = start
    while current <= end:
        if current.weekday() < 5:
            sessions[current] = (
                datetime.combine(current, time(9, 30), tzinfo=_EASTERN).astimezone(UTC),
                datetime.combine(current, time(16, 0), tzinfo=_EASTERN).astimezone(UTC),
            )
        current += timedelta(days=1)
    return sessions


def _write_frozen_calendar(path: Path, sessions: dict[date, tuple[datetime, datetime]]) -> None:
    path.write_text(
        json.dumps(
            {
                session_date.isoformat(): {
                    "open": session_open.isoformat(),
                    "close": session_close.isoformat(),
                }
                for session_date, (session_open, session_close) in sessions.items()
            },
            sort_keys=True,
        ),
        encoding="utf-8",
    )


def _session_rows(
    symbol: str,
    timeframe: Timeframe,
    sessions: dict[date, tuple[datetime, datetime]],
) -> list[dict]:
    rows: list[dict] = []
    for session_open, session_close in sessions.values():
        bar_start = session_open
        while bar_start + timeframe.nominal_duration <= session_close:
            rows.append(
                {
                    **_bar_row(0),
                    "symbol": symbol,
                    "timeframe": timeframe.model_dump(mode="json"),
                    "start": bar_start.isoformat(),
                    "end": (bar_start + timeframe.nominal_duration).isoformat(),
                }
            )
            bar_start += timeframe.nominal_duration
        if bar_start < session_close:
            rows.append(
                {
                    **_bar_row(0),
                    "symbol": symbol,
                    "timeframe": timeframe.model_dump(mode="json"),
                    "start": bar_start.isoformat(),
                    "end": session_close.isoformat(),
                    "is_partial": True,
                }
            )
    return rows


def _btc_rows(
    cutoff: datetime,
    gap: SyntheticGapRecord | None = None,
    extra_gaps: tuple[SyntheticGapRecord, ...] = (),
) -> list[dict]:
    gaps = tuple(g for g in (gap, *extra_gaps) if g is not None)
    rows: list[dict] = []
    bar_start = datetime(2021, 1, 4, tzinfo=UTC)
    while bar_start < cutoff:
        row = {
            **_bar_row(0),
            "start": bar_start.isoformat(),
            "end": (bar_start + timedelta(hours=1)).isoformat(),
        }
        if any(g.start <= bar_start < g.end for g in gaps):
            # _bar_row(0)'s own close (100.5) doubles as the flat
            # previous-close value carried forward across the gap.
            row.update(open=100.5, high=100.5, low=100.5, close=100.5, volume=0.0)
        rows.append(row)
        bar_start += timedelta(hours=1)
    return rows


def _build_authoritative_manifest(
    tmp_path: Path,
    *,
    cutoff: datetime = datetime(2021, 2, 1, tzinfo=UTC),
    data_names: dict[str, str] | None = None,
    calendar_name: str = "2021.json",
    btc_gap: SyntheticGapRecord | None = None,
    extra_btc_gaps: tuple[SyntheticGapRecord, ...] = (),
) -> DatasetManifest:
    if btc_gap is None and not extra_btc_gaps:
        # "Authoritative" means complete: when the caller hasn't opted into
        # a deliberately partial/tampered declaration, genuinely fill and
        # declare every authorized window this manifest's own range
        # requires, so this fixture stays valid under
        # `verify_dataset_manifest`'s unconditional required-vs-declared
        # BTC/USD gap check.
        required = sorted(required_btc_gap_windows(datetime(2021, 1, 4, tzinfo=UTC), cutoff))
        if required:
            btc_gap = _gap_record_for_window(required[0])
            extra_btc_gaps = tuple(_gap_record_for_window(window) for window in required[1:])
    sessions = _frozen_sessions()
    calendar_path = tmp_path / calendar_name
    _write_frozen_calendar(calendar_path, sessions)
    definitions = (
        ("BTC/USD", "us", "none", Timeframe.from_config("1hour", "crypto")),
        ("GLD", "sip", "all", Timeframe.from_config("4hour", "equity")),
        ("QQQ", "sip", "all", Timeframe.from_config("15min", "equity")),
        ("SPY", "sip", "all", Timeframe.from_config("15min", "equity")),
        ("USO", "sip", "all", Timeframe.from_config("4hour", "equity")),
    )
    paths: list[Path] = []
    metadata_files: list[DatasetFileMetadata] = []
    for symbol, feed, adjustment, timeframe in definitions:
        filename = (data_names or {}).get(symbol, f"{symbol.replace('/', '_')}.jsonl")
        path = tmp_path / filename
        included_sessions = {
            session_date: session
            for session_date, session in sessions.items()
            if session[0] < cutoff
        }
        rows = (
            _btc_rows(cutoff, btc_gap, extra_btc_gaps)
            if symbol == "BTC/USD"
            else _session_rows(symbol, timeframe, included_sessions)
        )
        _write_jsonl(path, rows)
        paths.append(path)
        gap_summary = (
            tuple(sorted(gap.to_canonical_string() for gap in (btc_gap, *extra_btc_gaps) if gap))
            if symbol == "BTC/USD"
            else ()
        )
        metadata_files.append(
            DatasetFileMetadata(
                source="alpaca",
                feed_or_venue=feed,
                adjustment=adjustment,
                symbol=symbol,
                timeframe=timeframe,
                gap_summary=gap_summary,
                aggregation_policy="exclude_partial",
            )
        )
    return build_dataset_manifest(
        tuple(paths),
        DatasetMetadata(
            local_root=tmp_path,
            calendar_paths=(calendar_path,),
            files=tuple(metadata_files),
        ),
    )


# --- build_dataset_manifest: structural fields recomputed from file bytes ---


def test_build_dataset_manifest_computes_structural_fields(tmp_path: Path) -> None:
    manifest = _build_manifest(tmp_path)
    evidence = manifest.files[0]
    assert evidence.row_count == 3
    assert evidence.first_bar == datetime(2021, 1, 4, 0, tzinfo=UTC)
    assert evidence.last_bar == datetime(2021, 1, 4, 3, tzinfo=UTC)
    assert manifest.creation_boundary == evidence.last_bar
    assert evidence.symbol == "BTC/USD"
    assert evidence.source == "alpaca"


def test_build_dataset_manifest_preserves_declared_gap_normalization_evidence(
    tmp_path: Path,
) -> None:
    path = tmp_path / "btc_usd_1hour.jsonl"
    _write_jsonl(path, [_bar_row(h) for h in range(3)])
    gap_summary = (
        "carry_forward_zero_volume:2021-01-11T06:00:00+00:00/" "2021-01-11T09:00:00+00:00:3",
    )
    metadata = DatasetMetadata(
        local_root=tmp_path,
        files=(
            DatasetFileMetadata(
                source="alpaca",
                feed_or_venue="us",
                adjustment="none",
                symbol="BTC/USD",
                timeframe=_TIMEFRAME,
                gap_summary=gap_summary,
                aggregation_policy="exclude_partial",
            ),
        ),
    )

    manifest = build_dataset_manifest((path,), metadata)

    assert manifest.files[0].gap_summary == gap_summary


def test_build_dataset_manifest_rejects_mismatched_paths_and_metadata_lengths(
    tmp_path: Path,
) -> None:
    path = tmp_path / "a.jsonl"
    _write_jsonl(path, [_bar_row(0)])
    with pytest.raises(ValueError):
        build_dataset_manifest((path,), DatasetMetadata(local_root=tmp_path, files=()))


def test_build_dataset_manifest_rejects_empty_file(tmp_path: Path) -> None:
    path = tmp_path / "empty.jsonl"
    path.write_text("", encoding="utf-8")
    with pytest.raises(DatasetIntegrityError):
        build_dataset_manifest((path,), _metadata(tmp_path))


def test_build_dataset_manifest_rejects_non_utc_bar(tmp_path: Path) -> None:
    path = tmp_path / "naive.jsonl"
    row = _bar_row(0)
    row["start"] = "2021-01-04T00:00:00"
    _write_jsonl(path, [row])
    with pytest.raises(DatasetIntegrityError):
        build_dataset_manifest((path,), _metadata(tmp_path))


def test_build_dataset_manifest_rejects_malformed_json_line(tmp_path: Path) -> None:
    path = tmp_path / "bad.jsonl"
    path.write_text("{not json}\n", encoding="utf-8")
    with pytest.raises(DatasetIntegrityError):
        build_dataset_manifest((path,), _metadata(tmp_path))


def test_build_dataset_manifest_rejects_duplicate_bar_start(tmp_path: Path) -> None:
    path = tmp_path / "dup.jsonl"
    _write_jsonl(path, [_bar_row(0), _bar_row(0)])
    with pytest.raises(DatasetIntegrityError):
        build_dataset_manifest((path,), _metadata(tmp_path))


def test_build_dataset_manifest_rejects_out_of_order_bars(tmp_path: Path) -> None:
    path = tmp_path / "unordered.jsonl"
    _write_jsonl(path, [_bar_row(1), _bar_row(0)])
    with pytest.raises(DatasetIntegrityError):
        build_dataset_manifest((path,), _metadata(tmp_path))


def test_build_dataset_manifest_rejects_symbol_mismatch(tmp_path: Path) -> None:
    path = tmp_path / "wrong_symbol.jsonl"
    row = _bar_row(0)
    row["symbol"] = "ETH/USD"
    _write_jsonl(path, [row])
    with pytest.raises(DatasetIntegrityError):
        build_dataset_manifest((path,), _metadata(tmp_path))


def test_build_dataset_manifest_sorts_files_canonically(tmp_path: Path) -> None:
    path_a = tmp_path / "a.jsonl"
    path_b = tmp_path / "b.jsonl"
    spy_timeframe = Timeframe.from_config("15min", "equity")
    calendar_path = tmp_path / "2021.json"
    sessions = {date(2021, 1, 4): _frozen_sessions(end=date(2021, 1, 4))[date(2021, 1, 4)]}
    _write_frozen_calendar(
        calendar_path,
        sessions,
    )
    _write_jsonl(path_a, _session_rows("SPY", spy_timeframe, sessions))
    _write_jsonl(path_b, [_bar_row(h) for h in range(3)])
    metadata = DatasetMetadata(
        local_root=tmp_path,
        calendar_paths=(calendar_path,),
        files=(
            DatasetFileMetadata(
                source="alpaca",
                feed_or_venue="sip",
                adjustment="all",
                symbol="SPY",
                timeframe=spy_timeframe,
                aggregation_policy="exclude_partial",
            ),
            DatasetFileMetadata(
                source="alpaca",
                feed_or_venue="us",
                adjustment="none",
                symbol="BTC/USD",
                timeframe=_TIMEFRAME,
                aggregation_policy="exclude_partial",
            ),
        ),
    )
    manifest = build_dataset_manifest((path_a, path_b), metadata)
    assert [f.symbol for f in manifest.files] == ["BTC/USD", "SPY"]


# --- verify_dataset_manifest: re-derive truth from current file bytes ---


def test_verify_dataset_manifest_accepts_untouched_manifest(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    verify_dataset_manifest(manifest)  # must not raise


# --- verify_dataset_manifest: structured synthetic-gap correspondence ---


def _gap_record_for_window(
    window: tuple[datetime, datetime], **overrides: object
) -> SyntheticGapRecord:
    window_start, window_end = window
    fields = {
        "source": "alpaca",
        "symbol": "BTC/USD",
        "start": window_start,
        "end": window_end,
        "raw_timeframe": "1minute",
        "target_timeframe": "1hour",
        "missing_count": int((window_end - window_start) / timedelta(hours=1)),
        "disposition": "carry_forward_previous_close",
        "fill_method": "zero_volume_flat_ohlc",
        "policy_id": BTC_GAP_POLICY_ID,
        "policy_hash": BTC_GAP_POLICY_HASH,
    }
    fields.update(overrides)
    return SyntheticGapRecord(**fields)


def _authorized_test_gap(window_index: int = 0, **overrides: object) -> SyntheticGapRecord:
    return _gap_record_for_window(AUTHORIZED_BTC_GAP_WINDOWS[window_index], **overrides)


def test_verify_dataset_manifest_accepts_a_declared_synthetic_gap_matching_actual_bars(
    tmp_path: Path,
) -> None:
    manifest = _build_authoritative_manifest(tmp_path, btc_gap=_authorized_test_gap())
    verify_dataset_manifest(manifest)  # must not raise


def test_verify_dataset_manifest_rejects_a_declared_gap_wider_than_the_actual_bars(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    actual_gap = _authorized_test_gap()
    manifest = _build_authoritative_manifest(tmp_path, btc_gap=actual_gap)
    inflated = replace(actual_gap, missing_count=4, end=actual_gap.end + timedelta(hours=1))
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    hostile_btc = btc.model_copy(update={"gap_summary": (inflated.to_canonical_string(),)})
    hostile = manifest.model_copy(
        update={
            "files": tuple(
                hostile_btc if item.symbol == "BTC/USD" else item for item in manifest.files
            )
        }
    )
    with pytest.raises(DatasetIntegrityError, match="not a zero-volume flat previous-close"):
        verify_dataset_manifest(hostile)


def test_verify_dataset_manifest_accepts_a_genuine_non_flat_zero_volume_bar(
    tmp_path: Path,
) -> None:
    """Regression guard: real Alpaca crypto bars occasionally report zero
    volume for an otherwise ordinary, price-moving hour (observed directly
    in the frozen Task 8 BTC/USD series -- ~970 such hours, none of them
    carry-forward fills). Zero volume alone must never be treated as
    synthetic evidence; only a bar that is ALSO flat and matches the
    immediately preceding bar's close is "undeclared synthetic-looking"."""
    manifest = _build_authoritative_manifest(tmp_path)
    btc_path = manifest.local_root / next(f.path for f in manifest.files if f.symbol == "BTC/USD")
    rows = [json.loads(line) for line in btc_path.read_text(encoding="utf-8").splitlines()]
    rows[5].update(open=100.1, high=100.9, low=99.8, close=100.4, volume=0.0)
    _write_jsonl(btc_path, rows)
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    content_sha256 = hashlib.sha256(btc_path.read_bytes()).hexdigest()
    hostile_btc = btc.model_copy(update={"content_sha256": content_sha256})
    hostile = manifest.model_copy(
        update={
            "files": tuple(
                hostile_btc if item.symbol == "BTC/USD" else item for item in manifest.files
            )
        }
    )

    verify_dataset_manifest(hostile)  # must not raise


def test_verify_dataset_manifest_rejects_an_undeclared_synthetic_bar(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path, btc_gap=_authorized_test_gap())
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    hostile_btc = btc.model_copy(update={"gap_summary": ()})
    hostile = manifest.model_copy(
        update={
            "files": tuple(
                hostile_btc if item.symbol == "BTC/USD" else item for item in manifest.files
            )
        }
    )
    with pytest.raises(DatasetIntegrityError, match="undeclared approved synthetic timestamp"):
        verify_dataset_manifest(hostile)


def test_verify_dataset_manifest_accepts_a_genuine_flat_zero_volume_bar_outside_approved_windows(
    tmp_path: Path,
) -> None:
    """Regression guard for the fixed flaw: a flat, zero-volume, previous-
    close-matching bar OUTSIDE the five authorized Task 8 BTC/USD gap
    windows must never be treated as synthetic provenance -- provenance is
    decided by the exact approved timestamp inventory, never inferred from
    OHLC shape alone."""
    manifest = _build_authoritative_manifest(tmp_path)
    btc_path = manifest.local_root / next(f.path for f in manifest.files if f.symbol == "BTC/USD")
    rows = [json.loads(line) for line in btc_path.read_text(encoding="utf-8").splitlines()]
    previous_close = rows[4]["close"]
    rows[5].update(
        open=previous_close,
        high=previous_close,
        low=previous_close,
        close=previous_close,
        volume=0.0,
    )
    _write_jsonl(btc_path, rows)
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    content_sha256 = hashlib.sha256(btc_path.read_bytes()).hexdigest()
    hostile_btc = btc.model_copy(update={"content_sha256": content_sha256})
    hostile = manifest.model_copy(
        update={
            "files": tuple(
                hostile_btc if item.symbol == "BTC/USD" else item for item in manifest.files
            )
        }
    )

    verify_dataset_manifest(hostile)  # must not raise: row 5 is not in an approved window


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("raw_timeframe", "5minute"),
        ("disposition", "carry_forward_next_close"),
        ("fill_method", "flat_ohlc_no_volume"),
        ("policy_id", "tampered-policy-v1"),
        ("policy_hash", "0" * 16),
    ],
)
def test_verify_dataset_manifest_rejects_tampered_gap_record_fields(
    tmp_path: Path, field: str, value: str
) -> None:
    tampered_gap = _authorized_test_gap(**{field: value})
    manifest = _build_authoritative_manifest(tmp_path, btc_gap=tampered_gap)
    with pytest.raises(DatasetIntegrityError):
        verify_dataset_manifest(manifest)


def test_verify_dataset_manifest_rejects_overlapping_declared_gap_windows(tmp_path: Path) -> None:
    window_start, window_end = AUTHORIZED_BTC_GAP_WINDOWS[0]
    current_gap = _authorized_test_gap()
    legacy_gap = f"carry_forward_zero_volume:{window_start.isoformat()}/{window_end.isoformat()}:3"
    manifest = _build_authoritative_manifest(tmp_path, btc_gap=current_gap)
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    hostile_btc = btc.model_copy(
        update={"gap_summary": tuple(sorted((current_gap.to_canonical_string(), legacy_gap)))}
    )
    hostile = manifest.model_copy(
        update={
            "files": tuple(
                hostile_btc if item.symbol == "BTC/USD" else item for item in manifest.files
            )
        }
    )
    with pytest.raises(DatasetIntegrityError, match="overlaps"):
        verify_dataset_manifest(hostile)


def test_verify_dataset_manifest_rejects_a_legacy_window_outside_the_authorized_inventory(
    tmp_path: Path,
) -> None:
    unauthorized_start = datetime(2023, 3, 1, tzinfo=UTC)
    unauthorized_end = datetime(2023, 3, 1, 2, tzinfo=UTC)
    legacy_gap = (
        f"carry_forward_zero_volume:{unauthorized_start.isoformat()}/"
        f"{unauthorized_end.isoformat()}:2"
    )
    manifest = _build_authoritative_manifest(tmp_path)
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    hostile_btc = btc.model_copy(update={"gap_summary": (legacy_gap,)})
    hostile = manifest.model_copy(
        update={
            "files": tuple(
                hostile_btc if item.symbol == "BTC/USD" else item for item in manifest.files
            )
        }
    )
    with pytest.raises(DatasetIntegrityError, match="not part of the five authorized"):
        verify_dataset_manifest(hostile)


_TWO_WINDOW_CUTOFF = datetime(2021, 7, 1, tzinfo=UTC)  # spans windows 0 (Jan) and 1 (Jun 22)


def test_verify_dataset_manifest_accepts_every_authorized_window_intersecting_its_own_range(
    tmp_path: Path,
) -> None:
    """A manifest's own `[first_bar, creation_boundary)` range can require
    more than one authorized window -- both windows 0 and 1 fall inside
    2021-01-04..2021-07-01. Declaring, and genuinely filling, exactly that
    two-window inventory is the complete, correct reproduction."""
    window0 = _authorized_test_gap(0)
    window1 = _authorized_test_gap(1)
    manifest = _build_authoritative_manifest(
        tmp_path, cutoff=_TWO_WINDOW_CUTOFF, btc_gap=window0, extra_btc_gaps=(window1,)
    )
    verify_dataset_manifest(manifest)  # must not raise


def test_verify_dataset_manifest_rejects_a_partial_btc_gap_declaration_for_a_multi_window_range(
    tmp_path: Path,
) -> None:
    """TDD guard: independently of `_verify_synthetic_gap_correspondence`'s
    per-record checks, `verify_dataset_manifest` must bind BTC/USD's
    declared gap_summary to exactly the authorized windows its own
    `[first_bar, creation_boundary)` interval requires
    (`required_btc_gap_windows`) -- declaring only window 0 while the range
    also requires window 1 is a partial reproduction, never accepted."""
    window0 = _authorized_test_gap(0)
    manifest = _build_authoritative_manifest(tmp_path, cutoff=_TWO_WINDOW_CUTOFF, btc_gap=window0)
    with pytest.raises(DatasetIntegrityError, match="does not match the authorized Task 8 gap"):
        verify_dataset_manifest(manifest)


def test_required_btc_gap_windows_is_empty_for_a_range_outside_the_authorized_inventory() -> None:
    """`verify_dataset_manifest`'s required-vs-declared BTC/USD comparison
    must not raise when neither side has anything to declare -- a range
    that overlaps none of the five authorized Task 8 gap windows correctly
    requires an empty inventory, and an empty declared `gap_summary` for
    such a range is a match, not a violation."""
    result = required_btc_gap_windows(
        datetime(2022, 1, 1, tzinfo=UTC), datetime(2022, 2, 1, tzinfo=UTC)
    )
    assert result == frozenset()


def test_verify_dataset_manifest_rejects_tampered_synthetic_bars_with_a_cleared_gap_summary(
    tmp_path: Path,
) -> None:
    """TDD guard closing the tamper-resistance gap: an attacker can
    overwrite every authorized synthetic bar with fabricated non-flat,
    non-zero-volume OHLCV (so `_verify_synthetic_gap_correspondence`'s
    shape scan no longer recognizes it as synthetic), clear `gap_summary`,
    and recompute `content_sha256` so every other check passes. Because the
    prior code only compared declared-vs-required when something was
    declared (`if declared_btc_windows:`), an emptied `gap_summary` skipped
    the comparison entirely. `verify_dataset_manifest` must instead bind
    BTC/USD's declared inventory (now empty) to the range's required
    inventory (still non-empty, unconditionally computed) and reject the
    mismatch."""
    window0 = _authorized_test_gap(0)
    manifest = _build_authoritative_manifest(tmp_path, btc_gap=window0)
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    btc_path = manifest.local_root / btc.path
    rows = [json.loads(line) for line in btc_path.read_text(encoding="utf-8").splitlines()]
    window_start, window_end = AUTHORIZED_BTC_GAP_WINDOWS[0]
    tampered = 0
    for row in rows:
        start = datetime.fromisoformat(row["start"])
        if window_start <= start < window_end:
            row.update(open=123.45, high=130.0, low=120.0, close=127.5, volume=42.0)
            tampered += 1
    assert tampered == window0.missing_count  # sanity: every authorized hour was overwritten
    _write_jsonl(btc_path, rows)
    content_sha256 = hashlib.sha256(btc_path.read_bytes()).hexdigest()
    hostile_btc = btc.model_copy(update={"gap_summary": (), "content_sha256": content_sha256})
    hostile = manifest.model_copy(
        update={
            "files": tuple(
                hostile_btc if item.symbol == "BTC/USD" else item for item in manifest.files
            )
        }
    )
    with pytest.raises(DatasetIntegrityError, match="does not match the authorized Task 8 gap"):
        verify_dataset_manifest(hostile)


def test_verify_dataset_manifest_rejects_a_malformed_gap_summary_record(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    hostile_btc = btc.model_copy(update={"gap_summary": ("not-a-real-record",)})
    hostile = manifest.model_copy(
        update={
            "files": tuple(
                hostile_btc if item.symbol == "BTC/USD" else item for item in manifest.files
            )
        }
    )
    with pytest.raises(DatasetIntegrityError, match="unrecognized gap_summary record"):
        verify_dataset_manifest(hostile)


def test_verify_dataset_manifest_rejects_a_gap_record_missing_its_preceding_bar(
    tmp_path: Path,
) -> None:
    leading_gap = _authorized_test_gap(
        start=datetime(2021, 1, 4, tzinfo=UTC),
        end=datetime(2021, 1, 4, 2, tzinfo=UTC),
        missing_count=2,
    )
    manifest = _build_authoritative_manifest(tmp_path)
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    hostile_btc = btc.model_copy(update={"gap_summary": (leading_gap.to_canonical_string(),)})
    hostile = manifest.model_copy(
        update={
            "files": tuple(
                hostile_btc if item.symbol == "BTC/USD" else item for item in manifest.files
            )
        }
    )
    with pytest.raises(DatasetIntegrityError, match="no preceding real bar"):
        verify_dataset_manifest(hostile)


def test_synthetic_gap_record_round_trips_through_canonical_string() -> None:
    record = _authorized_test_gap()
    assert SyntheticGapRecord.from_canonical_string(record.to_canonical_string()) == record


def test_synthetic_gap_record_rejects_a_tampered_extra_field() -> None:
    import json

    record = _authorized_test_gap()
    canonical = record.to_canonical_string()
    prefix, payload = canonical.split(":", 1)
    tampered = json.loads(payload)
    tampered["extra"] = "smuggled"
    hostile = f"{prefix}:{json.dumps(tampered, sort_keys=True, separators=(',', ':'))}"
    with pytest.raises(DatasetIntegrityError, match="non-canonical"):
        SyntheticGapRecord.from_canonical_string(hostile)


def test_checksum_drift_fails_before_fold_planning(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    path = manifest.local_root / next(
        file.path for file in manifest.files if file.symbol == "BTC/USD"
    )
    path.write_text(path.read_text(encoding="utf-8") + "\n", encoding="utf-8")
    with pytest.raises(DatasetIntegrityError):
        verify_dataset_manifest(manifest)


def test_verify_dataset_manifest_detects_row_count_drift(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    path = manifest.local_root / next(
        file.path for file in manifest.files if file.symbol == "BTC/USD"
    )
    _write_jsonl(path, [_bar_row(h) for h in range(4)])
    with pytest.raises(DatasetIntegrityError):
        verify_dataset_manifest(manifest)


def test_verify_dataset_manifest_rejects_missing_file(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    (manifest.local_root / manifest.files[0].path).unlink()
    with pytest.raises(FileNotFoundError):
        verify_dataset_manifest(manifest)


def test_verify_dataset_manifest_revalidates_constructed_nested_evidence(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    invalid_file = manifest.files[0].model_copy(update={"row_count": 0})
    invalid_manifest = DatasetManifest.model_construct(
        schema_version=1,
        creation_boundary=manifest.creation_boundary,
        local_root=manifest.local_root,
        calendar_files=manifest.calendar_files,
        files=(invalid_file,),
    )
    with pytest.raises(ValueError):
        verify_dataset_manifest(invalid_manifest)


def test_verify_dataset_manifest_requires_all_five_primary_symbols(tmp_path: Path) -> None:
    with pytest.raises(DatasetIntegrityError):
        verify_dataset_manifest(_build_manifest(tmp_path))


def test_build_dataset_manifest_revalidates_constructed_metadata(tmp_path: Path) -> None:
    path = tmp_path / "bars.jsonl"
    _write_jsonl(path, [_bar_row(0)])
    invalid_file_metadata = DatasetFileMetadata.model_construct(
        source=" ",
        feed_or_venue="us",
        adjustment="none",
        symbol="BTC/USD",
        timeframe=_TIMEFRAME,
        aggregation_policy="exclude_partial",
    )
    invalid_metadata = DatasetMetadata.model_construct(
        local_root=tmp_path, calendar_paths=(), files=(invalid_file_metadata,)
    )
    with pytest.raises(ValueError):
        build_dataset_manifest((path,), invalid_metadata)


def test_build_dataset_manifest_requires_row_symbol_and_timeframe(tmp_path: Path) -> None:
    row = _bar_row(0)
    row.pop("symbol")
    row.pop("timeframe")
    path = tmp_path / "missing_identity.jsonl"
    _write_jsonl(path, [row])
    with pytest.raises(DatasetIntegrityError):
        build_dataset_manifest((path,), _metadata(tmp_path))


def test_build_dataset_manifest_rejects_row_timeframe_mismatch(tmp_path: Path) -> None:
    row = _bar_row(0)
    row["timeframe"] = Timeframe.from_config("4hour", "crypto").model_dump(mode="json")
    path = tmp_path / "wrong_timeframe.jsonl"
    _write_jsonl(path, [row])
    with pytest.raises(DatasetIntegrityError):
        build_dataset_manifest((path,), _metadata(tmp_path))


def test_build_dataset_manifest_uses_one_byte_snapshot_for_hash_and_parse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "snapshot.jsonl"
    original = (json.dumps(_bar_row(0)) + "\n").encode()
    replacement = (json.dumps(_bar_row(1)) + "\n").encode()
    path.write_bytes(original)
    original_read_bytes = Path.read_bytes
    reads = 0

    def mutating_read_bytes(self: Path) -> bytes:
        nonlocal reads
        data = original_read_bytes(self)
        if self == path:
            reads += 1
            self.write_bytes(replacement)
        return data

    monkeypatch.setattr(Path, "read_bytes", mutating_read_bytes)
    manifest = build_dataset_manifest((path,), _metadata(tmp_path))
    assert reads == 1
    assert manifest.files[0].first_bar == datetime(2021, 1, 4, 0, tzinfo=UTC)
    assert manifest.files[0].content_sha256 == hashlib.sha256(original).hexdigest()


def test_manifest_serialized_identity_is_path_independent(tmp_path: Path) -> None:
    left_root = tmp_path / "left"
    right_root = tmp_path / "right"
    left_root.mkdir()
    right_root.mkdir()
    left_path = left_root / "first-name.jsonl"
    right_path = right_root / "completely-renamed.jsonl"
    rows = [_bar_row(hour) for hour in range(3)]
    _write_jsonl(left_path, rows)
    _write_jsonl(right_path, rows)
    left = build_dataset_manifest((left_path,), _metadata(left_root))
    right = build_dataset_manifest((right_path,), _metadata(right_root))
    assert left.model_dump(mode="json") == right.model_dump(mode="json")


def test_authoritative_manifest_identity_ignores_data_and_calendar_filenames(
    tmp_path: Path,
) -> None:
    left_root = tmp_path / "left-authoritative"
    right_root = tmp_path / "right-authoritative"
    left_root.mkdir()
    right_root.mkdir()
    left = _build_authoritative_manifest(left_root)
    right = _build_authoritative_manifest(
        right_root,
        data_names={
            symbol: f"renamed-{index}.jsonl"
            for index, symbol in enumerate(("BTC/USD", "GLD", "QQQ", "SPY", "USO"))
        },
        calendar_name="renamed-calendar-cache.json",
    )
    assert left.model_dump(mode="json") == right.model_dump(mode="json")


def test_build_dataset_manifest_rejects_path_outside_local_root(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside.jsonl"
    _write_jsonl(outside, [_bar_row(0)])
    with pytest.raises(DatasetIntegrityError):
        build_dataset_manifest((outside,), _metadata(root))


def test_build_dataset_manifest_rejects_symlink(tmp_path: Path) -> None:
    target = tmp_path / "target.jsonl"
    link = tmp_path / "link.jsonl"
    _write_jsonl(target, [_bar_row(0)])
    try:
        link.symlink_to(target)
    except OSError:
        pytest.skip("symlink creation unavailable on this Windows host")
    with pytest.raises(DatasetIntegrityError):
        build_dataset_manifest((link,), _metadata(tmp_path))


@pytest.mark.parametrize(
    ("symbol", "feed", "adjustment", "timeframe", "aggregation"),
    [
        ("SPY", "iex", "all", Timeframe.from_config("15min", "equity"), "exclude_partial"),
        ("QQQ", "sip", "raw", Timeframe.from_config("15min", "equity"), "exclude_partial"),
        (
            "BTC/USD",
            "alpaca_crypto",
            "none",
            Timeframe.from_config("15min", "crypto"),
            "exclude_partial",
        ),
        ("GLD", "sip", "all", Timeframe.from_config("4hour", "equity"), "include_partial"),
        ("USO", "sip", "all", Timeframe.from_config("1hour", "equity"), "exclude_partial"),
    ],
)
def test_dataset_metadata_rejects_non_authoritative_primary_policy(
    tmp_path: Path,
    symbol: str,
    feed: str,
    adjustment: str,
    timeframe: Timeframe,
    aggregation: str,
) -> None:
    with pytest.raises(ValueError):
        DatasetMetadata(
            local_root=tmp_path,
            files=(
                DatasetFileMetadata(
                    source="alpaca",
                    feed_or_venue=feed,
                    adjustment=adjustment,
                    symbol=symbol,
                    timeframe=timeframe,
                    aggregation_policy=aggregation,
                ),
            ),
        )


def test_btc_metadata_requires_one_exact_allowed_alpaca_location(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        DatasetMetadata(
            local_root=tmp_path,
            files=(
                DatasetFileMetadata(
                    source="alpaca",
                    feed_or_venue="alpaca_crypto",
                    adjustment="none",
                    symbol="BTC/USD",
                    timeframe=_TIMEFRAME,
                    aggregation_policy="exclude_partial",
                ),
            ),
        )
    for location in _ALPACA_CRYPTO_LOCS:
        metadata = DatasetMetadata(
            local_root=tmp_path,
            files=(
                DatasetFileMetadata(
                    source="alpaca",
                    feed_or_venue=location,
                    adjustment="none",
                    symbol="BTC/USD",
                    timeframe=_TIMEFRAME,
                    aggregation_policy="exclude_partial",
                ),
            ),
        )
        assert metadata.files[0].feed_or_venue == location


def test_verify_rejects_generic_btc_feed_evidence(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    hostile_btc = btc.model_copy(update={"feed_or_venue": "alpaca_crypto"})
    hostile = manifest.model_copy(
        update={
            "files": tuple(
                hostile_btc if item.symbol == "BTC/USD" else item for item in manifest.files
            )
        }
    )
    with pytest.raises(ValueError):
        verify_dataset_manifest(hostile)


def test_manifest_json_roundtrip_rebinds_root_and_verifies(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    assert btc.feed_or_venue == "us"
    assert all(item.path.startswith("series/") for item in manifest.files)
    assert all(item.path.startswith("calendar/") for item in manifest.calendar_files)
    canonical_json = manifest.model_dump_json()
    reloaded = DatasetManifest.model_validate_json(canonical_json)
    rebound = reloaded.model_copy(update={"local_root": manifest.local_root})
    assert rebound.model_dump_json() == canonical_json
    verify_dataset_manifest(rebound)


def test_verify_rejects_noncanonical_series_locator(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    hostile_btc = btc.model_copy(update={"path": "BTC_USD.jsonl"})
    hostile = manifest.model_copy(
        update={
            "files": tuple(
                hostile_btc if item.symbol == "BTC/USD" else item for item in manifest.files
            )
        }
    )
    with pytest.raises(DatasetIntegrityError, match="canonical local path"):
        verify_dataset_manifest(hostile)


def test_series_locator_tamper_cannot_alias_canonical_manifest_json(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    btc = next(item for item in manifest.files if item.symbol == "BTC/USD")
    hostile_btc = btc.model_copy(update={"path": "evil.jsonl"})
    hostile = manifest.model_copy(
        update={
            "files": tuple(
                hostile_btc if item.symbol == "BTC/USD" else item for item in manifest.files
            )
        }
    )
    assert hostile.model_dump_json() != manifest.model_dump_json()
    reloaded = DatasetManifest.model_validate_json(hostile.model_dump_json()).model_copy(
        update={"local_root": manifest.local_root}
    )
    with pytest.raises(DatasetIntegrityError, match="canonical local path"):
        verify_dataset_manifest(reloaded)


def test_calendar_locator_tamper_cannot_alias_canonical_manifest_json(
    tmp_path: Path,
) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    calendar = manifest.calendar_files[0]
    hostile_calendar = calendar.model_copy(update={"path": "evil-calendar.json"})
    hostile = manifest.model_copy(update={"calendar_files": (hostile_calendar,)})
    assert hostile.model_dump_json() != manifest.model_dump_json()
    reloaded = DatasetManifest.model_validate_json(hostile.model_dump_json()).model_copy(
        update={"local_root": manifest.local_root}
    )
    with pytest.raises(DatasetIntegrityError, match="canonical local path"):
        verify_dataset_manifest(reloaded)


def test_canonical_evidence_layout_is_immutable(tmp_path: Path) -> None:
    first = _build_manifest(tmp_path, [_bar_row(0)])
    canonical_file = first.local_root / first.files[0].path
    original = canonical_file.read_bytes()
    with pytest.raises(DatasetIntegrityError, match="immutable"):
        _build_manifest(tmp_path, [_bar_row(1)])
    assert canonical_file.read_bytes() == original
    assert not tuple(tmp_path.glob(".phase9-stage-*"))


def test_identical_complete_canonical_set_is_reused_safely(tmp_path: Path) -> None:
    first = _build_authoritative_manifest(tmp_path)
    second = _build_authoritative_manifest(tmp_path)
    assert second.local_root == first.local_root
    assert second.model_dump_json() == first.model_dump_json()
    assert not tuple(tmp_path.glob(".phase9-stage-*"))
    verify_dataset_manifest(second)


def test_atomic_promotion_failure_leaves_no_canonical_or_staging_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original_rename = Path.rename

    def fail_stage_promotion(self: Path, target: Path) -> Path:
        if self.name.startswith(".phase9-stage-"):
            raise OSError("injected atomic promotion failure")
        return original_rename(self, target)

    monkeypatch.setattr(Path, "rename", fail_stage_promotion)
    with pytest.raises(DatasetIntegrityError, match="atomic"):
        _build_manifest(tmp_path)
    assert not (tmp_path / "phase9-dataset").exists()
    assert not tuple(tmp_path.glob(".phase9-stage-*"))


def test_late_validation_failure_leaves_no_poison_and_corrected_retry_succeeds(
    tmp_path: Path,
) -> None:
    invalid_cutoff = datetime(2021, 1, 31, 23, tzinfo=UTC)
    with pytest.raises(DatasetIntegrityError, match="month boundary"):
        _build_authoritative_manifest(tmp_path, cutoff=invalid_cutoff)
    assert not (tmp_path / "series").exists()
    assert not (tmp_path / "calendar").exists()
    assert not (tmp_path / "phase9-dataset").exists()

    corrected = _build_authoritative_manifest(tmp_path)
    verify_dataset_manifest(corrected)


@pytest.mark.parametrize("symbol", ["GLD", "USO"])
def test_four_hour_dataset_preserves_final_partial_session_bar(tmp_path: Path, symbol: str) -> None:
    session_date = date(2021, 1, 4)
    sessions = {session_date: _frozen_sessions(end=session_date)[session_date]}
    calendar_path = tmp_path / "calendar-source.json"
    _write_frozen_calendar(calendar_path, sessions)
    timeframe = Timeframe.from_config("4hour", "equity")
    rows = _session_rows(symbol, timeframe, sessions)
    assert rows[-1]["is_partial"] is True
    _session_open, session_close = sessions[session_date]
    data_path = tmp_path / f"{symbol.lower()}-source.jsonl"
    _write_jsonl(data_path, rows)
    manifest = build_dataset_manifest(
        (data_path,),
        DatasetMetadata(
            local_root=tmp_path,
            calendar_paths=(calendar_path,),
            files=(
                DatasetFileMetadata(
                    source="alpaca",
                    feed_or_venue="sip",
                    adjustment="all",
                    symbol=symbol,
                    timeframe=timeframe,
                    aggregation_policy="exclude_partial",
                ),
            ),
        ),
    )
    assert manifest.files[0].row_count == 2
    assert manifest.files[0].last_bar == session_close
    canonical_rows = [
        json.loads(line)
        for line in (manifest.local_root / manifest.files[0].path)
        .read_text(encoding="utf-8")
        .splitlines()
    ]
    assert canonical_rows[-1]["is_partial"] is True


def test_frozen_calendar_rejects_missing_session_and_weekend_bar(tmp_path: Path) -> None:
    sessions = _frozen_sessions(end=date(2021, 1, 6))
    calendar_path = tmp_path / "calendar-authority.json"
    _write_frozen_calendar(calendar_path, sessions)
    timeframe = Timeframe.from_config("15min", "equity")
    hostile_sessions = {
        date(2021, 1, 4): sessions[date(2021, 1, 4)],
        date(2021, 1, 6): sessions[date(2021, 1, 6)],
        date(2021, 1, 9): (
            datetime(2021, 1, 9, 14, 30, tzinfo=UTC),
            datetime(2021, 1, 9, 21, 0, tzinfo=UTC),
        ),
    }
    path = tmp_path / "spy.jsonl"
    _write_jsonl(path, _session_rows("SPY", timeframe, hostile_sessions))
    with pytest.raises(DatasetIntegrityError):
        build_dataset_manifest(
            (path,),
            DatasetMetadata(
                local_root=tmp_path,
                calendar_paths=(calendar_path,),
                files=(
                    DatasetFileMetadata(
                        source="alpaca",
                        feed_or_venue="sip",
                        adjustment="all",
                        symbol="SPY",
                        timeframe=timeframe,
                        aggregation_policy="exclude_partial",
                    ),
                ),
            ),
        )


def test_verify_rejects_calendar_hash_drift(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    calendar_path = manifest.local_root / manifest.calendar_files[0].path
    calendar_path.write_text("{}", encoding="utf-8")
    with pytest.raises(DatasetIntegrityError):
        verify_dataset_manifest(manifest)


def test_verify_rejects_inflated_complete_month_cutoff(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    inflated = manifest.model_copy(update={"creation_boundary": datetime(2021, 3, 1, tzinfo=UTC)})
    with pytest.raises(DatasetIntegrityError):
        verify_dataset_manifest(inflated)


@pytest.mark.parametrize(
    ("field", "unsafe"),
    [("feed_or_venue", "iex"), ("adjustment", "raw")],
)
def test_verify_reenforces_primary_evidence_policy(tmp_path: Path, field: str, unsafe: str) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    spy = next(item for item in manifest.files if item.symbol == "SPY")
    hostile_spy = spy.model_copy(update={field: unsafe})
    hostile_files = tuple(hostile_spy if item.symbol == "SPY" else item for item in manifest.files)
    hostile = manifest.model_copy(update={"files": hostile_files})
    with pytest.raises(DatasetIntegrityError):
        verify_dataset_manifest(hostile)


def test_verify_reenforces_uso_earliest_boundary_before_file_reads(tmp_path: Path) -> None:
    manifest = _build_authoritative_manifest(tmp_path)
    uso = next(item for item in manifest.files if item.symbol == "USO")
    hostile_uso = uso.model_copy(update={"first_bar": datetime(2020, 12, 31, 14, 30, tzinfo=UTC)})
    hostile_files = tuple(hostile_uso if item.symbol == "USO" else item for item in manifest.files)
    hostile = manifest.model_copy(update={"files": hostile_files})
    with pytest.raises(DatasetIntegrityError, match="USO history must begin no earlier"):
        verify_dataset_manifest(hostile)


def test_root_rejects_mocked_reparse_ancestor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import tradebot.backtest.dataset as dataset_module

    original = dataset_module._is_reparse_point

    def parent_is_reparse(path: Path) -> bool:
        return path == tmp_path.parent or original(path)

    monkeypatch.setattr(dataset_module, "_is_reparse_point", parent_is_reparse)
    with pytest.raises(DatasetIntegrityError):
        dataset_module._checked_root(tmp_path)


def test_file_rejects_mocked_reparse_ancestor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import tradebot.backtest.dataset as dataset_module

    nested = tmp_path / "nested"
    nested.mkdir()
    path = nested / "bars.jsonl"
    _write_jsonl(path, [_bar_row(0)])
    original = dataset_module._is_reparse_point

    def nested_is_reparse(candidate: Path) -> bool:
        return candidate == nested or original(candidate)

    monkeypatch.setattr(dataset_module, "_is_reparse_point", nested_is_reparse)
    with pytest.raises(DatasetIntegrityError):
        dataset_module._checked_file(tmp_path, path)


def test_root_rejects_unc_after_resolution(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import tradebot.backtest.dataset as dataset_module

    unc = Path(r"\\server\share\calendar")
    monkeypatch.setattr(Path, "resolve", lambda self, strict=True: unc)
    monkeypatch.setattr(Path, "is_dir", lambda self: True)
    with pytest.raises(DatasetIntegrityError):
        dataset_module._checked_root(tmp_path)
