"""Tests for tradebot.backtest.folds: deterministic walk-forward fold
planning (Phase 9 Task 4)."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest

from tradebot.backtest.folds import (
    InsufficientHistoryError,
    _shift_months,
    plan_walk_forward_folds,
)
from tradebot.backtest.validation_models import (
    DEFAULT_CONFIG_DIR,
    CalendarFileEvidence,
    DatasetFileEvidence,
    DatasetManifest,
    ValidationConfig,
    load_validation_config,
)
from tradebot.core.timeframe import Timeframe

_TIMEFRAME = Timeframe.from_config("1hour", "crypto")
_ANCHOR = datetime(2021, 1, 4, tzinfo=UTC)
_FIRST_COMPLETE_MONTH = datetime(2021, 2, 1, tzinfo=UTC)
_SYMBOLS = ("BTC/USD", "GLD", "QQQ", "SPY", "USO")


def _shift(months: int) -> datetime:
    return _shift_months(_FIRST_COMPLETE_MONTH, months)


def _file_evidence(symbol: str, last_bar: datetime, **overrides: object) -> DatasetFileEvidence:
    data = {
        "path": f"data/{symbol.replace('/', '_')}.jsonl",
        "source": "alpaca",
        "feed_or_venue": "us" if symbol == "BTC/USD" else "sip",
        "adjustment": "none",
        "symbol": symbol,
        "timeframe": _TIMEFRAME,
        "first_bar": _ANCHOR,
        "last_bar": last_bar,
        "row_count": 1,
        "content_sha256": "a" * 64,
        "gap_summary": (),
        "aggregation_policy": "exclude_partial",
    }
    data.update(overrides)
    return DatasetFileEvidence.model_validate(data)


def _calendar_files(creation_boundary: datetime) -> tuple[CalendarFileEvidence, ...]:
    last_year = (creation_boundary - timedelta(microseconds=1)).year
    return tuple(
        CalendarFileEvidence(
            path=f"calendar/{year}.json",
            year=year,
            content_sha256=f"{year:064x}",
            session_count=250,
            first_session_date=date(year, 1, 2),
            last_session_date=date(year, 12, 30),
        )
        for year in range(_ANCHOR.year, last_year + 1)
    )


def _manifest_from_files(
    creation_boundary: datetime, files: tuple[DatasetFileEvidence, ...]
) -> DatasetManifest:
    return DatasetManifest(
        schema_version=1,
        creation_boundary=creation_boundary,
        calendar_files=_calendar_files(creation_boundary),
        files=files,
    )


def _manifest(creation_boundary: datetime) -> DatasetManifest:
    last_bar = creation_boundary
    files = tuple(_file_evidence(symbol, last_bar) for symbol in _SYMBOLS)
    return _manifest_from_files(creation_boundary, files)


def _config() -> ValidationConfig:
    return load_validation_config(DEFAULT_CONFIG_DIR)


_FIVE_YEAR_MANIFEST = _manifest(_shift(60))


def test_holdout_is_latest_twelve_complete_months() -> None:
    folds = plan_walk_forward_folds(_FIVE_YEAR_MANIFEST, _config())
    assert folds[-1].kind == "final_holdout"
    assert folds[-1].score_start == _shift(48)
    assert folds[-1].score_end == _shift(60)


def test_final_holdout_explicit_calendar_dates() -> None:
    manifest = _manifest(datetime(2026, 2, 1, tzinfo=UTC))
    folds = plan_walk_forward_folds(manifest, _config())
    assert folds[-1].score_start == datetime(2025, 2, 1, tzinfo=UTC)
    assert folds[-1].score_end == datetime(2026, 2, 1, tzinfo=UTC)


def test_outer_folds_expand_training_from_canonical_anchor() -> None:
    folds = plan_walk_forward_folds(_FIVE_YEAR_MANIFEST, _config())
    outer = [f for f in folds if f.kind == "outer_oos"]
    assert len(outer) == 4
    assert all(f.train_start == _ANCHOR for f in outer)
    assert [f.score_start for f in outer] == [_shift(24), _shift(30), _shift(36), _shift(42)]
    assert [f.score_end for f in outer] == [_shift(30), _shift(36), _shift(42), _shift(48)]
    assert [f.train_end for f in outer] == [f.score_start for f in outer]


def test_folds_have_no_overlap_or_gap() -> None:
    folds = plan_walk_forward_folds(_FIVE_YEAR_MANIFEST, _config())
    for previous, current in zip(folds, folds[1:]):
        assert previous.score_end == current.score_start


def test_folds_are_stably_ordered_by_index() -> None:
    folds = plan_walk_forward_folds(_FIVE_YEAR_MANIFEST, _config())
    assert [f.index for f in folds] == list(range(len(folds)))


def test_insufficient_history_raises() -> None:
    manifest = _manifest(_shift(30))  # 30 months: below the required 24 + 12 = 36
    with pytest.raises(InsufficientHistoryError):
        plan_walk_forward_folds(manifest, _config())


def test_history_without_one_outer_oos_fold_is_insufficient() -> None:
    manifest = _manifest(_shift(36))
    with pytest.raises(InsufficientHistoryError):
        plan_walk_forward_folds(manifest, _config())


def test_first_bar_after_anchor_raises() -> None:
    files = tuple(_file_evidence(symbol, _shift(60), first_bar=_shift(1)) for symbol in _SYMBOLS)
    manifest = _manifest_from_files(_shift(60), files)
    with pytest.raises(InsufficientHistoryError):
        plan_walk_forward_folds(manifest, _config())


def test_stale_asset_common_end_mismatch_fails_closed() -> None:
    files = tuple(
        _file_evidence(symbol, _shift(36) if symbol == "USO" else _shift(60)) for symbol in _SYMBOLS
    )
    manifest = _manifest_from_files(_shift(60), files)
    with pytest.raises(InsufficientHistoryError):
        plan_walk_forward_folds(manifest, _config())


def test_btc_must_end_at_exact_common_month_boundary() -> None:
    creation_boundary = _shift(60)
    files = tuple(
        _file_evidence(
            symbol,
            creation_boundary - timedelta(hours=1) if symbol == "BTC/USD" else creation_boundary,
        )
        for symbol in _SYMBOLS
    )
    with pytest.raises(InsufficientHistoryError):
        plan_walk_forward_folds(_manifest_from_files(creation_boundary, files), _config())


def test_incomplete_trailing_month_fails_closed() -> None:
    partial = _shift(60) + (_shift(61) - _shift(60)) / 2
    manifest = _manifest(partial)
    with pytest.raises(InsufficientHistoryError):
        plan_walk_forward_folds(manifest, _config())


def test_output_independent_of_file_path_values() -> None:
    files_a = tuple(
        _file_evidence(symbol, _shift(60), path=f"data/one/{symbol}.jsonl") for symbol in _SYMBOLS
    )
    files_b = tuple(
        _file_evidence(symbol, _shift(60), path=f"data/two/{symbol}.jsonl") for symbol in _SYMBOLS
    )
    manifest_a = _manifest_from_files(_shift(60), files_a)
    manifest_b = _manifest_from_files(_shift(60), files_b)
    assert plan_walk_forward_folds(manifest_a, _config()) == plan_walk_forward_folds(
        manifest_b, _config()
    )


def test_folds_are_dst_transition_independent() -> None:
    folds = plan_walk_forward_folds(_manifest(datetime(2026, 12, 1, tzinfo=UTC)), _config())
    boundaries = {
        boundary
        for fold in folds
        for boundary in (fold.train_start, fold.train_end, fold.score_start, fold.score_end)
    }
    assert all(
        boundary.hour == 0 and boundary.utcoffset().total_seconds() == 0 for boundary in boundaries
    )


def test_backward_alignment_leaves_no_unscored_residual_gap() -> None:
    folds = plan_walk_forward_folds(_manifest(_shift(61)), _config())
    assert folds[0].train_end == folds[0].score_start
    assert folds[0].score_start >= _shift(24)
    for previous, current in zip(folds, folds[1:]):
        assert previous.score_end == current.score_start


def test_fold_planner_revalidates_constructed_manifest_children() -> None:
    manifest = _manifest(_shift(60))
    invalid_file = manifest.files[0].model_copy(update={"row_count": 0})
    invalid_manifest = DatasetManifest.model_construct(
        schema_version=1,
        creation_boundary=manifest.creation_boundary,
        local_root=manifest.local_root,
        calendar_files=manifest.calendar_files,
        files=(invalid_file,),
    )
    with pytest.raises(ValueError):
        plan_walk_forward_folds(invalid_manifest, _config())


def test_fold_planner_revalidates_constructed_validation_config() -> None:
    invalid_config = _config().model_copy(update={"minimum_training_months": 0})
    with pytest.raises(ValueError):
        plan_walk_forward_folds(_FIVE_YEAR_MANIFEST, invalid_config)


def test_fold_planner_requires_bound_relevant_calendar_years() -> None:
    manifest = _manifest(_shift(60)).model_copy(update={"calendar_files": ()})
    with pytest.raises(InsufficientHistoryError):
        plan_walk_forward_folds(manifest, _config())
