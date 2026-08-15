"""Phase 9 Task 4: deterministic walk-forward fold planning.

`plan_walk_forward_folds` turns one frozen all-five `DatasetManifest` plus
the committed `ValidationConfig` into an ordered tuple of `ValidationFold`:
consecutive, non-overlapping, gap-free `config.fold_months`-wide expanding-
window `outer_oos` folds, followed by exactly one `final_holdout` covering
the latest `config.final_holdout_months` complete UTC calendar months. A
partial first month remains training-only; outer folds are aligned backward
from the frozen holdout so no residual interval is silently unscored.

All arithmetic is calendar-based (plain `datetime` year/month/day/time-of-
day integers, via the stdlib `calendar` module for month lengths) --
independent of wall-clock, hostname, timezone conversion, or DST, since
every `ValidationFold` boundary is already UTC and month arithmetic never
touches a local timezone. The exact canonical anchor remains `train_start`;
only scoring boundaries align to complete UTC months. Output depends on
manifest coverage/calendar evidence and config -- never on a file's path,
so renamed or relocated source files plan identical folds.

Pure module: no broker SDK, no `os.environ`/`os.getenv`, no network, no
SQLite.
"""

from __future__ import annotations

import calendar
from datetime import datetime, time, timedelta

from tradebot.backtest.validation_models import (
    DatasetManifest,
    ValidationConfig,
    ValidationFold,
    _revalidate_dataset_manifest,
    _revalidate_validation_config,
)

__all__ = ["InsufficientHistoryError", "plan_walk_forward_folds"]


class InsufficientHistoryError(Exception):
    """Raised when all-five common coverage is incomplete, stale, or too
    short for training, at least one outer OOS fold, and the holdout."""


def _shift_months(moment: datetime, months: int) -> datetime:
    """`moment` shifted by an exact `months`-month calendar step,
    preserving day-of-month (clamped to the target month's actual last
    day) and every time-of-day component. `months` may be negative."""
    total = moment.month - 1 + months
    year = moment.year + total // 12
    month = total % 12 + 1
    last_day_of_month = calendar.monthrange(year, month)[1]
    day = min(moment.day, last_day_of_month)
    return moment.replace(year=year, month=month, day=day)


def _is_utc_month_boundary(moment: datetime) -> bool:
    return moment.day == 1 and moment.timetz().replace(tzinfo=None) == time(0, 0)


def _ceil_utc_month(moment: datetime) -> datetime:
    boundary = moment.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    return boundary if moment == boundary else _shift_months(boundary, 1)


def _months_between(start: datetime, end: datetime) -> int:
    return (end.year - start.year) * 12 + end.month - start.month


def plan_walk_forward_folds(
    manifest: DatasetManifest, config: ValidationConfig
) -> tuple[ValidationFold, ...]:
    """Plan the deterministic complete-calendar-month fold sequence."""
    canonical_manifest = _revalidate_dataset_manifest(manifest)
    canonical_config = _revalidate_validation_config(config)
    anchor = canonical_config.canonical_anchor
    symbols = tuple(file_evidence.symbol for file_evidence in canonical_manifest.files)
    expected_symbols = ("BTC/USD", "GLD", "QQQ", "SPY", "USO")
    if symbols != expected_symbols:
        raise InsufficientHistoryError(
            f"manifest must contain exactly the five primary symbols {expected_symbols!r}, "
            f"got {symbols!r}"
        )
    if not _is_utc_month_boundary(canonical_manifest.creation_boundary):
        raise InsufficientHistoryError(
            "DatasetManifest.creation_boundary must be the exclusive start of a complete "
            f"UTC calendar month, got {canonical_manifest.creation_boundary!r}"
        )
    expected_calendar_years = tuple(
        range(
            anchor.year,
            (canonical_manifest.creation_boundary - timedelta(microseconds=1)).year + 1,
        )
    )
    actual_calendar_years = tuple(evidence.year for evidence in canonical_manifest.calendar_files)
    if actual_calendar_years != expected_calendar_years:
        raise InsufficientHistoryError(
            f"manifest calendar years must be exactly {expected_calendar_years!r}, "
            f"got {actual_calendar_years!r}"
        )
    if any(
        evidence.first_session_date.month != 1 or evidence.last_session_date.month != 12
        for evidence in canonical_manifest.calendar_files
    ):
        raise InsufficientHistoryError("manifest must bind complete frozen calendar years")
    previous_month_start = _shift_months(canonical_manifest.creation_boundary, -1)
    for file_evidence in canonical_manifest.files:
        if file_evidence.symbol == "BTC/USD" and file_evidence.first_bar != anchor:
            raise InsufficientHistoryError(
                f"{file_evidence.path}: BTC/USD first_bar must equal canonical anchor "
                f"{anchor!r}, got {file_evidence.first_bar!r}"
            )
        if file_evidence.first_bar.date() > anchor.date():
            raise InsufficientHistoryError(
                f"{file_evidence.path}: first_bar {file_evidence.first_bar!r} is after "
                f"canonical anchor date {anchor.date()!r}"
            )
        if (
            file_evidence.symbol == "BTC/USD"
            and file_evidence.last_bar != canonical_manifest.creation_boundary
        ):
            raise InsufficientHistoryError(
                f"{file_evidence.path}: BTC/USD last_bar must equal the common complete "
                f"month boundary {canonical_manifest.creation_boundary!r}"
            )
        if (
            not previous_month_start
            < file_evidence.last_bar
            <= canonical_manifest.creation_boundary
        ):
            raise InsufficientHistoryError(
                f"{file_evidence.path}: last_bar {file_evidence.last_bar!r} does not prove "
                f"coverage through the common complete month ending "
                f"{canonical_manifest.creation_boundary!r}"
            )

    train_start = anchor
    first_scoring_boundary = _ceil_utc_month(
        _shift_months(anchor, canonical_config.minimum_training_months)
    )
    complete_boundary = canonical_manifest.creation_boundary
    required_scoring_months = canonical_config.fold_months + canonical_config.final_holdout_months
    available_scoring_months = _months_between(first_scoring_boundary, complete_boundary)
    if available_scoring_months < required_scoring_months:
        raise InsufficientHistoryError(
            f"dataset has {available_scoring_months} complete UTC calendar month(s) after "
            f"the required training interval ending {first_scoring_boundary!r}, fewer than "
            f"the required {required_scoring_months} (outer OOS fold + holdout)"
        )

    holdout_start = _shift_months(complete_boundary, -canonical_config.final_holdout_months)
    outer_months = _months_between(first_scoring_boundary, holdout_start)
    outer_count = outer_months // canonical_config.fold_months
    if outer_count < 1:
        raise InsufficientHistoryError("dataset cannot produce an outer OOS fold")
    score_start = _shift_months(holdout_start, -(outer_count * canonical_config.fold_months))

    folds: list[ValidationFold] = []
    index = 0
    while score_start < holdout_start:
        score_end = _shift_months(score_start, canonical_config.fold_months)
        folds.append(
            ValidationFold(
                index=index,
                kind="outer_oos",
                train_start=train_start,
                train_end=score_start,
                score_start=score_start,
                score_end=score_end,
            )
        )
        index += 1
        score_start = score_end

    folds.append(
        ValidationFold(
            index=index,
            kind="final_holdout",
            train_start=train_start,
            train_end=holdout_start,
            score_start=holdout_start,
            score_end=complete_boundary,
        )
    )
    return tuple(folds)
