"""Actual opened synthetic byte validation and custody-to-load evidence equality."""

from __future__ import annotations

from datetime import timedelta

import pytest

from tests.backtest.test_phase9b_authority import (
    SLOTS,
    Fixture,
    canonical,
    raw_rows,
    row,
    sha,
    utc,
)
from tradebot.automation.models import canonical_json_bytes
from tradebot.backtest.phase9b_authority import Phase9BDataError
from tradebot.backtest.phase9b_custody import PathOperations
from tradebot.backtest.phase9b_dataset import (
    build_partial_bar_evidence,
    open_and_validate_phase9b_bars,
    seal_phase9b_dataset_manifest,
)
from tradebot.core.models import Bar
from tradebot.core.timeframe import Timeframe


def mutated_raw(case):
    first, last = row(), row(SLOTS[-1])
    changes = {
        "malformed_timestamp": {"start": "yesterday"},
        "noncanonical_utc_timestamp": {"start": "2021-01-04T14:30:00+00:00"},
        "naive_timestamp": {"start": "2021-01-04T14:30:00"},
        "fractional_timestamp": {"start": "2021-01-04T14:30:00.000Z"},
        "non_15_minute_identity": {"end": "2021-01-04T15:00:00Z"},
        "non_15_minute_alignment": {"start": "2021-01-04T14:31:00Z", "end": "2021-01-04T14:46:00Z"},
        "wrong_symbol": {"symbol": "QQQ"},
        "wrong_timeframe": {"timeframe": "5min"},
        "undeclared_field": {"unexpected": {"x": 1}},
        "low_above_open": {"low": 100.5},
        "low_above_close": {"close": 97},
        "high_below_open": {"open": 103},
        "high_below_close": {"high": 100.5},
        "low_above_high": {"low": 103},
        "nan_price": {"open": "NaN"},
        "infinite_price": {"close": "Infinity"},
        "zero_price": {"low": 0},
        "negative_price": {"low": -1},
        "nan_volume": {"volume": "NaN"},
        "infinite_volume": {"volume": "Infinity"},
        "negative_volume": {"volume": -1},
        "float_ohlc_precision_collapse": {
            "open": "9007199254740992",
            "low": "9007199254740992.1",
            "close": "9007199254740992",
            "high": "9007199254740994",
        },
        "boolean_price": {"open": True},
        "coerced_partial": {"is_partial": "false"},
        "out_of_session": {"start": "2021-01-04T02:00:00Z", "end": "2021-01-04T02:15:00Z"},
        "before_lower_bound": {"start": "2021-01-03T23:45:00Z", "end": "2021-01-04T00:00:00Z"},
        "at_upper_bound": {"start": "2025-08-01T00:00:00Z", "end": "2025-08-01T00:15:00Z"},
        "after_upper_bound": {"start": "2026-08-01T00:00:00Z", "end": "2026-08-01T00:15:00Z"},
    }
    if case in changes:
        return raw_rows(first | changes[case], last)
    if case == "out_of_order":
        return raw_rows(last, first)
    if case == "duplicate_identity_same_bytes":
        return raw_rows(first, first, last)
    if case == "duplicate_identity_conflicting_bytes":
        return raw_rows(first, first | {"close": 100}, last)
    if case == "duplicate_partial":
        return raw_rows(first | {"is_partial": True}, first | {"is_partial": True}, first, last)
    if case == "partial_out_of_order":
        return raw_rows(last | {"is_partial": True}, first, last)
    if case == "recursive_duplicate_json_key":
        return raw_rows(first, last).replace(
            b'"timeframe":"15min"', b'"timeframe":{"x":1,"x":2}', 1
        )
    if case == "duplicate_json_key":
        return raw_rows(first, last).replace(b'"symbol":"SPY"', b'"symbol":"SPY","symbol":"SPY"', 1)
    if case == "nonfinite_json":
        return raw_rows(first, last).replace(b'"volume":0', b'"volume":NaN', 1)
    if case == "missing_eligible_bar":
        return raw_rows(first)
    if case == "empty_input":
        return b""
    if case == "blank_line":
        return canonical(first) + b"\n" + canonical(last)
    if case == "bom":
        return b"\xef\xbb\xbf" + raw_rows(first, last)
    if case == "invalid_utf8":
        return b"\xff"
    pytest.fail(f"unknown mutation {case}")


CASES = (
    "malformed_timestamp",
    "noncanonical_utc_timestamp",
    "naive_timestamp",
    "fractional_timestamp",
    "non_15_minute_identity",
    "non_15_minute_alignment",
    "recursive_duplicate_json_key",
    "duplicate_json_key",
    "nonfinite_json",
    "wrong_symbol",
    "wrong_timeframe",
    "undeclared_field",
    "out_of_order",
    "duplicate_identity_same_bytes",
    "duplicate_identity_conflicting_bytes",
    "duplicate_partial",
    "partial_out_of_order",
    "low_above_open",
    "low_above_close",
    "high_below_open",
    "high_below_close",
    "low_above_high",
    "nan_price",
    "infinite_price",
    "zero_price",
    "negative_price",
    "nan_volume",
    "infinite_volume",
    "negative_volume",
    "float_ohlc_precision_collapse",
    "boolean_price",
    "coerced_partial",
    "out_of_session",
    "missing_eligible_bar",
    "before_lower_bound",
    "at_upper_bound",
    "after_upper_bound",
    "empty_input",
    "blank_line",
    "bom",
    "invalid_utf8",
)


@pytest.mark.parametrize("case", CASES)
@pytest.mark.parametrize("boundary", ("seal", "load"))
def test_actual_opened_bytes_fail_provenance(tmp_path, case, boundary):
    fixture = Fixture(tmp_path)
    if boundary == "seal":
        fixture.raw = mutated_raw(case)
        with pytest.raises(Phase9BDataError, match="INVALID_PROVENANCE") as caught:
            fixture.seal()
    else:
        manifest = fixture.seal()
        fixture.reads.clear()
        fixture.raw = mutated_raw(case)
        # Bind the corrupt source so the parser, not a stale hash, is tested.
        file = manifest.files[0].model_copy(
            update={"content_sha256": sha(fixture.raw), "byte_length": len(fixture.raw)}
        )
        manifest = manifest.model_copy(update={"files": (file,)})
        cap, ctx, dataset = fixture.prepare_manifest(manifest)
        with pytest.raises(Phase9BDataError, match="INVALID_PROVENANCE") as caught:
            open_and_validate_phase9b_bars(
                authority=cap,
                authority_context=ctx,
                dataset=dataset,
                policy=fixture.policy,
                calendar=fixture.calendar,
                read_data_bytes=fixture.read,
            )
    if caught.value.code != "INVALID_PROVENANCE" or fixture.reads != [fixture.path]:
        pytest.fail(f"expected actual one-open validation: {caught.value.code}, {fixture.reads}")


def test_partial_and_complete_same_slot_seal_preflight_load(tmp_path):
    fixture = Fixture(tmp_path, raw_rows(row(), row(SLOTS[-1], is_partial=True), row(SLOTS[-1])))
    manifest = fixture.seal()
    cap, ctx, dataset = fixture.prepare_manifest(manifest)
    parsed = open_and_validate_phase9b_bars(
        authority=cap,
        authority_context=ctx,
        dataset=dataset,
        policy=fixture.policy,
        calendar=fixture.calendar,
        read_data_bytes=fixture.read,
    )
    assert len(parsed.bars) == 2
    assert all(not bar.is_partial and bar.volume == 0 for bar in parsed.bars)
    assert parsed.coverage.unexpected_missing_count == 0
    assert parsed.coverage.start_bound == utc("2021-01-04T00:00:00Z")
    assert parsed.bars[-1].end < utc("2025-08-01T00:00:00Z")
    partial = parsed.excluded_partial_bars[0]
    assert partial.source_repo_relative_path == fixture.relative
    assert partial.source_sha256 == sha(fixture.raw)
    assert partial.line_number == 2
    assert partial.timestamp == SLOTS[-1][0]
    assert partial.end_timestamp == SLOTS[-1][1]
    partial_bar = parsed.bars[-1].model_copy(update={"is_partial": True})
    assert partial.row_identity_sha256 == sha(canonical_json_bytes(partial_bar))
    assert canonical(partial.model_dump(mode="json")) == canonical(
        dict(manifest.excluded_partial_bars[0])
    )
    assert fixture.reads == [fixture.path]


def test_partial_only_does_not_cover_expected_slot_or_write_manifest(tmp_path):
    fixture = Fixture(tmp_path, raw_rows(row(is_partial=True), row(SLOTS[-1])))
    with pytest.raises(
        Phase9BDataError, match="complete eligible bars do not cover every expected slot"
    ):
        fixture.seal()
    assert not fixture.manifest_path.exists()
    assert fixture.reads == [fixture.path]


@pytest.mark.parametrize(
    "field,value",
    (
        ("status", "unknown"),
        ("status", "conflicting"),
        ("future_dependent", "true"),
        ("as_of_utc", "2025-08-01T00:00:00Z"),
        ("source_max_timestamp", "2026-08-01T00:00:00Z"),
        ("digest", "not-sha256"),
        ("provider", ""),
        ("export_identity", "different-export"),
    ),
)
def test_invalid_adjustment_lineage_is_rejected_before_data_open(tmp_path, field, value):
    fixture = Fixture(tmp_path)
    fixture.lineage[field] = value
    fixture.custody, fixture.custody_context = fixture.authority()
    with pytest.raises(Phase9BDataError, match="INVALID_PROVENANCE"):
        fixture.seal()
    assert fixture.reads == []


@pytest.mark.parametrize(
    "field",
    (
        "provider",
        "acquisition",
        "timestamp_convention",
        "custody_attestation",
        "adjustment_digest",
        "transform_policy",
        "calendar_name",
        "calendar_version",
    ),
)
def test_complete_provenance_required_before_open(tmp_path, field):
    fixture = Fixture(tmp_path)
    fixture.provenance.pop(field)
    fixture.custody, fixture.custody_context = fixture.authority()
    with pytest.raises(Phase9BDataError):
        fixture.seal()
    assert fixture.reads == []


def test_calendar_schedule_mismatch_rejects_actual_loaded_bytes(tmp_path):
    fixture = Fixture(tmp_path)
    cap, ctx, dataset = fixture.prepare()
    fixture.calendar.slots = (SLOTS[0],)
    with pytest.raises(Phase9BDataError, match="INVALID_PROVENANCE"):
        open_and_validate_phase9b_bars(
            authority=cap,
            authority_context=ctx,
            dataset=dataset,
            policy=fixture.policy,
            calendar=fixture.calendar,
            read_data_bytes=fixture.read,
        )
    assert fixture.reads == [fixture.path]


def test_one_calendar_closure_and_exact_lower_bound_positive_control(tmp_path):
    start, end = utc("2021-01-04T00:00:00Z"), utc("2025-08-01T00:00:00Z")
    # Artificial calendar: one eligible slot a day, except one declared closure.
    slots = tuple(
        (start + timedelta(days=i), start + timedelta(days=i, minutes=15))
        for i in range((end - start).days)
        if i != 1
    )
    fixture = Fixture(tmp_path, slots=slots)
    cap, ctx, dataset = fixture.prepare()
    parsed = open_and_validate_phase9b_bars(
        authority=cap,
        authority_context=ctx,
        dataset=dataset,
        policy=fixture.policy,
        calendar=fixture.calendar,
        read_data_bytes=fixture.read,
    )
    assert parsed.bars[0].start == start
    assert parsed.coverage.calendar_closure_count == 1
    assert parsed.coverage.unexpected_missing_count == 0


@pytest.mark.parametrize(
    "field,value",
    (
        ("row_count", 3),
        ("complete_row_count", 3),
        ("first_timestamp", SLOTS[-1][0]),
        ("last_timestamp", SLOTS[0][0]),
    ),
)
def test_file_metadata_matches_opened_rows(tmp_path, field, value):
    fixture = Fixture(tmp_path)
    manifest = fixture.seal()
    updates = {field: value}
    if field in {"row_count", "complete_row_count"}:
        updates.update(row_count=3, complete_row_count=3)
    file = manifest.files[0].model_copy(update=updates)
    cap, ctx, dataset = fixture.prepare_manifest(manifest.model_copy(update={"files": (file,)}))
    with pytest.raises(Phase9BDataError, match="INVALID_PROVENANCE"):
        open_and_validate_phase9b_bars(
            authority=cap,
            authority_context=ctx,
            dataset=dataset,
            policy=fixture.policy,
            calendar=fixture.calendar,
            read_data_bytes=fixture.read,
        )
    assert fixture.reads == [fixture.path]


def test_lineage_cannot_claim_source_cutoff_before_actual_export(tmp_path):
    fixture = Fixture(tmp_path)
    fixture.lineage["source_max_timestamp"] = "2021-01-04T14:45:00Z"
    fixture.custody, fixture.custody_context = fixture.authority()
    with pytest.raises(Phase9BDataError, match="INVALID_PROVENANCE"):
        fixture.seal()
    assert fixture.reads == []


@pytest.mark.parametrize("field", ("hash", "bytes", "coverage", "partial"))
def test_loaded_bytes_and_derived_evidence_must_match_seal(tmp_path, field):
    fixture = Fixture(tmp_path, raw_rows(row(is_partial=True), row(), row(SLOTS[-1])))
    manifest = fixture.seal()
    if field == "hash":
        file = manifest.files[0].model_copy(update={"content_sha256": "f" * 64})
        manifest = manifest.model_copy(update={"files": (file,)})
    elif field == "bytes":
        file = manifest.files[0].model_copy(
            update={"byte_length": manifest.files[0].byte_length + 1}
        )
        manifest = manifest.model_copy(update={"files": (file,)})
    elif field == "coverage":
        manifest = manifest.model_copy(
            update={"coverage": dict(manifest.coverage) | {"calendar_closure_count": 0}}
        )
    else:
        evidence = dict(manifest.excluded_partial_bars[0]) | {"line_number": 2}
        manifest = manifest.model_copy(update={"excluded_partial_bars": (evidence,)})
    cap, ctx, dataset = fixture.prepare_manifest(manifest)
    with pytest.raises(Phase9BDataError, match="INVALID_PROVENANCE"):
        open_and_validate_phase9b_bars(
            authority=cap,
            authority_context=ctx,
            dataset=dataset,
            policy=fixture.policy,
            calendar=fixture.calendar,
            read_data_bytes=fixture.read,
        )
    assert fixture.reads == [fixture.path]


@pytest.mark.parametrize("case", ("ordered", "reversed", "duplicate_complete", "duplicate_partial"))
def test_ordering_and_duplicate_rules_span_files(tmp_path, case):
    fixture = Fixture(tmp_path)
    second = fixture.input / "second.jsonl"
    second.write_bytes(b"synthetic placeholder")
    if case == "ordered":
        rows = ((row(),), (row(SLOTS[-1]),))
    elif case == "reversed":
        rows = ((row(SLOTS[-1]),), (row(),))
    elif case == "duplicate_complete":
        rows = ((row(),), (row(), row(SLOTS[-1])))
    else:
        rows = ((row(is_partial=True),), (row(is_partial=True), row(), row(SLOTS[-1])))
    declarations = []
    raw_by_path = {}
    for path, records in zip((fixture.path, second), rows, strict=True):
        declarations.append(
            fixture.declared
            | {
                "relative_path": path.name,
                "source_repo_relative_path": path.relative_to(tmp_path).as_posix(),
                "first_timestamp": utc(records[0]["start"]),
                "last_timestamp": utc(records[-1]["start"]),
            }
        )
        raw_by_path[path] = raw_rows(*records)
    cap, ctx = fixture.authority(mutate=lambda v: v["payload"].update(declared_inputs=declarations))
    opened = []

    def reader(path):
        opened.append(path)
        return raw_by_path[path]

    args = dict(
        authority=cap,
        authority_context=ctx,
        policy=fixture.policy,
        calendar=fixture.calendar,
        read_data_bytes=reader,
        path_ops=PathOperations.system(),
    )
    if case == "ordered":
        manifest = seal_phase9b_dataset_manifest(**args)
        assert len(manifest.files) == 2
    else:
        with pytest.raises(Phase9BDataError, match="INVALID_PROVENANCE"):
            seal_phase9b_dataset_manifest(**args)
    assert opened == [fixture.path, second]


@pytest.mark.parametrize(
    "field,value",
    (
        ("source_repo_relative_path", "../x"),
        ("source_repo_relative_path", "C:/x"),
        ("source_repo_relative_path", "x./y"),
        ("source_sha256", "wrong"),
        ("line_number", 0),
        ("line_number", True),
    ),
)
def test_shared_partial_constructor_rejects_invalid_source_binding(field, value):
    bar = Bar(
        symbol="SPY",
        timeframe=Timeframe.from_config("15min", "equity"),
        start=SLOTS[0][0],
        end=SLOTS[0][1],
        open=100,
        high=102,
        low=98,
        close=101,
        volume=0,
        is_partial=True,
    )
    args = dict(
        bar=bar,
        source_repo_relative_path="data/phase9b/development/test.jsonl",
        source_sha256="a" * 64,
        line_number=1,
    )
    args[field] = value
    with pytest.raises(Phase9BDataError, match="INVALID_PROVENANCE"):
        build_partial_bar_evidence(**args)


def test_short_partial_is_excluded_without_hiding_the_complete_slot(tmp_path):
    fixture = Fixture(
        tmp_path, raw_rows(row(is_partial=True, end="2021-01-04T14:35:00Z"), row(), row(SLOTS[-1]))
    )
    cap, ctx, dataset = fixture.prepare()
    parsed = open_and_validate_phase9b_bars(
        authority=cap,
        authority_context=ctx,
        dataset=dataset,
        policy=fixture.policy,
        calendar=fixture.calendar,
        read_data_bytes=fixture.read,
    )
    assert len(parsed.bars) == 2
    assert parsed.excluded_partial_bars[0].end_timestamp == utc("2021-01-04T14:35:00Z")


@pytest.mark.parametrize("operation", ("missing", "duplicate", "unordered", "overlap", "nonutc"))
def test_malformed_calendar_intervals_are_rejected(tmp_path, operation):
    fixture = Fixture(tmp_path)
    cap, ctx, dataset = fixture.prepare()
    fixture.calendar.slots = {
        "missing": (),
        "duplicate": (SLOTS[0], SLOTS[0], SLOTS[-1]),
        "unordered": tuple(reversed(SLOTS)),
        "overlap": (SLOTS[0], (SLOTS[0][0] + timedelta(minutes=5), SLOTS[0][1]), SLOTS[-1]),
        "nonutc": ((SLOTS[0][0].replace(tzinfo=None), SLOTS[0][1].replace(tzinfo=None)), SLOTS[-1]),
    }[operation]
    with pytest.raises(Phase9BDataError, match="INVALID_PROVENANCE"):
        open_and_validate_phase9b_bars(
            authority=cap,
            authority_context=ctx,
            dataset=dataset,
            policy=fixture.policy,
            calendar=fixture.calendar,
            read_data_bytes=fixture.read,
        )
    assert fixture.reads == [fixture.path]
