"""Phase 9 Task 7: all-five synthetic classification proof, CLI refusal
behavior, and one genuine end-to-end CLI run through the real shared
engine/risk/gateway/simulator path.

Scope note: building a fully compliant, calendar-exact multi-month bar
history for all five committed symbols is itself a substantial synthetic-
data-generation exercise (real historical-data acquisition remains Task 8's
own human-authorized-credential scope, explicitly out of this packet). This
module builds one such minimal-but-genuinely-compliant synthetic all-five
`DatasetManifest` (a real `tzdata`-correct Eastern trading calendar, real
session-anchored/calendar-anchored bars, real `verify_dataset_manifest`
success) and drives the real CLI against it for one strategy (SPY mean
reversion) end to end -- proving genuine subprocess-isolated engine/risk/
gateway/simulator traversal, not merely a synthetic evidence assembly.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
import yaml

from scripts.run_validation import RunValidationInputError, main, run_validation
from tradebot.backtest.dataset import (
    BTC_GAP_POLICY_HASH,
    BTC_GAP_POLICY_ID,
    DatasetFileMetadata,
    DatasetMetadata,
    SyntheticGapRecord,
    _expected_session_bars,
    build_dataset_manifest,
    required_btc_gap_windows,
    timeframe_token,
)
from tradebot.backtest.validation_models import (
    StrategyTechnicalClassification,
    StrategyValidationEvidence,
    ValidationRunKey,
    ValidationRunReceipt,
)
from tradebot.backtest.validation_report import classify_strategy, write_phase9_reports
from tradebot.core.config import DEFAULT_CONFIG_DIR
from tradebot.core.models import Bar
from tradebot.core.timeframe import Timeframe
from tradebot.execution.admission.risk_context_service import RiskContextService

_EASTERN = ZoneInfo("America/New_York")
_ANCHOR = datetime(2021, 1, 4, tzinfo=UTC)
_CREATION_BOUNDARY = datetime(2021, 5, 1, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _reset_risk_context_service():
    yield
    RiskContextService._reset_for_testing()


@pytest.fixture(autouse=True)
def _isolated_holdout_seal_registry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """The final-holdout seal registry (`scripts/run_validation.py`'s own
    `_HOLDOUT_SEAL_REGISTRY_ROOT`) is deliberately a single fixed,
    caller-path-independent location beneath the real repository -- durable
    across separate `--output` directories and processes, by design (Phase 9
    Packet B remediation). Left unpatched, every test in this module that
    exercises the real `run_validation()` pipeline against deterministic
    synthetic datasets would collide on the identical real on-disk registry
    (several fixtures here produce byte-identical dataset content across
    distinct test functions). Redirecting it to this test's own isolated
    `tmp_path` keeps every test hermetic without weakening the production
    registry's own fixed-root design."""
    import scripts.run_validation as run_validation_module

    monkeypatch.setattr(
        run_validation_module,
        "_HOLDOUT_SEAL_REGISTRY_ROOT",
        tmp_path / "isolated-holdout-seal-registry",
    )


# ---------------------------------------------------------------------------
# Part 1: exact all-five technical classification (design doc's own SPY
# eligible / QQQ park-PF / BTC park-at-2x-costs / GLD insufficient-evidence /
# USO park-drawdown matrix)
# ---------------------------------------------------------------------------


def _base_evidence(
    strategy_name: str, strategy_type: str, **overrides: object
) -> StrategyValidationEvidence:
    from tradebot.backtest.validation_models import ParameterCandidate, _parameter_candidate_hash

    parameter_values = (("period", "20"),)
    candidate = ParameterCandidate(
        strategy_type=strategy_type,
        parameter_values=parameter_values,
        candidate_hash=_parameter_candidate_hash(strategy_type, parameter_values),
    )
    fields: dict[str, object] = dict(
        strategy_name=strategy_name,
        strategy_type=strategy_type,
        selected_candidate=candidate,
        has_sufficient_history=True,
        has_profitable_neighborhood=True,
        has_hidden_control_activation=False,
        minimum_oos_round_trips=100,
        minimum_profit_factor=Decimal("1.2"),
        maximum_drawdown_pct=Decimal("10.0"),
        outer_oos_round_trip_count=150,
        outer_oos_net_profit_1x=Decimal("1000"),
        outer_oos_net_profit_2x=Decimal("500"),
        outer_oos_profit_factor_1x=Decimal("1.5"),
        outer_oos_profit_factor_2x=Decimal("1.3"),
        outer_oos_max_drawdown_pct=Decimal("5.0"),
        holdout_round_trip_count=50,
        holdout_net_profit_1x=Decimal("300"),
        holdout_net_profit_2x=Decimal("150"),
        holdout_profit_factor_1x=Decimal("1.4"),
        holdout_profit_factor_2x=Decimal("1.25"),
        holdout_max_drawdown_pct=Decimal("4.0"),
    )
    fields.update(overrides)
    return StrategyValidationEvidence(**fields)


class TestAllFiveSyntheticClassification:
    def test_spy_is_eligible(self) -> None:
        evidence = _base_evidence("spy_mean_reversion", "mean_reversion")
        verdict = classify_strategy(evidence)
        assert verdict.classification is StrategyTechnicalClassification.ELIGIBLE_FOR_GATE_A_REVIEW

    def test_qqq_is_parked_for_profit_factor(self) -> None:
        evidence = _base_evidence(
            "qqq_mean_reversion", "mean_reversion", holdout_profit_factor_1x=Decimal("1.1")
        )
        verdict = classify_strategy(evidence)
        assert verdict.classification is StrategyTechnicalClassification.PARK
        assert "park:holdout_profit_factor_1x_below_minimum_or_undefined" in verdict.reasons

    def test_btc_is_parked_at_two_times_costs(self) -> None:
        evidence = _base_evidence(
            "btc_momentum_breakout",
            "momentum_breakout",
            outer_oos_net_profit_2x=Decimal("-10"),
            holdout_net_profit_2x=Decimal("-5"),
        )
        verdict = classify_strategy(evidence)
        assert verdict.classification is StrategyTechnicalClassification.PARK
        assert "park:outer_oos_net_profit_2x_not_positive" in verdict.reasons
        assert "park:holdout_net_profit_2x_not_positive" in verdict.reasons
        # Base (1x) cost figures remain genuinely positive -- proving this
        # strategy is parked specifically because of the 2x-cost stress,
        # not because its underlying edge is absent.
        assert evidence.outer_oos_net_profit_1x > 0
        assert evidence.holdout_net_profit_1x > 0

    def test_gld_is_insufficient_evidence(self) -> None:
        evidence = _base_evidence(
            "gld_trend_following",
            "trend_following",
            has_sufficient_history=False,
            outer_oos_round_trip_count=12,
        )
        verdict = classify_strategy(evidence)
        assert verdict.classification is StrategyTechnicalClassification.INSUFFICIENT_EVIDENCE
        assert verdict.selected_candidate is None

    def test_uso_is_parked_for_drawdown(self) -> None:
        evidence = _base_evidence(
            "uso_trend_following", "trend_following", holdout_max_drawdown_pct=Decimal("15.0")
        )
        verdict = classify_strategy(evidence)
        assert verdict.classification is StrategyTechnicalClassification.PARK
        assert "park:holdout_max_drawdown_pct_at_or_above_maximum_or_undefined" in verdict.reasons

    def test_write_phase9_reports_summarizes_the_exact_all_five_outcome(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Structural, classify_strategy-level proof of the exact
        SPY-eligible/QQQ-park-profit-factor/BTC-park-2x-cost/GLD-
        insufficient-evidence/USO-park-drawdown matrix -- typed synthetic
        evidence, not real backtest artifacts, so `_authenticate_artifact_
        evidence` is monkeypatched out exactly as test_validation_report.py's
        own autouse fixture does for its structural/report-shape tests. The
        genuine real-subprocess proof of this same matrix is
        `TestGenuineAllFiveMatrix`'s own
        `test_real_engine_produces_eligible_park_and_insufficient_evidence`
        below."""
        import tradebot.backtest.validation_report as report_module
        from tests.backtest.test_validation_report import (
            _HOLDOUT_SEAL_SHA256,
            _authenticated_trace,
            _full_coverage_receipts,
            _make_fold,
            _minimal_manifest,
        )
        from tradebot.backtest.validation_models import load_validation_config

        monkeypatch.setattr(
            report_module, "_authenticate_artifact_evidence", lambda **_kwargs: None
        )

        evidences = (
            _base_evidence("spy_mean_reversion", "mean_reversion"),
            _base_evidence(
                "qqq_mean_reversion",
                "mean_reversion",
                holdout_profit_factor_1x=Decimal("1.1"),
            ),
            _base_evidence(
                "btc_momentum_breakout",
                "momentum_breakout",
                outer_oos_net_profit_2x=Decimal("-10"),
                holdout_net_profit_2x=Decimal("-5"),
            ),
            _base_evidence(
                "gld_trend_following",
                "trend_following",
                has_sufficient_history=False,
                outer_oos_round_trip_count=12,
            ),
            _base_evidence(
                "uso_trend_following",
                "trend_following",
                holdout_max_drawdown_pct=Decimal("15.0"),
            ),
        )
        verdicts = tuple(classify_strategy(evidence) for evidence in evidences)
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        manifest = _minimal_manifest(tmp_path)
        folds = (_make_fold(0), _make_fold(1, kind="final_holdout"))
        candidates_by_strategy = {
            evidence.strategy_name: (evidence.selected_candidate,) for evidence in evidences
        }
        receipts = tuple(
            receipt
            for evidence in evidences
            for receipt in _full_coverage_receipts(
                policy=policy,
                manifest=manifest,
                folds=folds,
                candidate=evidence.selected_candidate,
                strategy_name=evidence.strategy_name,
            )
        )
        written = write_phase9_reports(
            tmp_path / "evidence",
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy=candidates_by_strategy,
            receipts=receipts,
            verdicts=verdicts,
            selection_trace=tuple(
                _authenticated_trace(
                    policy=policy,
                    folds=folds,
                    verdict=verdict,
                    candidate=evidence.selected_candidate,
                    receipts=receipts,
                )
                for evidence, verdict in zip(evidences, verdicts, strict=True)
            ),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        summary_path = next(p for p in written if p.name == "phase9_verification_summary.json")
        payload = json.loads(summary_path.read_text(encoding="utf-8"))
        assert payload["classifications"] == {
            "spy_mean_reversion": "eligible_for_gate_a_review",
            "qqq_mean_reversion": "park",
            "btc_momentum_breakout": "park",
            "gld_trend_following": "insufficient_evidence",
            "uso_trend_following": "park",
        }
        assert payload["eligible_strategy_names"] == ["spy_mean_reversion"]


# ---------------------------------------------------------------------------
# Part 2: local-only CLI refusal behavior (no dataset construction needed)
# ---------------------------------------------------------------------------


class TestCliRefusals:
    def test_url_validation_config_is_refused(
        self, tmp_path: Path, capsys: pytest.CaptureFixture
    ) -> None:
        exit_code = main(
            [
                "--validation-config",
                "https://example.com/validation.yaml",
                "--dataset-manifest",
                str(tmp_path / "manifest.json"),
                "--runtime-config-dir",
                str(tmp_path),
                "--backtest-config",
                str(tmp_path / "backtest.yaml"),
                "--output",
                str(tmp_path / "out"),
            ]
        )
        assert exit_code == 1
        captured = capsys.readouterr()
        assert "refused" in captured.err
        assert "Traceback" not in captured.err

    def test_missing_dataset_manifest_is_refused(self, tmp_path: Path) -> None:
        validation_config = tmp_path / "validation.yaml"
        validation_config.write_text(
            (DEFAULT_CONFIG_DIR / "validation.yaml").read_text(encoding="utf-8"), encoding="utf-8"
        )
        exit_code = main(
            [
                "--validation-config",
                str(validation_config),
                "--dataset-manifest",
                str(tmp_path / "does-not-exist.json"),
                "--runtime-config-dir",
                str(tmp_path),
                "--backtest-config",
                str(tmp_path / "backtest.yaml"),
                "--output",
                str(tmp_path / "out"),
            ]
        )
        assert exit_code == 1

    def test_non_directory_runtime_config_dir_is_refused(self, tmp_path: Path) -> None:
        validation_config = tmp_path / "validation.yaml"
        validation_config.write_text("schema_version: 1\n", encoding="utf-8")
        not_a_dir = tmp_path / "file.txt"
        not_a_dir.write_text("x", encoding="utf-8")
        exit_code = main(
            [
                "--validation-config",
                str(validation_config),
                "--dataset-manifest",
                str(tmp_path / "manifest.json"),
                "--runtime-config-dir",
                str(not_a_dir),
                "--backtest-config",
                str(tmp_path / "backtest.yaml"),
                "--output",
                str(tmp_path / "out"),
            ]
        )
        assert exit_code == 1

    def test_run_validation_rejects_a_dataset_manifest_with_a_mutated_hash(
        self, tmp_path: Path
    ) -> None:
        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
        payload["files"][0]["content_sha256"] = "0" * 64
        manifest_path.write_text(json.dumps(payload), encoding="utf-8")

        validation_config = tmp_path / "validation.yaml"
        validation_config.write_text(_tiny_validation_policy_yaml(), encoding="utf-8")
        with pytest.raises(RunValidationInputError):
            run_validation(
                validation_config_path=validation_config,
                dataset_manifest_path=manifest_path,
                runtime_config_dir=DEFAULT_CONFIG_DIR,
                backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
                output_dir=tmp_path / "out",
            )


# ---------------------------------------------------------------------------
# Part 3: genuine end-to-end run through the real subprocess-isolated
# engine/risk/gateway/simulator path
# ---------------------------------------------------------------------------


def _weekday_sessions(year: int) -> dict[date, tuple[datetime, datetime]]:
    sessions: dict[date, tuple[datetime, datetime]] = {}
    day = date(year, 1, 1)
    one_day = timedelta(days=1)
    while day.year == year:
        if day.weekday() < 5:
            session_open = datetime(
                day.year, day.month, day.day, 9, 30, tzinfo=_EASTERN
            ).astimezone(UTC)
            session_close = datetime(
                day.year, day.month, day.day, 16, 0, tzinfo=_EASTERN
            ).astimezone(UTC)
            sessions[day] = (session_open, session_close)
        day += one_day
    return sessions


def _calendar_payload(sessions: dict[date, tuple[datetime, datetime]]) -> dict:
    return {
        d.isoformat(): {"open": open_.isoformat(), "close": close_.isoformat()}
        for d, (open_, close_) in sessions.items()
    }


def _bar_dict(
    symbol: str,
    timeframe: Timeframe,
    start: datetime,
    end: datetime,
    is_partial: bool,
    ohlc: tuple[float, float, float, float],
) -> dict:
    open_, high, low, close = ohlc
    bar = Bar(
        symbol=symbol,
        timeframe=timeframe,
        start=start,
        end=end,
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=1000.0,
        is_partial=is_partial,
    )
    return bar.model_dump(mode="json")


def _synthetic_ohlc_series(
    count: int, *, base: float, amplitude: float
) -> list[tuple[float, float, float, float]]:
    """A deterministic, non-degenerate, strictly non-decreasing OHLC
    series: real bar-to-bar variation (never flat -- a flat series makes
    every bar's close exactly equal its own rolling mean, which trivially
    satisfies `MeanReversionStrategy`'s `<=` entry condition on every bar
    once warmed up), but a monotonic uptrend so `close` is never below its
    own trailing rolling mean by any threshold -- `MeanReversionStrategy`
    (`strategies/mean_reversion.py`) therefore never emits an `ENTER_LONG`
    at all. This is a deliberate scope boundary (see module docstring):
    `MeanReversionStrategy` tracks "an entry signal was emitted" as its own
    local flag, independent of whether that entry was ever actually
    admitted, so a real admission-layer rejection later produces an
    `EXIT_LONG` with no corresponding live position -- a real
    `execution/admission_gateway.py` behavior this packet's allowed paths
    cannot touch. A genuinely signal-triggering proof needs real historical
    price/volatility characteristics (or a hand-choreographed fixture, as
    Phase 8's own `tests/backtest/fixtures.py` builds), not ad-hoc
    synthetic noise -- this module instead proves genuine subprocess-
    isolated engine/risk/gateway/artifact-verification traversal with an
    honest zero-trade outcome. Reproducible/deterministic, never
    `random`/wall-clock-seeded."""
    rows: list[tuple[float, float, float, float]] = []
    state = 987654321
    previous_close = base
    for _index in range(count):
        state = (1103515245 * state + 12345) & 0x7FFFFFFF
        noise = (state / 0x7FFFFFFF) * (amplitude * 0.02)
        close = round(previous_close + amplitude * 0.01 + noise, 2)
        open_ = previous_close
        high = round(max(open_, close) + amplitude * 0.02, 2)
        low = round(max(min(open_, close) - amplitude * 0.02, 0.01), 2)
        rows.append((round(open_, 2), high, low, close))
        previous_close = close
    return rows


def _equity_bars(symbol: str, timeframe: Timeframe, sessions: dict) -> list[dict]:
    boundaries = _expected_session_bars(
        timeframe, sessions, start=_ANCHOR, cutoff=_CREATION_BOUNDARY
    )
    ohlc_series = _synthetic_ohlc_series(len(boundaries), base=100.0, amplitude=4.0)
    return [
        _bar_dict(symbol, timeframe, start, end, is_partial, ohlc)
        for (start, end, is_partial), ohlc in zip(boundaries, ohlc_series, strict=True)
    ]


def _btc_bars() -> list[dict]:
    timeframe = Timeframe.from_config("1hour", "crypto")
    boundaries = []
    current = _ANCHOR
    step = timedelta(hours=1)
    while current < _CREATION_BOUNDARY:
        boundaries.append((current, current + step, False))
        current += step
    ohlc_series = _synthetic_ohlc_series(len(boundaries), base=40000.0, amplitude=800.0)
    rows = [
        _bar_dict("BTC/USD", timeframe, start, end, is_partial, ohlc)
        for (start, end, is_partial), ohlc in zip(boundaries, ohlc_series, strict=True)
    ]
    _apply_authorized_btc_gaps(rows, start=_ANCHOR, end_exclusive=_CREATION_BOUNDARY)
    return rows


def _write_jsonl(path: Path, rows: list[dict]) -> Path:
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    return path


def _gap_records_for_range(start: datetime, end_exclusive: datetime) -> tuple[str, ...]:
    """The exact canonical `gap_summary` entries `verify_dataset_manifest`'s
    unconditional required-vs-declared BTC/USD gap check requires for a
    BTC/USD file spanning `[start, end_exclusive)` -- one `SyntheticGapRecord`
    per authorized window `required_btc_gap_windows` returns, matching the
    real flat/zero-volume bars `_apply_authorized_btc_gaps` carries forward
    over that same window."""
    crypto_1hour = Timeframe.from_config("1hour", "crypto")
    return tuple(
        sorted(
            SyntheticGapRecord(
                source="alpaca",
                symbol="BTC/USD",
                start=window_start,
                end=window_end,
                raw_timeframe="1minute",
                target_timeframe=timeframe_token(crypto_1hour),
                missing_count=int((window_end - window_start) / timedelta(hours=1)),
                disposition="carry_forward_previous_close",
                fill_method="zero_volume_flat_ohlc",
                policy_id=BTC_GAP_POLICY_ID,
                policy_hash=BTC_GAP_POLICY_HASH,
            ).to_canonical_string()
            for window_start, window_end in required_btc_gap_windows(start, end_exclusive)
        )
    )


def _apply_authorized_btc_gaps(
    rows: list[dict], *, start: datetime, end_exclusive: datetime
) -> None:
    """Overwrites every bar inside an authorized Task 8 BTC/USD gap window
    intersecting `[start, end_exclusive)` with the flat, zero-volume,
    carried-forward-previous-close shape `verify_dataset_manifest` requires
    to match `_gap_records_for_range`'s own declared inventory -- mutates
    `rows` (already in chronological file order) in place."""
    windows = required_btc_gap_windows(start, end_exclusive)
    previous_close: float | None = None
    for row in rows:
        bar_start = datetime.fromisoformat(row["start"])
        if previous_close is not None and any(
            window_start <= bar_start < window_end for window_start, window_end in windows
        ):
            row.update(
                open=previous_close,
                high=previous_close,
                low=previous_close,
                close=previous_close,
                volume=0.0,
            )
        previous_close = row["close"]


def _build_all_five_dataset_manifest(tmp_path: Path) -> Path:
    """Builds one real, `verify_dataset_manifest`-passing all-five
    `DatasetManifest` covering exactly the canonical anchor
    (2021-01-04T00:00Z) through 2021-05-01T00:00Z, and returns the path of
    its own written `dataset_manifest.json` (whose sibling `phase9-dataset/`
    directory `build_dataset_manifest` itself published)."""
    root = tmp_path / "dataset-root"
    root.mkdir()
    sessions = _weekday_sessions(2021)
    calendar_path = root / "calendar-2021.json"
    calendar_path.write_text(json.dumps(_calendar_payload(sessions)), encoding="utf-8")

    equity_15min = Timeframe.from_config("15min", "equity")
    equity_4hour = Timeframe.from_config("4hour", "equity")
    crypto_1hour = Timeframe.from_config("1hour", "crypto")

    spy_path = _write_jsonl(root / "spy.jsonl", _equity_bars("SPY", equity_15min, sessions))
    qqq_path = _write_jsonl(root / "qqq.jsonl", _equity_bars("QQQ", equity_15min, sessions))
    gld_path = _write_jsonl(root / "gld.jsonl", _equity_bars("GLD", equity_4hour, sessions))
    uso_path = _write_jsonl(root / "uso.jsonl", _equity_bars("USO", equity_4hour, sessions))
    btc_path = _write_jsonl(root / "btc.jsonl", _btc_bars())

    paths = (btc_path, gld_path, qqq_path, spy_path, uso_path)
    files = (
        DatasetFileMetadata(
            source="alpaca",
            feed_or_venue="us",
            adjustment="none",
            symbol="BTC/USD",
            timeframe=crypto_1hour,
            gap_summary=_gap_records_for_range(_ANCHOR, _CREATION_BOUNDARY),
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
    manifest = build_dataset_manifest(paths, metadata)

    manifest_path = root / "dataset_manifest.json"
    manifest_path.write_text(json.dumps(manifest.model_dump(mode="json")), encoding="utf-8")
    return manifest_path


# ---------------------------------------------------------------------------
# Genuine all-five ELIGIBLE/PARK/INSUFFICIENT_EVIDENCE matrix (item 6).
# SPY/QQQ/BTC each hand-choreograph a real, hand-verified (against the real
# strategy classes -- see the module's own diagnostic notes) repeating
# signal-triggering cycle through the real admission/gateway/simulator fill
# path -- never a mocked outcome. GLD is a real, structural (not
# price-shape-dependent) monotonic-decline zero-round-trip proof: with the
# item6 policy's own tightened `trend_following` grid (`fast_ema_period=3`/
# `slow_ema_period=5`), a sustained decline keeps the fast EMA below the
# slow EMA for the entire window after a brief seeding transient, so
# `TrendFollowingStrategy` never emits a first `ENTER_LONG` at all --
# `insufficient_evidence:outer_oos_round_trip_count_below_minimum` with
# `has_sufficient_history` still `True`. USO hand-choreographs one real,
# small, non-breaching PF-losing round trip in March (`outer_oos`) plus one
# real round trip in April -- the dataset's own terminal calendar month,
# never replayed by any later fold -- whose own accelerated unrealized
# mark-to-market swing genuinely exceeds `risk.yaml`'s 10% max-drawdown
# threshold before its real trailing-stop `EXIT_LONG` closes it: a genuine
# `park:holdout_max_drawdown_pct_at_or_above_maximum_or_undefined`. April is
# deliberately the *last* month in the dataset because
# `risk.drawdown_guard`'s breach is sticky for the remainder of one
# continuous replay (no in-run recovery) -- placing the qualifying breach
# any earlier would permanently block every later scored window's own
# entries, including a real fold's own holdout month.
# ---------------------------------------------------------------------------

_ITEM6_WOBBLE = (0.2, -0.2, 0.2, -0.2, 0.2, -0.2, 0.2, -0.2)
"""A real, deterministic, zero-sum alternating wobble -- deliberately a
constant-magnitude two-value square wave (max deviation == population std
exactly, both 0.2), not the original (0.3, -0.2, 0.4, -0.4, 0.1, -0.3, 0.2,
-0.1) offsets. Diagnosed via a real `MeanReversionStrategy`/`RollingMeanStd`
trace (`TestSpyLoserCycleFixtureContract`): the original offsets' own
max-deviation-to-std ratio (0.4/~0.273 ~= 1.463) left only a ~0.01-point
empirical margin under the real `entry_threshold_sigma=1.5` predicate,
consumed entirely by ordinary rolling-window composition noise (`moving_
average_period=20` is not a multiple of the wobble's own period, so the
real windowed std drifts bar to bar even within pure wobble) -- producing
real, periodic, spurious `ENTER_LONG` signals inside plain wobble bars,
which can silently swallow a cycle's own intended dip-triggered entry
whenever a spurious trigger lands in the bars immediately before it. This
shape's own ratio (0.2/0.2 == 1.0) leaves a real, comfortable ~0.1-point
margin under 1.5-sigma regardless of window-composition noise."""


def _item6_wobble_ohlc(index: int) -> tuple[float, float, float, float]:
    close = round(100.0 + _ITEM6_WOBBLE[index % len(_ITEM6_WOBBLE)], 2)
    return (close, round(close + 1.5, 2), round(close - 1.5, 2), close)


def _item6_plain_ohlc(close: float) -> tuple[float, float, float, float]:
    close = round(close, 2)
    return (close, round(close + 1.5, 2), round(close - 1.5, 2), close)


def _spy_loser_settlement_ohlc() -> list[tuple[float, float, float, float]]:
    """The identical real deep-dip `ENTER_LONG` trigger as
    `_spy_winner_recovery_ohlc`, plus one extra, deeper dip bar (92.0) --
    the wider `entry_threshold_sigma=1.75` candidate's own deeper effective
    threshold does not always cross at the first (96.0) dip bar the way
    the shallower 1.5 candidate's does, so it only emits its own real
    `ENTER_LONG` at the second (94.0) or third (92.0) bar; the real BUY
    LIMIT order that signal places then still needs a later bar to
    actually fill before this cycle's own settlement bar arrives. Real-
    verified against every configured `_item6_validation_policy_yaml`
    `entry_threshold_sigma` value (diagnosed via a real trade dump: without
    this third bar, 1.75's later-firing entry sometimes never filled
    before the settlement bar, silently dropping the round trip instead of
    realizing it as a loss). The settlement bar itself is a
    `_qqq_park_ohlc`-style bar (real BUY LIMIT then real MARKET-replacement
    SELL, `execution.py`'s own `_reference_price`) whose own `open` sits
    below the deepest real dip fill zone while its `close` still recovers
    to the wobble baseline (still >= the rolling mean, so the real
    technical `EXIT_LONG` signal still fires normally) -- a real,
    occasional realized loss regardless of which bar the entry itself
    filled on."""
    settle_open = 91.0
    return [
        _item6_plain_ohlc(96.0),
        _item6_plain_ohlc(94.0),
        _item6_plain_ohlc(92.0),
        (
            settle_open,
            round(max(settle_open, 100.0) + 1.5, 2),
            round(min(settle_open, 100.0) - 1.5, 2),
            100.0,
        ),
    ]


def _spy_winner_recovery_ohlc() -> list[tuple[float, float, float, float]]:
    return [
        _item6_plain_ohlc(96.0),
        _item6_plain_ohlc(94.0),
        _item6_plain_ohlc(101.0),
    ]


def _spy_eligible_ohlc(n: int) -> list[tuple[float, float, float, float]]:
    """A repeating deep-dip/strong-recovery `MeanReversionStrategy` cycle:
    real-verified (real `RollingMeanStd`/`MeanReversionStrategy.on_bar`) to
    fire the identical ENTER_LONG/EXIT_LONG pair for both
    `entry_threshold_sigma` 1.5 and 1.75 (the widened adjacent grid pair
    `_item6_validation_policy_yaml` configures) -- the real
    `optimizer._is_adjacent_profitable_candidate` "one adjacent configured
    step, both profitable" profitable-neighborhood proof, not a fabricated
    flag. Every 4th repetition substitutes `_spy_loser_settlement_ohlc`'s
    own real realized loss for the otherwise-clean winning recovery: a
    strategy whose every single round trip wins produces an undefined
    `profit_factor` (`gross_loss == 0`), which `classify_strategy` treats
    identically to a below-minimum ratio -- never eligible, regardless of
    how profitable it looks. A real, occasional loss (small relative to the
    much larger winning recoveries) is required to make `profit_factor`
    genuinely *defined*, comfortably above the configured minimum, in both
    the outer-OOS and holdout windows at both required cost multipliers."""
    bars: list[tuple[float, float, float, float]] = []
    w = 0
    cycle_index = 0
    while len(bars) < n:
        for _ in range(30):
            bars.append(_item6_wobble_ohlc(w))
            w += 1
        if cycle_index % 4 == 3:
            bars.extend(_spy_loser_settlement_ohlc())
        else:
            bars.extend(_spy_winner_recovery_ohlc())
        cycle_index += 1
    return bars[:n]


class TestSpyLoserCycleFixtureContract:
    """Fast, pure, no-I/O/no-subprocess proof that `_spy_loser_settlement_
    ohlc`'s own real deep dip fires a genuine `ENTER_LONG` -- on one of its
    own three dip bars, never the settlement bar itself, so the real BUY
    LIMIT order that signal places always has at least one later dip bar to
    fill on before the settlement bar's own worse reference price arrives
    -- for every `entry_threshold_sigma` value `_item6_validation_policy_
    yaml` configures (1.5 and its adjacent 1.75). Directly instantiates the
    real `MeanReversionStrategy`/`RollingMeanStd` classes against a real
    wobble-seeded bar sequence; no backtest engine, no file I/O, no
    subprocess -- this is the fast, deterministic strategy-level guard the
    real, ~15-minute full engine proof (`TestGenuineAllFiveMatrix`) cannot
    afford to be re-run just to check."""

    @staticmethod
    def _entered_dip_bar_index(entry_threshold_sigma: float) -> int | None:
        from tradebot.core.config import MeanReversionParameters
        from tradebot.strategies.mean_reversion import MeanReversionStrategy

        timeframe = Timeframe.from_config("15min", "equity")
        strategy = MeanReversionStrategy(
            strategy_id="probe",
            symbol="SPY",
            timeframe=timeframe,
            parameters=MeanReversionParameters(
                moving_average_period=20,
                entry_threshold_sigma=entry_threshold_sigma,
                exit_target="mean",
                stop_atr_multiple=2.0,
                stop_atr_period=14,
            ),
        )
        # One real winner cycle first (real RollingMeanStd(20) cold-start,
        # then a real dip/recovery) -- exactly like every loser cycle's own
        # real predecessor in the actual tiled `_spy_eligible_ohlc` replay
        # (never the dataset's own very first cycle, whose cold, wholly
        # uncontaminated 30-bar wobble window is a distinct, separately
        # harmless case: any spurious pre-dip entry there can only ever
        # land in January, strictly before both the outer-OOS and holdout
        # windows this proof scores). Then the real loser cycle under
        # test -- the exact steady-state shape March/April's own scored
        # windows actually replay.
        warmup_ohlc = [_item6_wobble_ohlc(i) for i in range(30)] + _spy_winner_recovery_ohlc()
        loser_cycle_start = len(warmup_ohlc)
        ohlc_rows = (
            warmup_ohlc
            + [_item6_wobble_ohlc(i) for i in range(30, 60)]
            + _spy_loser_settlement_ohlc()
        )
        loser_wobble_end = loser_cycle_start + 30
        start = _ANCHOR
        entered_at: int | None = None
        for index, (open_, high, low, close) in enumerate(ohlc_rows):
            bar = Bar(
                symbol="SPY",
                timeframe=timeframe,
                start=start,
                end=start + timeframe.nominal_duration,
                open=open_,
                high=high,
                low=low,
                close=close,
                volume=1000.0,
                is_partial=False,
            )
            start = bar.end
            for signal in strategy.on_bar(bar):
                if (
                    signal.action.value == "enter_long"
                    and entered_at is None
                    and index >= loser_wobble_end
                ):
                    entered_at = index - loser_wobble_end  # index within the loser cycle itself
        return entered_at

    def test_both_configured_sigma_values_enter_on_a_dip_bar_not_the_settlement_bar(
        self,
    ) -> None:
        for entry_threshold_sigma in (1.5, 1.75):
            entered_at = self._entered_dip_bar_index(entry_threshold_sigma)
            assert entered_at is not None, (
                f"entry_threshold_sigma={entry_threshold_sigma} never entered the real "
                "loser cycle's own dip bars"
            )
            assert 0 <= entered_at < 3, (
                f"entry_threshold_sigma={entry_threshold_sigma} entered at loser-cycle bar "
                f"index {entered_at}, not one of the three real dip bars (0, 1, 2) strictly "
                "before the settlement bar (index 3) -- the real BUY LIMIT order would have "
                "no later dip bar left to fill on before the worse settlement reference price"
            )


def _qqq_park_ohlc(n: int) -> list[tuple[float, float, float, float]]:
    """A repeating `MeanReversionStrategy` cycle that is genuinely ADMITTED
    and genuinely fills (real BUY LIMIT then real MARKET-replacement SELL,
    `execution.py`'s own `_reference_price`), but whose settlement bar's
    `open` (the real market-fill reference price) is deliberately below the
    entry fill while its `close` stays at the wobble baseline -- a real
    realized loss on every repetition without ever tripping
    `risk.yaml`'s `max_drawdown_circuit_breaker_pct` (kept small enough,
    per-repetition, that the real running drawdown never reaches it), so
    real round trips exist in every window and `profit_factor` is genuinely
    0.0 (< the configured minimum) -- `park:*` reasons, never
    `insufficient_evidence`."""
    bars: list[tuple[float, float, float, float]] = []
    w = 0
    while len(bars) < n:
        for _ in range(30):
            bars.append(_item6_wobble_ohlc(w))
            w += 1
        bars.append(_item6_plain_ohlc(97.0))
        bars.append(_item6_plain_ohlc(96.5))
        bars.append(_item6_plain_ohlc(100.3))
        settle_open = 96.2
        bars.append(
            (
                settle_open,
                round(max(settle_open, 100.0) + 1.5, 2),
                round(min(settle_open, 100.0) - 1.5, 2),
                100.0,
            )
        )
    return bars[:n]


_BTC_SETTLEMENT_OPEN = 102.75
"""The real MARKET-replacement exit order's own next-bar fill reference
price (`execution.py`'s own `_reference_price`) -- diag-calibrated so the
real per-side cost delta between the required 1x and 2x scenarios (25bps
vs 50bps commission-floor-plus-spread-plus-slippage) straddles this cycle's
own tiny gross edge: 1x nets positive, 2x nets nonpositive, in both the
outer-OOS and holdout windows. Deliberately a small, separate settlement
bar (never the technical exit-signal bar's own close, which stays the
large, unambiguous ATR-trailing-stop trigger price) -- the technical
`EXIT_LONG` decision and its own real fill price are two genuinely
different things in the real engine/gateway/simulator path, exactly as
`_qqq_park_ohlc`'s own settlement bar already establishes."""


def _btc_eligible_bars() -> list[dict]:
    """A repeating, real-verified (`MomentumBreakoutStrategy.on_bar`)
    profitable momentum-breakout cycle: a breakout entry bar, a fill-dip bar
    (the real BUY LIMIT order -- crypto's `gtc`/`limit` entry terms, D1's
    `MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS` -- only ever fills once price
    actually revisits it), a profitable ramp, a reversal that trips the
    strategy's own ATR trailing-stop EXIT_LONG (the technical exit-signal
    bar, unchanged, real and large), and a dedicated settlement bar (the
    real MARKET replacement order's own next-bar fill, `HANDOFF_CONFIRMED`)
    at `_BTC_SETTLEMENT_OPEN` -- a real, small, diag-calibrated gross edge
    over the real fill-dip entry (~101.9), proven end to end through one
    real `run_backtest` call before being tiled here across the whole
    dataset."""
    timeframe = Timeframe.from_config("1hour", "crypto")

    def one_cycle() -> list[tuple[float, float, float, float, float]]:
        cycle = [(100.0, 101.0, 99.0, 100.0, 1000.0)] * 25
        cycle.append((102.0, 103.0, 101.9, 102.0, 1500.0))
        cycle.append((101.9, 102.3, 101.5, 101.9, 1000.0))
        prev_high = 103.0
        for _ in range(6):
            high = prev_high + 3.0
            low = prev_high + 0.5
            close = high - 1.0
            cycle.append((close, high, low, close, 1000.0))
            prev_high = high
        cycle.append((prev_high - 5.0, prev_high + 0.5, prev_high - 6.0, prev_high - 5.0, 1000.0))
        exit_close = prev_high - 9.0
        # The real technical exit-signal bar -- ATR-trailing-stop EXIT_LONG
        # fires here, unchanged from the original cycle.
        cycle.append((exit_close, prev_high - 4.0, prev_high - 10.0, exit_close, 1000.0))
        # The real settlement bar -- the exit order's own next-bar fill
        # reference price, genuinely distinct from the signal bar's own
        # close above.
        settle = _BTC_SETTLEMENT_OPEN
        cycle.append((settle, round(settle + 0.3, 2), round(settle - 0.3, 2), settle, 1000.0))
        return cycle

    boundaries = []
    current = _ANCHOR
    step = timedelta(hours=1)
    while current < _CREATION_BOUNDARY:
        boundaries.append((current, current + step, False))
        current += step

    cycle = one_cycle()
    rows = []
    cycle_index = 0
    for start, end, is_partial in boundaries:
        if cycle_index >= len(cycle):
            cycle_index = 0
        open_, high, low, close, volume = cycle[cycle_index]
        cycle_index += 1
        rows.append(
            {
                "symbol": "BTC/USD",
                "timeframe": timeframe.model_dump(mode="json"),
                "start": start.isoformat(),
                "end": end.isoformat(),
                "open": open_,
                "high": high,
                "low": low,
                "close": close,
                "volume": volume,
                "is_partial": is_partial,
            }
        )
    return rows


class TestBtcSettlementEconomicsContract:
    """Fast (single-symbol, single-window, no ProcessPoolExecutor/
    ValidationRunner), real (genuine `run_backtest` through the shared
    engine/risk/gateway/simulator path, never mocked) regression guard for
    `_btc_eligible_bars`'s own required economics: BTC's real
    `park:outer_oos_net_profit_2x_not_positive`/`park:holdout_net_profit_
    2x_not_positive` proof depends on the real settlement fill genuinely
    straddling the 1x/2x cost delta, not on the exact all-five matrix
    (`TestGenuineAllFiveMatrix`, ~15 minutes) ever being re-run to notice a
    regression here. Checked in the outer-OOS (March) window only -- the
    identical repeating cycle also drives the holdout (April) window (see
    `_btc_eligible_bars`'s own tiling), so this is a genuine, non-redundant,
    fast proxy for both, not a weakened substitute for the real all-five
    proof itself."""

    @staticmethod
    def _outer_window_net_profit(cost_multiplier: int, tmp_path: Path) -> float:
        import shutil

        from tradebot.backtest.config import BacktestConfig
        from tradebot.backtest.runner import run_backtest
        from tradebot.backtest.validation_costs import build_cost_scenario
        from tradebot.core.config import load_strategy_configs

        root = tmp_path / f"btc-{cost_multiplier}x"
        root.mkdir(parents=True)
        try:
            data_path = root / "btc.jsonl"
            data_path.write_text(
                "\n".join(json.dumps(row) for row in _btc_eligible_bars()) + "\n",
                encoding="utf-8",
            )

            runtime_config_dir = root / "runtime"
            (runtime_config_dir / "strategies").mkdir(parents=True)
            (runtime_config_dir / "settings.yaml").write_text(
                (DEFAULT_CONFIG_DIR / "settings.yaml").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            (runtime_config_dir / "risk.yaml").write_text(
                (DEFAULT_CONFIG_DIR / "risk.yaml").read_text(encoding="utf-8"), encoding="utf-8"
            )
            strategy_text = (
                (DEFAULT_CONFIG_DIR / "strategies" / "btc_momentum_breakout.yaml")
                .read_text(encoding="utf-8")
                .replace("enabled: false", "enabled: true")
            )
            (runtime_config_dir / "strategies" / "btc_momentum_breakout.yaml").write_text(
                strategy_text, encoding="utf-8"
            )

            strategy = load_strategy_configs(runtime_config_dir)[0]
            base_config = BacktestConfig.model_validate(
                yaml.safe_load((DEFAULT_CONFIG_DIR / "backtest.yaml").read_text(encoding="utf-8"))
            )
            scenario_config = build_cost_scenario(strategy, cost_multiplier, base_config)
            config_path = root / f"backtest_{cost_multiplier}x.yaml"
            config_path.write_text(
                yaml.safe_dump(scenario_config.model_dump(mode="json")), encoding="utf-8"
            )

            outer_score_start = _ANCHOR.replace(month=3, day=1)
            outer_score_end = _ANCHOR.replace(month=4, day=1)
            try:
                run_dir = run_backtest(
                    config_path,
                    [data_path],
                    root / "output",
                    runtime_config_dir=runtime_config_dir,
                    score_start=outer_score_start,
                    score_end=outer_score_end,
                )
            finally:
                # A real, isolated RiskContextService module-level
                # singleton -- reset here unconditionally (success or
                # failure) so a failure in this helper can never poison a
                # neighboring test's own state, matching every other real-
                # engine call site in this module's own discipline.
                RiskContextService._reset_for_testing()
            metrics = json.loads((run_dir / "metrics.json").read_text(encoding="utf-8"))
            return metrics["trades"]["net_profit"]
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def test_1x_net_profit_positive_and_2x_net_profit_nonpositive(self, tmp_path: Path) -> None:
        net_profit_1x = self._outer_window_net_profit(1, tmp_path)
        net_profit_2x = self._outer_window_net_profit(2, tmp_path)
        assert net_profit_1x > 0, f"BTC 1x outer net profit must be positive, got {net_profit_1x}"
        assert (
            net_profit_2x <= 0
        ), f"BTC required 2x outer net profit must be nonpositive, got {net_profit_2x}"


def _gld_insufficient_evidence_ohlc(n: int) -> list[tuple[float, float, float, float]]:
    """A monotonic decreasing close series (diag-verified against the real
    `TrendFollowingStrategy`/`EMA` classes at the item6 policy's own
    tightened `fast_ema_period=3`/`slow_ema_period=5`): the fast EMA stays
    at or below the slow EMA for the entire window after a brief seeding
    transient, so `close > fast_ema and close > slow_ema and fast_ema >
    slow_ema` never holds -- zero `ENTER_LONG` signals anywhere, a real
    structural (not history-length-dependent) zero-round-trip proof."""
    bars: list[tuple[float, float, float, float]] = []
    previous_close: float | None = None
    for index in range(n):
        close = round(100.0 - 0.12 * index, 2)
        open_ = previous_close if previous_close is not None else close
        pad = 0.30
        high = round(max(open_, close) + pad, 2)
        low = round(max(min(open_, close) - pad, 0.01), 2)
        bars.append((open_, high, low, close))
        previous_close = close
    return bars


def _month_groups_by_start(
    boundaries: tuple[tuple[datetime, datetime, bool], ...],
) -> list[tuple[tuple[int, int], list[tuple[datetime, datetime, bool]]]]:
    """Groups `boundaries` (already in chronological order) into
    consecutive runs sharing one `(year, month)` key -- the same grouping
    `_uso_park_drawdown_ohlc` uses to build one fresh cycle per real
    calendar month rather than one cycle tiled across the whole dataset."""
    groups: list[tuple[tuple[int, int], list[tuple[datetime, datetime, bool]]]] = []
    current_key: tuple[int, int] | None = None
    current: list[tuple[datetime, datetime, bool]] = []
    for start, end, is_partial in boundaries:
        key = (start.year, start.month)
        if key != current_key:
            if current:
                groups.append((current_key, current))  # type: ignore[arg-type]
            current_key = key
            current = []
        current.append((start, end, is_partial))
    if current:
        groups.append((current_key, current))  # type: ignore[arg-type]
    return groups


def _uso_month_series(
    month_open: float, steps: list[float]
) -> tuple[list[tuple[float, float, float, float]], float]:
    """Chains `steps` (one per-bar close delta) from `month_open`, padding
    each bar's own high/low around its own open/close -- returns the
    month's own OHLC rows plus its own ending close, so the caller can
    carry that ending close forward as the next month's own starting
    close."""
    close = month_open
    bars: list[tuple[float, float, float, float]] = []
    for step in steps:
        open_ = close
        close = round(close + step, 2)
        pad = 0.30
        high = round(max(open_, close) + pad, 2)
        low = round(max(min(open_, close) - pad, 0.01), 2)
        bars.append((open_, high, low, close))
    return bars, close


def _uso_flat_month(
    month_open: float, month_len: int
) -> tuple[list[tuple[float, float, float, float]], float]:
    """A perfectly flat month: fast EMA == slow EMA once seeded, so
    `fast_ema > slow_ema` never holds -- zero `ENTER_LONG` signals, and
    (crucially) zero mark-to-market equity swing, so January/February can
    never themselves approach `risk.yaml`'s max-drawdown circuit breaker."""
    return _uso_month_series(month_open, [0.0] * month_len)


def _uso_safe_march_ohlc(
    month_open: float, month_len: int
) -> tuple[list[tuple[float, float, float, float]], float]:
    """One real, small, `TrendFollowingStrategy`-triggering round trip
    (diag-calibrated: gentle consolidation, a gentle ramp that fires a real
    `ENTER_LONG`, then a real crash that fires the trailing-stop
    `EXIT_LONG`) -- proven to stay well under `risk.yaml`'s own 10%
    max-drawdown circuit breaker, so `outer_oos`'s own real PF-losing round
    trip can never itself block a later scored window's entries."""
    consolidate, ramp_bars, ramp_step, crash_bars, crash_step = 6, 6, 3.0, 2, 20.0
    fixed = consolidate + ramp_bars + crash_bars
    tail_len = max(0, month_len - fixed)
    steps = (
        [-0.05] * consolidate
        + [ramp_step] * ramp_bars
        + [-crash_step] * crash_bars
        + [-0.05] * tail_len
    )
    steps = steps[:month_len]
    while len(steps) < month_len:
        steps.append(-0.05)
    return _uso_month_series(month_open, steps)


def _uso_terminal_breach_april_ohlc(
    month_open: float, month_len: int
) -> tuple[list[tuple[float, float, float, float]], float]:
    """The dataset's own terminal calendar month (`final_holdout`'s own
    scored window, never replayed as training by any later fold): a real
    `ENTER_LONG` locked while ATR/stop-distance is still small (a gentle
    ramp), then a real accelerated ramp that raises the scored window's own
    mark-to-market equity high-water mark without changing the
    already-locked quantity, then a real crash that fires the trailing-stop
    `EXIT_LONG` far below that quantity's own original small stop distance
    -- a genuine, diag-calibrated >10% scored-window drawdown.
    `risk.drawdown_guard`'s own breach is sticky for the remainder of one
    continuous replay (no in-run recovery), so this shape is deliberately
    confined to the dataset's own last month: nothing scored ever follows
    it, so a breach here can never block a real fold's own entries."""
    consolidate, gentle_bars, gentle_step = 5, 6, 3.0
    accel_bars, accel_step = 10, 15.0
    crash_bars, crash_step = 8, 20.0
    fixed = consolidate + gentle_bars + accel_bars + crash_bars
    tail_len = max(3, month_len - fixed)
    steps = (
        [-0.05] * consolidate
        + [gentle_step] * gentle_bars
        + [accel_step] * accel_bars
        + [-crash_step] * crash_bars
        + [-0.05] * tail_len
    )
    steps = steps[:month_len]
    while len(steps) < month_len:
        steps.append(-0.05)
    return _uso_month_series(month_open, steps)


_USO_MONTH_BUILDERS = {
    1: _uso_flat_month,
    2: _uso_flat_month,
    3: _uso_safe_march_ohlc,
    4: _uso_terminal_breach_april_ohlc,
}


def _uso_park_drawdown_ohlc(n: int) -> list[tuple[float, float, float, float]]:
    """One fresh real cycle per real calendar month across the item6
    dataset's own fixed 2021-01-04..2021-05-01 window: January/February
    flat (no entry, no swing), March one small real PF-losing round trip
    (safely under the max-drawdown circuit breaker), April -- this
    dataset's own terminal month -- one real round trip whose own
    accelerated unrealized swing genuinely exceeds the 10% max-drawdown
    threshold before its own real trailing-stop exit. See
    `_uso_safe_march_ohlc`/`_uso_terminal_breach_april_ohlc` for the exact,
    diag-calibrated per-month shapes."""
    boundaries = _expected_session_bars(
        Timeframe.from_config("4hour", "equity"),
        _weekday_sessions(2021),
        start=_ANCHOR,
        cutoff=_CREATION_BOUNDARY,
    )
    month_open = 100.0
    ohlc: list[tuple[float, float, float, float]] = []
    for (_year, month), bars in _month_groups_by_start(boundaries):
        builder = _USO_MONTH_BUILDERS[month]
        month_ohlc, month_open = builder(month_open, len(bars))
        ohlc.extend(month_ohlc)
    assert len(ohlc) == n
    return ohlc


def _item6_equity_rows(symbol: str, timeframe: Timeframe, ohlc_fn) -> list[dict]:
    sessions = _weekday_sessions(2021)
    boundaries = _expected_session_bars(
        timeframe, sessions, start=_ANCHOR, cutoff=_CREATION_BOUNDARY
    )
    ohlc_bars = ohlc_fn(len(boundaries))
    rows = []
    for (start, end, is_partial), (open_, high, low, close) in zip(
        boundaries, ohlc_bars, strict=True
    ):
        rows.append(_bar_dict(symbol, timeframe, start, end, is_partial, (open_, high, low, close)))
    return rows


def _build_item6_dataset_manifest(tmp_path: Path) -> Path:
    """Same real, `verify_dataset_manifest`-passing all-five `DatasetManifest`
    shape as `_build_all_five_dataset_manifest`, with every symbol's own
    noise-only bars replaced by the real signal-triggering (or, for GLD,
    real signal-suppressing) cycles above."""
    root = tmp_path / "item6-dataset-root"
    root.mkdir()
    sessions = _weekday_sessions(2021)
    calendar_path = root / "calendar-2021.json"
    calendar_path.write_text(json.dumps(_calendar_payload(sessions)), encoding="utf-8")

    equity_15min = Timeframe.from_config("15min", "equity")
    equity_4hour = Timeframe.from_config("4hour", "equity")
    crypto_1hour = Timeframe.from_config("1hour", "crypto")

    spy_path = _write_jsonl(
        root / "spy.jsonl", _item6_equity_rows("SPY", equity_15min, _spy_eligible_ohlc)
    )
    qqq_path = _write_jsonl(
        root / "qqq.jsonl", _item6_equity_rows("QQQ", equity_15min, _qqq_park_ohlc)
    )
    gld_path = _write_jsonl(
        root / "gld.jsonl", _item6_equity_rows("GLD", equity_4hour, _gld_insufficient_evidence_ohlc)
    )
    uso_path = _write_jsonl(
        root / "uso.jsonl", _item6_equity_rows("USO", equity_4hour, _uso_park_drawdown_ohlc)
    )
    item6_btc_rows = _btc_eligible_bars()
    _apply_authorized_btc_gaps(item6_btc_rows, start=_ANCHOR, end_exclusive=_CREATION_BOUNDARY)
    btc_path = _write_jsonl(root / "btc.jsonl", item6_btc_rows)

    paths = (btc_path, gld_path, qqq_path, spy_path, uso_path)
    files = (
        DatasetFileMetadata(
            source="alpaca",
            feed_or_venue="us",
            adjustment="none",
            symbol="BTC/USD",
            timeframe=crypto_1hour,
            gap_summary=_gap_records_for_range(_ANCHOR, _CREATION_BOUNDARY),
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
    manifest = build_dataset_manifest(paths, metadata)

    manifest_path = root / "dataset_manifest.json"
    manifest_path.write_text(json.dumps(manifest.model_dump(mode="json")), encoding="utf-8")
    return manifest_path


def _item6_validation_policy_yaml(**overrides: object) -> str:
    """`_tiny_validation_policy_yaml`'s own lean 1/1/1-month shape, at the
    committed policy's own real `required_cost_multipliers=[1, 2]`/
    `diagnostic_cost_multipliers=[3]` (never weakened to a single required
    multiplier -- BTC's own 2x-cost PARK proof needs 2 to be genuinely
    gating), with `mean_reversion.entry_threshold_sigma` widened to exactly
    two adjacent configured values (1.5, 1.75) -- the real `optimizer.
    _is_adjacent_profitable_candidate` "one field, one adjacent step"
    profitable-neighborhood precondition needs a real second candidate to
    compare against; a collapsed single-value space can never satisfy it --
    and `trend_following` tightened to `fast_ema_period=3`/
    `slow_ema_period=5`/`atr_period=3` (diag-verified: the committed grid's
    own `fast_ema_period=50`/`slow_ema_period=200` can never seed within
    this dataset's own ~170 4-hour-equity bars, which would make GLD's own
    zero-round-trip proof history-length-dependent rather than the real,
    structural price-shape proof `_gld_insufficient_evidence_ohlc` builds,
    and would give USO's own trend-following cycles no real chance to
    signal at all)."""
    payload = yaml.safe_load(_tiny_validation_policy_yaml())
    payload["parameter_spaces"]["mean_reversion"]["entry_threshold_sigma"] = ["1.5", "1.75"]
    payload["parameter_spaces"]["trend_following"] = {
        "fast_ema_period": [3],
        "slow_ema_period": [5],
        "atr_trail_multiple": ["3.0"],
        "atr_period": [3],
    }
    payload.update(overrides)
    return yaml.safe_dump(payload)


_PROTECTED_RUN_STAGES = ("outer_oos", "final_holdout")


def _authenticated_selected_finalist_candidate_hashes(
    selection_trace_entries: Iterable[Mapping[str, object]],
) -> dict[str, str]:
    """The exact `selected_finalist_candidate_hash` `write_phase9_reports`
    itself authenticated for each strategy in `selection_trace.jsonl` --
    never a caller-recomputed value. Refuses a duplicate strategy entry,
    matching `_authenticate_selection_trace`'s own uniqueness invariant, so
    a forged second entry for an already-seen strategy can never silently
    override (or be silently shadowed by) the first."""
    hashes: dict[str, str] = {}
    for entry in selection_trace_entries:
        strategy_name = entry["strategy_name"]
        if strategy_name in hashes:
            raise ValueError(f"duplicate strategy in selection_trace: {strategy_name!r}")
        hashes[strategy_name] = entry["selected_finalist_candidate_hash"]
    return hashes


def _outer_fold_candidate_hashes_by_fold_sha256(
    *,
    strategy_name: str,
    outer_folds: Sequence[Mapping[str, object]],
    receipts: Sequence[Mapping[str, object]],
) -> dict[str, str]:
    """Maps each of `strategy_name`'s own real outer-OOS `fold_sha256`
    values (found in `receipts`) to that exact fold's own authenticated
    trace winner (`selection_trace.jsonl`'s own per-fold
    `selected_candidate_hash`) -- never the overall finalist, and never a
    second, independently-recomputed fold plan. `outer_folds` (this
    strategy's own `selection_trace.jsonl` entry's `outer_folds`, already
    validated unique/sorted by `fold_index` -- `StrategySelectionTrace`'s
    own invariant) is aligned to the real `fold_sha256` values by
    chronological order: outer folds are walk-forward and strictly
    expanding in time (Phase 9 design), so the `fold_sha256` whose own
    receipts carry the earliest real `score_start` is `fold_index` 0, the
    next-earliest is `fold_index` 1, and so on."""
    earliest_score_start_by_fold: dict[str, str] = {}
    for receipt in receipts:
        run_key = receipt["run_key"]
        if run_key["strategy_name"] != strategy_name or run_key["run_stage"] != "outer_oos":
            continue
        fold_sha256 = run_key["fold_sha256"]
        score_start = run_key["score_start"]
        if (
            fold_sha256 not in earliest_score_start_by_fold
            or score_start < earliest_score_start_by_fold[fold_sha256]
        ):
            earliest_score_start_by_fold[fold_sha256] = score_start
    ordered_fold_shas = sorted(
        earliest_score_start_by_fold, key=lambda sha: earliest_score_start_by_fold[sha]
    )
    ordered_outer_folds = sorted(outer_folds, key=lambda fold: fold["fold_index"])
    if len(ordered_fold_shas) != len(ordered_outer_folds):
        raise ValueError(
            f"strategy {strategy_name!r}: found {len(ordered_fold_shas)} distinct outer-OOS "
            f"fold_sha256 values in receipts but selection_trace carries "
            f"{len(ordered_outer_folds)} outer_folds entries"
        )
    return {
        fold_sha256: fold["selected_candidate_hash"]
        for fold_sha256, fold in zip(ordered_fold_shas, ordered_outer_folds, strict=True)
    }


def _protected_required_slots_have_nonvacuous_round_trips(
    *,
    strategy_name: str,
    outer_fold_candidate_hashes: Mapping[str, str],
    holdout_candidate_hash: str,
    receipts: Sequence[Mapping[str, object]],
    required_cost_multipliers: Sequence[int],
    has_nonempty_round_trip_artifacts: Callable[[Mapping[str, object]], bool],
) -> bool:
    """True exactly when, for `strategy_name`, every protected slot is
    backed by a receipt genuinely bound to *that exact slot's own*
    authenticated candidate, whose own `run_dir` carries real non-empty
    round-trip evidence (`has_nonempty_round_trip_artifacts`).

    A protected slot is either:
    - `(fold_sha256, cost_multiplier)` for each `fold_sha256` in
      `outer_fold_candidate_hashes` (one required entry per real outer
      fold -- never merely one entry per `(stage, cost_multiplier)`
      collapsed across every fold, which would let one fold's own full
      coverage vacuously mask a *different* fold's own entirely-missing
      coverage) x `cost_multiplier` in `required_cost_multipliers`, whose
      `run_stage == "outer_oos"` receipt must carry *that exact fold's
      own* authenticated trace winner (`outer_fold_candidate_hashes[
      fold_sha256]`, from `selection_trace.jsonl`'s own per-fold
      `selected_candidate_hash` -- never the overall finalist, and never a
      caller-supplied or independently re-derived value); or
    - `cost_multiplier` in `required_cost_multipliers` for the single
      `run_stage == "final_holdout"` slot, whose receipt must carry
      `holdout_candidate_hash` (`selection_trace.jsonl`'s own
      `selected_finalist_candidate_hash` -- the frozen fold's own winner,
      by `StrategySelectionTrace`'s own invariant).

    A receipt for a different strategy, a `"training"`/`"inner_validation"`
    run_stage, a non-required (diagnostic) cost multiplier, an unknown
    fold_sha256, or a candidate that does not match that exact slot's own
    authenticated candidate is structurally invisible to the slot-matching
    loop below -- it can never contribute toward satisfying a required
    slot, so it can never vacuously authenticate this strategy's own
    evidence."""
    required_outer_slots = {
        (fold_sha256, multiplier)
        for fold_sha256 in outer_fold_candidate_hashes
        for multiplier in required_cost_multipliers
    }
    required_holdout_slots = set(required_cost_multipliers)
    satisfied_outer_slots: set[tuple[str, int]] = set()
    satisfied_holdout_slots: set[int] = set()
    for receipt in receipts:
        run_key = receipt["run_key"]
        if run_key["strategy_name"] != strategy_name:
            continue
        if run_key["cost_multiplier"] not in required_cost_multipliers:
            continue
        if not has_nonempty_round_trip_artifacts(receipt):
            continue
        if run_key["run_stage"] == "outer_oos":
            fold_sha256 = run_key["fold_sha256"]
            expected_candidate_hash = outer_fold_candidate_hashes.get(fold_sha256)
            if (
                expected_candidate_hash is None
                or run_key["candidate_hash"] != expected_candidate_hash
            ):
                continue
            satisfied_outer_slots.add((fold_sha256, run_key["cost_multiplier"]))
        elif run_key["run_stage"] == "final_holdout":
            if run_key["candidate_hash"] != holdout_candidate_hash:
                continue
            satisfied_holdout_slots.add(run_key["cost_multiplier"])
    return (
        satisfied_outer_slots == required_outer_slots
        and satisfied_holdout_slots == required_holdout_slots
    )


_ELIGIBLE_OR_PARK_CLASSIFICATIONS = frozenset(
    {
        StrategyTechnicalClassification.ELIGIBLE_FOR_GATE_A_REVIEW.value,
        StrategyTechnicalClassification.PARK.value,
    }
)


def _eligible_or_park_strategy_names(classifications: Mapping[str, str]) -> set[str]:
    """The exact subset of `classifications` (a `strategy_name ->
    classification` mapping, e.g. read verbatim from each strategy's own
    `verdicts/<name>.json`) whose own classification is
    `eligible_for_gate_a_review` or `park` -- exactly the two
    classifications the Phase 9 non-vacuous protected-round-trip contract
    applies to. An `insufficient_evidence` strategy is never included: by
    construction (`classify_strategy`'s own `selected_candidate=None` for
    that classification) it has no selected finalist candidate and
    therefore no real protected round-trip evidence to authenticate,
    never merely omitted here by convention. Deriving this set directly
    from the real, already-authenticated `classifications` mapping --
    rather than a second, independently-hardcoded strategy-name literal
    that could silently drift out of step with it -- is what
    `test_real_engine_produces_eligible_park_and_insufficient_evidence`
    itself relies on below."""
    return {
        strategy_name
        for strategy_name, classification in classifications.items()
        if classification in _ELIGIBLE_OR_PARK_CLASSIFICATIONS
    }


class TestEligibleOrParkStrategyNames:
    """Fast, pure (no real engine, no filesystem I/O) structural proof of
    `_eligible_or_park_strategy_names`'s own exact membership contract --
    the building block `test_real_engine_produces_eligible_park_and_
    insufficient_evidence` uses to bind its non-vacuous protected-round-
    trip check to exactly the strategies that classification actually
    produced, never a second hardcoded restatement of it."""

    def test_includes_eligible_and_park_excludes_insufficient_evidence(self) -> None:
        classifications = {
            "spy_mean_reversion": "eligible_for_gate_a_review",
            "qqq_mean_reversion": "park",
            "btc_momentum_breakout": "park",
            "gld_trend_following": "insufficient_evidence",
            "uso_trend_following": "park",
        }
        assert _eligible_or_park_strategy_names(classifications) == {
            "spy_mean_reversion",
            "qqq_mean_reversion",
            "btc_momentum_breakout",
            "uso_trend_following",
        }

    def test_empty_mapping_returns_empty_set(self) -> None:
        assert _eligible_or_park_strategy_names({}) == set()

    def test_all_insufficient_evidence_returns_empty_set(self) -> None:
        classifications = {
            "gld_trend_following": "insufficient_evidence",
            "spy_mean_reversion": "insufficient_evidence",
        }
        assert _eligible_or_park_strategy_names(classifications) == set()

    def test_all_eligible_or_park_returns_every_strategy(self) -> None:
        classifications = {
            "spy_mean_reversion": "eligible_for_gate_a_review",
            "qqq_mean_reversion": "park",
        }
        assert _eligible_or_park_strategy_names(classifications) == {
            "spy_mean_reversion",
            "qqq_mean_reversion",
        }


class TestGenuineAllFiveMatrix:
    """Item 6: the genuine all-five real-subprocess proof. No mock of
    `_run_batch`, report authentication, artifact reader, subprocess, risk,
    gateway, or simulator -- every classification below is the real
    `classify_strategy` verdict over real `ValidationRunner`-driven
    `scripts/run_backtest.py` subprocess artifacts."""

    def test_real_engine_produces_eligible_park_and_insufficient_evidence(
        self, tmp_path: Path
    ) -> None:
        manifest_path = _build_item6_dataset_manifest(tmp_path)
        validation_config_path = tmp_path / "validation.yaml"
        validation_config_path.write_text(
            _item6_validation_policy_yaml(worker_count=5), encoding="utf-8"
        )
        output_dir = tmp_path / "evidence-item6"

        run_validation(
            validation_config_path=validation_config_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=_item6_runtime_config_dir(tmp_path),
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=output_dir,
        )

        expected = {
            "btc_momentum_breakout",
            "gld_trend_following",
            "qqq_mean_reversion",
            "spy_mean_reversion",
            "uso_trend_following",
        }
        verdict_payloads = {
            path.stem: json.loads(path.read_text(encoding="utf-8"))
            for path in (output_dir / "verdicts").glob("*.json")
        }
        assert set(verdict_payloads) == expected

        classifications = {
            name: payload["classification"] for name, payload in verdict_payloads.items()
        }
        assert classifications == {
            "spy_mean_reversion": "eligible_for_gate_a_review",
            "qqq_mean_reversion": "park",
            "btc_momentum_breakout": "park",
            "gld_trend_following": "insufficient_evidence",
            "uso_trend_following": "park",
        }

        # Every reason tuple below is the *complete* real `classify_strategy`
        # reason set (`tuple(sorted(set(...)))`) -- rejecting every
        # unrelated extra, never a loose membership/absence check. QQQ,
        # BTC, GLD, and USO's own exact tuples were derived from real,
        # non-mocked bounded single-symbol replays of this exact
        # fixture/policy combination (AGENTS.md CONTEXT_PACKET_MODE: "You
        # may run bounded single-symbol ... diagnostic helpers to derive
        # exact reason tuples, but not the all-five full node") -- each
        # strategy here trades one independent symbol through its own
        # isolated runtime-config YAML and dataset slice, so a
        # single-symbol replay of this identical fixture/policy is a
        # genuine, deterministic reproduction of that same strategy's own
        # real-engine outcome inside the real all-five run, not an
        # approximation. BTC's own replayed economics (outer_oos 1x net
        # +1184.38782940/2x net -1355.93954000, holdout 1x net
        # +1140.76428004/2x net -1273.84535285) are byte-identical to this
        # module's own already-independently-verified BTC settlement
        # economics (see `TestBtcSettlementEconomicsContract`).
        spy_verdict = verdict_payloads["spy_mean_reversion"]
        assert spy_verdict["reasons"] == ["eligible:all_technical_predicates_satisfied"]
        assert spy_verdict["selected_candidate"] is not None

        # QQQ: PARK for profit-factor failure (the manifest's own required
        # predicate), alongside every other real predicate this losing
        # aggregate and single-value-grid-relative-to-its-own-committed-
        # baseline mean_reversion neighborhood also fails.
        qqq_verdict = verdict_payloads["qqq_mean_reversion"]
        assert qqq_verdict["reasons"] == [
            "park:holdout_net_profit_1x_not_positive",
            "park:holdout_net_profit_2x_not_positive",
            "park:holdout_profit_factor_1x_below_minimum_or_undefined",
            "park:holdout_profit_factor_2x_below_minimum_or_undefined",
            "park:outer_oos_net_profit_1x_not_positive",
            "park:outer_oos_net_profit_2x_not_positive",
            "park:outer_oos_profit_factor_1x_below_minimum_or_undefined",
            "park:outer_oos_profit_factor_2x_below_minimum_or_undefined",
            "park:parameter_neighborhood_not_profitable_or_isolated",
        ]
        assert qqq_verdict["selected_candidate"] is not None

        # BTC: PARK specifically at the required 2x cost multiplier, with
        # its 1x net profit genuinely positive at both outer_oos/holdout
        # (no `..._net_profit_1x_not_positive` reason below) -- the
        # complete real reason tuple also carries the real profit-factor
        # predicates (1x is an all-winning, therefore undefined,
        # aggregate; 2x is defined but below the configured minimum) and
        # the real parameter-neighborhood predicate this exact
        # single-value momentum_breakout grid always fails (no adjacent
        # candidate exists to compare against).
        btc_verdict = verdict_payloads["btc_momentum_breakout"]
        assert btc_verdict["reasons"] == [
            "park:holdout_net_profit_2x_not_positive",
            "park:holdout_profit_factor_1x_below_minimum_or_undefined",
            "park:holdout_profit_factor_2x_below_minimum_or_undefined",
            "park:outer_oos_net_profit_2x_not_positive",
            "park:outer_oos_profit_factor_1x_below_minimum_or_undefined",
            "park:outer_oos_profit_factor_2x_below_minimum_or_undefined",
            "park:parameter_neighborhood_not_profitable_or_isolated",
        ]
        assert btc_verdict["selected_candidate"] is not None

        gld_verdict = verdict_payloads["gld_trend_following"]
        assert gld_verdict["reasons"] == [
            "insufficient_evidence:holdout_has_no_completed_round_trips",
            "insufficient_evidence:outer_oos_round_trip_count_below_minimum",
        ]
        assert gld_verdict["selected_candidate"] is None

        # USO: PARK for the terminal (April, final_holdout) window's own
        # real >10% scored drawdown -- see `_uso_terminal_breach_april_
        # ohlc`'s own docstring for why that event is confined to the
        # dataset's last calendar month -- alongside the real losing
        # outer-OOS economics and the same unconditional single-value
        # trend_following-grid parameter-neighborhood failure BTC's own
        # tuple above also carries.
        uso_verdict = verdict_payloads["uso_trend_following"]
        assert uso_verdict["reasons"] == [
            "park:holdout_max_drawdown_pct_at_or_above_maximum_or_undefined",
            "park:holdout_profit_factor_1x_below_minimum_or_undefined",
            "park:holdout_profit_factor_2x_below_minimum_or_undefined",
            "park:outer_oos_net_profit_1x_not_positive",
            "park:outer_oos_net_profit_2x_not_positive",
            "park:outer_oos_profit_factor_1x_below_minimum_or_undefined",
            "park:outer_oos_profit_factor_2x_below_minimum_or_undefined",
            "park:parameter_neighborhood_not_profitable_or_isolated",
        ]
        assert uso_verdict["selected_candidate"] is not None

        # Non-vacuous real evidence, Phase 9 Packet B remediation: every
        # protected outer_oos/final_holdout slot at every configured
        # required cost multiplier must be backed by real, non-empty
        # per-run artifacts bound to *this strategy's own authenticated
        # selected finalist candidate* (`selection_trace.jsonl`'s own
        # `selected_finalist_candidate_hash`) -- never merely any
        # same-strategy receipt, which could otherwise vacuously include a
        # training/inner-validation replay, a losing non-finalist
        # candidate, or a diagnostic-cost-multiplier run.
        # `_protected_required_slots_have_nonvacuous_round_trips` (see its
        # own docstring, and `TestProtectedNonVacuousRoundTripBinding`'s
        # own fast/pure adversarial proof below) is what enforces this. GLD
        # is deliberately absent from `traded_strategy_names`: its own
        # real, structural zero-round-trip proof means it has no
        # round-trip artifacts to find.
        policy_payload = yaml.safe_load(validation_config_path.read_text(encoding="utf-8"))
        required_cost_multipliers = tuple(
            int(multiplier) for multiplier in policy_payload["required_cost_multipliers"]
        )

        selection_trace_entries = [
            json.loads(line)
            for line in (output_dir / "selection_trace.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
        ]
        selected_finalist_by_strategy = _authenticated_selected_finalist_candidate_hashes(
            selection_trace_entries
        )
        selection_trace_by_strategy = {
            entry["strategy_name"]: entry for entry in selection_trace_entries
        }

        receipt_lines = (output_dir / "run_receipts.jsonl").read_text(encoding="utf-8").splitlines()
        assert len(receipt_lines) > 0
        receipts = [json.loads(line) for line in receipt_lines]

        def _has_nonempty_round_trip_artifacts(receipt: Mapping[str, object]) -> bool:
            run_dir = output_dir / "runs-store" / receipt["run_dir"]
            trades_path = run_dir / "round_trip_trades.jsonl"
            execution_path = run_dir / "execution_results.jsonl"
            return bool(
                trades_path.is_file()
                and trades_path.read_text(encoding="utf-8").strip()
                and execution_path.is_file()
                and execution_path.read_text(encoding="utf-8").strip()
            )

        # Derived from the real, already-authenticated `classifications`
        # mapping above -- never a second, independently-hardcoded
        # strategy-name literal that could silently drift out of step with
        # it -- then still pinned to the exact known-good matrix
        # (`TestEligibleOrParkStrategyNames` proves the helper's own
        # membership contract in isolation).
        traded_strategy_names = _eligible_or_park_strategy_names(classifications)
        assert traded_strategy_names == {
            "spy_mean_reversion",
            "qqq_mean_reversion",
            "btc_momentum_breakout",
            "uso_trend_following",
        }
        authenticated_nonvacuous = {
            strategy_name
            for strategy_name in traded_strategy_names
            if _protected_required_slots_have_nonvacuous_round_trips(
                strategy_name=strategy_name,
                outer_fold_candidate_hashes=_outer_fold_candidate_hashes_by_fold_sha256(
                    strategy_name=strategy_name,
                    outer_folds=selection_trace_by_strategy[strategy_name]["outer_folds"],
                    receipts=receipts,
                ),
                holdout_candidate_hash=selected_finalist_by_strategy[strategy_name],
                receipts=receipts,
                required_cost_multipliers=required_cost_multipliers,
                has_nonempty_round_trip_artifacts=_has_nonempty_round_trip_artifacts,
            )
        }
        assert authenticated_nonvacuous == traded_strategy_names


def _tiny_validation_policy_yaml(**overrides: object) -> str:
    """The committed `config/validation.yaml` content with the
    walk-forward interval widths shrunk (1/1/1 month) to fit this test's
    small synthetic history, and every strategy's own parameter space
    collapsed to exactly its own committed baseline value -- `build_one_
    factor_candidates`/`select_interaction_candidates` then always produce
    exactly one candidate per strategy, keeping this module's own genuine
    real-engine/subprocess proofs tractable without weakening which real
    path they exercise. The required `2021-01-04T00:00:00Z` canonical
    anchor is unchanged. `**overrides` are applied last, directly onto the
    top-level payload (e.g. `worker_count=2`)."""
    payload = yaml.safe_load((DEFAULT_CONFIG_DIR / "validation.yaml").read_text(encoding="utf-8"))
    payload["minimum_training_months"] = 1
    payload["fold_months"] = 1
    payload["final_holdout_months"] = 1
    payload["minimum_oos_round_trips"] = 1
    spaces = payload["parameter_spaces"]
    spaces["mean_reversion"] = {
        "moving_average_period": [20],
        "entry_threshold_sigma": ["1.5"],
        "stop_atr_multiple": ["2.0"],
        "stop_atr_period": [14],
        "exit_target": "mean",
    }
    spaces["momentum_breakout"] = {
        "breakout_period": [20],
        "volume_multiple": ["1.5"],
        "volume_period": [20],
        "atr_trail_multiple": ["2.0"],
        "atr_period": [14],
    }
    spaces["trend_following"] = {
        "fast_ema_period": [50],
        "slow_ema_period": [200],
        "atr_trail_multiple": ["3.0"],
        "atr_period": [14],
    }
    payload.update(overrides)
    return yaml.safe_dump(payload)


def _spy_only_runtime_config_dir(tmp_path: Path) -> Path:
    config_dir = tmp_path / "runtime-config"
    (config_dir / "strategies").mkdir(parents=True)
    (config_dir / "settings.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "settings.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    (config_dir / "risk.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "risk.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    (config_dir / "strategies" / "spy_mean_reversion.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "strategies" / "spy_mean_reversion.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    return config_dir


def _item6_runtime_config_dir(tmp_path: Path) -> Path:
    """A real committed-defaults copy of every strategy YAML (same shape as
    `_spy_only_runtime_config_dir`, generalized to all five), except GLD/
    USO's own trend_following baseline is overridden -- in this test-only
    runtime copy alone, never the committed `config/strategies/*.yaml`
    files themselves (CLAUDE.md: "test-only runtime copies may vary
    candidate parameters without changing production defaults") -- to
    fast_ema_period=3/slow_ema_period=5/atr_trail_multiple=3.0/
    atr_period=3, matching `_item6_validation_policy_yaml`'s own
    tightened trend_following parameter space.
    `optimizer.build_one_factor_candidates` builds every one-factor
    candidate from *this* runtime strategy's own committed parameters as
    the held-at-baseline value for every field not being varied -- never
    from the validation policy's own parameter_spaces directly. Without
    this override, GLD/USO's own committed fast_ema_period=50/
    slow_ema_period=200 baseline would remain the evaluated baseline for
    every one-factor candidate: varying only one field at a time away from
    a 50/200 baseline can never reach a 3/5 combination (a two-field
    change), leaving `_uso_park_drawdown_ohlc`'s own real signal-triggering
    cycles structurally unreachable regardless of price shape, and
    incidentally making `_gld_insufficient_evidence_ohlc`'s own zero-trade
    proof accidentally history-length-dependent (never seeding a 200-period
    EMA) rather than the genuine price-shape proof its own docstring
    claims."""
    config_dir = tmp_path / "runtime-config-item6"
    strategies_dir = config_dir / "strategies"
    strategies_dir.mkdir(parents=True)
    for name in ("settings.yaml", "risk.yaml"):
        (config_dir / name).write_text(
            (DEFAULT_CONFIG_DIR / name).read_text(encoding="utf-8"), encoding="utf-8"
        )
    trend_following_overrides = {
        "fast_ema_period": 3,
        "slow_ema_period": 5,
        "atr_trail_multiple": 3.0,
        "atr_period": 3,
    }
    for source in sorted((DEFAULT_CONFIG_DIR / "strategies").glob("*.yaml")):
        strategy_yaml = yaml.safe_load(source.read_text(encoding="utf-8"))
        if strategy_yaml.get("strategy_type") == "trend_following":
            strategy_yaml["parameters"].update(trend_following_overrides)
        (strategies_dir / source.name).write_text(yaml.safe_dump(strategy_yaml), encoding="utf-8")
    return config_dir


_ADVERSARIAL_STRATEGY = "spy_mean_reversion"
_ADVERSARIAL_FINALIST_CANDIDATE = "f" * 64
_ADVERSARIAL_OTHER_CANDIDATE = "a" * 64
_ADVERSARIAL_REQUIRED_COST_MULTIPLIERS = (1, 2)
_ADVERSARIAL_FOLD = "0" * 64
_ADVERSARIAL_FOLD_0 = "0" * 64
_ADVERSARIAL_FOLD_1 = "1" * 64
_ADVERSARIAL_FOLD_0_CANDIDATE = "c" * 64
_ADVERSARIAL_FOLD_1_CANDIDATE = "d" * 64


def _adversarial_receipt(
    *,
    run_stage: str,
    cost_multiplier: int,
    strategy_name: str = _ADVERSARIAL_STRATEGY,
    candidate_hash: str = _ADVERSARIAL_FINALIST_CANDIDATE,
    fold_sha256: str = _ADVERSARIAL_FOLD,
) -> dict[str, object]:
    return {
        "run_key": {
            "strategy_name": strategy_name,
            "run_stage": run_stage,
            "cost_multiplier": cost_multiplier,
            "candidate_hash": candidate_hash,
            "fold_sha256": fold_sha256,
        },
        "run_dir": (
            f"runs/{strategy_name}-{run_stage}-{cost_multiplier}-{candidate_hash[:8]}-"
            f"{fold_sha256[:8]}"
        ),
    }


def _adversarial_full_protected_coverage(
    *, outer_fold_shas: Sequence[str] = (_ADVERSARIAL_FOLD,)
) -> list[dict[str, object]]:
    receipts = [
        _adversarial_receipt(run_stage="final_holdout", cost_multiplier=multiplier)
        for multiplier in _ADVERSARIAL_REQUIRED_COST_MULTIPLIERS
    ]
    receipts.extend(
        _adversarial_receipt(
            run_stage="outer_oos", cost_multiplier=multiplier, fold_sha256=fold_sha256
        )
        for fold_sha256 in outer_fold_shas
        for multiplier in _ADVERSARIAL_REQUIRED_COST_MULTIPLIERS
    )
    return receipts


class TestProtectedNonVacuousRoundTripBinding:
    """Item 6 non-vacuity binding, Phase 9 Packet B remediation: fast, pure
    (no real engine, no subprocess, no filesystem I/O) adversarial proof
    that `_protected_required_slots_have_nonvacuous_round_trips` can only
    be satisfied by receipts genuinely bound to *this* strategy's own
    authenticated selected finalist candidate, in a protected
    (`outer_oos`/`final_holdout`) run_stage, at *every* configured required
    cost multiplier, with real non-empty round-trip artifacts -- never by a
    training/inner-validation receipt, a wrong (non-finalist) candidate, a
    wrong strategy, a diagnostic-cost-multiplier receipt, partial coverage
    missing one required slot, or an artifact-free receipt."""

    def test_full_protected_coverage_with_real_artifacts_is_authenticated(self) -> None:
        assert _protected_required_slots_have_nonvacuous_round_trips(
            strategy_name=_ADVERSARIAL_STRATEGY,
            outer_fold_candidate_hashes={_ADVERSARIAL_FOLD: _ADVERSARIAL_FINALIST_CANDIDATE},
            holdout_candidate_hash=_ADVERSARIAL_FINALIST_CANDIDATE,
            receipts=_adversarial_full_protected_coverage(),
            required_cost_multipliers=_ADVERSARIAL_REQUIRED_COST_MULTIPLIERS,
            has_nonempty_round_trip_artifacts=lambda _receipt: True,
        )

    def test_training_and_inner_validation_receipts_never_satisfy(self) -> None:
        receipts = [
            _adversarial_receipt(run_stage="training", cost_multiplier=1),
            _adversarial_receipt(run_stage="inner_validation", cost_multiplier=1),
            _adversarial_receipt(run_stage="inner_validation", cost_multiplier=2),
        ]
        assert not _protected_required_slots_have_nonvacuous_round_trips(
            strategy_name=_ADVERSARIAL_STRATEGY,
            outer_fold_candidate_hashes={_ADVERSARIAL_FOLD: _ADVERSARIAL_FINALIST_CANDIDATE},
            holdout_candidate_hash=_ADVERSARIAL_FINALIST_CANDIDATE,
            receipts=receipts,
            required_cost_multipliers=_ADVERSARIAL_REQUIRED_COST_MULTIPLIERS,
            has_nonempty_round_trip_artifacts=lambda _receipt: True,
        )

    def test_wrong_candidate_hash_never_satisfies(self) -> None:
        receipts = [
            _adversarial_receipt(
                run_stage=stage,
                cost_multiplier=multiplier,
                candidate_hash=_ADVERSARIAL_OTHER_CANDIDATE,
            )
            for stage in _PROTECTED_RUN_STAGES
            for multiplier in _ADVERSARIAL_REQUIRED_COST_MULTIPLIERS
        ]
        assert not _protected_required_slots_have_nonvacuous_round_trips(
            strategy_name=_ADVERSARIAL_STRATEGY,
            outer_fold_candidate_hashes={_ADVERSARIAL_FOLD: _ADVERSARIAL_FINALIST_CANDIDATE},
            holdout_candidate_hash=_ADVERSARIAL_FINALIST_CANDIDATE,
            receipts=receipts,
            required_cost_multipliers=_ADVERSARIAL_REQUIRED_COST_MULTIPLIERS,
            has_nonempty_round_trip_artifacts=lambda _receipt: True,
        )

    def test_diagnostic_cost_multiplier_never_satisfies(self) -> None:
        receipts = [
            _adversarial_receipt(run_stage=stage, cost_multiplier=3)
            for stage in _PROTECTED_RUN_STAGES
        ]
        assert not _protected_required_slots_have_nonvacuous_round_trips(
            strategy_name=_ADVERSARIAL_STRATEGY,
            outer_fold_candidate_hashes={_ADVERSARIAL_FOLD: _ADVERSARIAL_FINALIST_CANDIDATE},
            holdout_candidate_hash=_ADVERSARIAL_FINALIST_CANDIDATE,
            receipts=receipts,
            required_cost_multipliers=_ADVERSARIAL_REQUIRED_COST_MULTIPLIERS,
            has_nonempty_round_trip_artifacts=lambda _receipt: True,
        )

    def test_partial_coverage_missing_one_required_slot_never_satisfies(self) -> None:
        receipts = [
            _adversarial_receipt(run_stage="outer_oos", cost_multiplier=1),
            _adversarial_receipt(run_stage="outer_oos", cost_multiplier=2),
            _adversarial_receipt(run_stage="final_holdout", cost_multiplier=1),
            # final_holdout x cost_multiplier=2 deliberately missing.
        ]
        assert not _protected_required_slots_have_nonvacuous_round_trips(
            strategy_name=_ADVERSARIAL_STRATEGY,
            outer_fold_candidate_hashes={_ADVERSARIAL_FOLD: _ADVERSARIAL_FINALIST_CANDIDATE},
            holdout_candidate_hash=_ADVERSARIAL_FINALIST_CANDIDATE,
            receipts=receipts,
            required_cost_multipliers=_ADVERSARIAL_REQUIRED_COST_MULTIPLIERS,
            has_nonempty_round_trip_artifacts=lambda _receipt: True,
        )

    def test_empty_round_trip_artifacts_never_satisfy(self) -> None:
        assert not _protected_required_slots_have_nonvacuous_round_trips(
            strategy_name=_ADVERSARIAL_STRATEGY,
            outer_fold_candidate_hashes={_ADVERSARIAL_FOLD: _ADVERSARIAL_FINALIST_CANDIDATE},
            holdout_candidate_hash=_ADVERSARIAL_FINALIST_CANDIDATE,
            receipts=_adversarial_full_protected_coverage(),
            required_cost_multipliers=_ADVERSARIAL_REQUIRED_COST_MULTIPLIERS,
            has_nonempty_round_trip_artifacts=lambda _receipt: False,
        )

    def test_receipts_for_a_different_strategy_never_satisfy(self) -> None:
        receipts = [
            _adversarial_receipt(
                run_stage=stage, cost_multiplier=multiplier, strategy_name="qqq_mean_reversion"
            )
            for stage in _PROTECTED_RUN_STAGES
            for multiplier in _ADVERSARIAL_REQUIRED_COST_MULTIPLIERS
        ]
        assert not _protected_required_slots_have_nonvacuous_round_trips(
            strategy_name=_ADVERSARIAL_STRATEGY,
            outer_fold_candidate_hashes={_ADVERSARIAL_FOLD: _ADVERSARIAL_FINALIST_CANDIDATE},
            holdout_candidate_hash=_ADVERSARIAL_FINALIST_CANDIDATE,
            receipts=receipts,
            required_cost_multipliers=_ADVERSARIAL_REQUIRED_COST_MULTIPLIERS,
            has_nonempty_round_trip_artifacts=lambda _receipt: True,
        )

    def test_one_empty_outer_fold_never_satisfies_even_with_another_folds_full_coverage(
        self,
    ) -> None:
        """Item 1 remediation regression: a helper that only keyed satisfied
        slots by `(run_stage, cost_multiplier)` -- ignoring fold identity --
        would let fold 1's own full two-cost outer-OOS coverage vacuously
        stand in for fold 0's own entirely-missing coverage, since both
        folds' own receipts collapse onto the identical `(outer_oos, 1)`/
        `(outer_oos, 2)` keys. Binding each outer fold's own exact
        `(fold_sha256, cost_multiplier)` slot -- fold 0 has zero receipts,
        fold 1 has both required costs, holdout has both required costs --
        must still require False."""
        receipts = [
            _adversarial_receipt(
                run_stage="outer_oos",
                cost_multiplier=multiplier,
                candidate_hash=_ADVERSARIAL_FOLD_1_CANDIDATE,
                fold_sha256=_ADVERSARIAL_FOLD_1,
            )
            for multiplier in _ADVERSARIAL_REQUIRED_COST_MULTIPLIERS
        ] + [
            _adversarial_receipt(run_stage="final_holdout", cost_multiplier=multiplier)
            for multiplier in _ADVERSARIAL_REQUIRED_COST_MULTIPLIERS
        ]
        assert not _protected_required_slots_have_nonvacuous_round_trips(
            strategy_name=_ADVERSARIAL_STRATEGY,
            outer_fold_candidate_hashes={
                _ADVERSARIAL_FOLD_0: _ADVERSARIAL_FOLD_0_CANDIDATE,
                _ADVERSARIAL_FOLD_1: _ADVERSARIAL_FOLD_1_CANDIDATE,
            },
            holdout_candidate_hash=_ADVERSARIAL_FINALIST_CANDIDATE,
            receipts=receipts,
            required_cost_multipliers=_ADVERSARIAL_REQUIRED_COST_MULTIPLIERS,
            has_nonempty_round_trip_artifacts=lambda _receipt: True,
        )

    def test_multi_fold_full_coverage_with_each_folds_own_trace_winner_is_authenticated(
        self,
    ) -> None:
        """The positive counterpart of the empty-fold regression above:
        each outer fold bound to *its own* distinct trace winner, and
        holdout bound to the overall finalist, must authenticate."""
        receipts = [
            _adversarial_receipt(
                run_stage="outer_oos",
                cost_multiplier=multiplier,
                candidate_hash=candidate_hash,
                fold_sha256=fold_sha256,
            )
            for fold_sha256, candidate_hash in (
                (_ADVERSARIAL_FOLD_0, _ADVERSARIAL_FOLD_0_CANDIDATE),
                (_ADVERSARIAL_FOLD_1, _ADVERSARIAL_FOLD_1_CANDIDATE),
            )
            for multiplier in _ADVERSARIAL_REQUIRED_COST_MULTIPLIERS
        ] + [
            _adversarial_receipt(run_stage="final_holdout", cost_multiplier=multiplier)
            for multiplier in _ADVERSARIAL_REQUIRED_COST_MULTIPLIERS
        ]
        assert _protected_required_slots_have_nonvacuous_round_trips(
            strategy_name=_ADVERSARIAL_STRATEGY,
            outer_fold_candidate_hashes={
                _ADVERSARIAL_FOLD_0: _ADVERSARIAL_FOLD_0_CANDIDATE,
                _ADVERSARIAL_FOLD_1: _ADVERSARIAL_FOLD_1_CANDIDATE,
            },
            holdout_candidate_hash=_ADVERSARIAL_FINALIST_CANDIDATE,
            receipts=receipts,
            required_cost_multipliers=_ADVERSARIAL_REQUIRED_COST_MULTIPLIERS,
            has_nonempty_round_trip_artifacts=lambda _receipt: True,
        )

    def test_outer_fold_receipt_bound_to_a_different_folds_own_winner_never_satisfies(
        self,
    ) -> None:
        """Item 1 remediation regression: each outer fold must bind its own
        authenticated trace winner -- a receipt in fold 0's own slot but
        carrying fold 1's own winning candidate_hash (a real, but wrong-
        fold, finalist-adjacent candidate) must never satisfy fold 0's own
        requirement, even though fold 1's own slots are themselves
        genuinely satisfied."""
        receipts = (
            [
                _adversarial_receipt(
                    run_stage="outer_oos",
                    cost_multiplier=multiplier,
                    candidate_hash=_ADVERSARIAL_FOLD_1_CANDIDATE,  # wrong: fold 1's winner
                    fold_sha256=_ADVERSARIAL_FOLD_0,
                )
                for multiplier in _ADVERSARIAL_REQUIRED_COST_MULTIPLIERS
            ]
            + [
                _adversarial_receipt(
                    run_stage="outer_oos",
                    cost_multiplier=multiplier,
                    candidate_hash=_ADVERSARIAL_FOLD_1_CANDIDATE,
                    fold_sha256=_ADVERSARIAL_FOLD_1,
                )
                for multiplier in _ADVERSARIAL_REQUIRED_COST_MULTIPLIERS
            ]
            + [
                _adversarial_receipt(run_stage="final_holdout", cost_multiplier=multiplier)
                for multiplier in _ADVERSARIAL_REQUIRED_COST_MULTIPLIERS
            ]
        )
        assert not _protected_required_slots_have_nonvacuous_round_trips(
            strategy_name=_ADVERSARIAL_STRATEGY,
            outer_fold_candidate_hashes={
                _ADVERSARIAL_FOLD_0: _ADVERSARIAL_FOLD_0_CANDIDATE,
                _ADVERSARIAL_FOLD_1: _ADVERSARIAL_FOLD_1_CANDIDATE,
            },
            holdout_candidate_hash=_ADVERSARIAL_FINALIST_CANDIDATE,
            receipts=receipts,
            required_cost_multipliers=_ADVERSARIAL_REQUIRED_COST_MULTIPLIERS,
            has_nonempty_round_trip_artifacts=lambda _receipt: True,
        )

    def test_authenticated_selected_finalist_candidate_hashes_rejects_duplicate_strategy(
        self,
    ) -> None:
        entries = [
            {
                "strategy_name": _ADVERSARIAL_STRATEGY,
                "selected_finalist_candidate_hash": _ADVERSARIAL_FINALIST_CANDIDATE,
            },
            {
                "strategy_name": _ADVERSARIAL_STRATEGY,
                "selected_finalist_candidate_hash": _ADVERSARIAL_OTHER_CANDIDATE,
            },
        ]
        with pytest.raises(ValueError, match="duplicate strategy"):
            _authenticated_selected_finalist_candidate_hashes(entries)

    def test_authenticated_selected_finalist_candidate_hashes_returns_exact_mapping(self) -> None:
        entries = [
            {"strategy_name": "spy_mean_reversion", "selected_finalist_candidate_hash": "a" * 64},
            {"strategy_name": "qqq_mean_reversion", "selected_finalist_candidate_hash": "b" * 64},
        ]
        assert _authenticated_selected_finalist_candidate_hashes(entries) == {
            "spy_mean_reversion": "a" * 64,
            "qqq_mean_reversion": "b" * 64,
        }


class TestCliRealEndToEndRun:
    def test_full_pipeline_produces_a_technical_verdict_through_the_real_engine(
        self, tmp_path: Path
    ) -> None:
        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        validation_config_path = tmp_path / "validation.yaml"
        validation_config_path.write_text(_tiny_validation_policy_yaml(), encoding="utf-8")
        runtime_config_dir = _spy_only_runtime_config_dir(tmp_path)
        output_dir = tmp_path / "evidence"

        result_dir = run_validation(
            validation_config_path=validation_config_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=output_dir,
        )

        assert result_dir == output_dir
        verdict_path = output_dir / "verdicts" / "spy_mean_reversion.json"
        assert verdict_path.is_file()
        verdict_payload = json.loads(verdict_path.read_text(encoding="utf-8"))
        assert verdict_payload["classification"] in {
            "eligible_for_gate_a_review",
            "insufficient_evidence",
            "park",
        }
        assert (output_dir / "phase9_verification_summary.json").is_file()
        assert (output_dir / "run_receipts.jsonl").is_file()
        receipt_lines = (output_dir / "run_receipts.jsonl").read_text(encoding="utf-8").splitlines()
        assert len(receipt_lines) > 0
        for line in receipt_lines:
            receipt = json.loads(line)
            run_dir = output_dir / "runs-store" / receipt["run_dir"]
            assert (run_dir / "manifest.json").is_file()


class TestArtifactProvenanceBinding:
    """Phase 9 Packet B remediation: source_strategy_configs binding and
    provenance exclusivity. Reuses the real single-strategy end-to-end
    pipeline (TestCliRealEndToEndRun's own lean pattern) so every artifact
    is a genuine, hash-verified Phase 8 run -- then surgically tampers only
    the in-memory `provenance` value `validation_report`'s own imported
    `read_verified_backtest_artifacts` binding returns, proving
    `_authenticate_artifact_evidence` itself (not merely the artifact
    checksum layer, which a real byte-identical tamper would already catch
    for an unrelated reason) rejects the exact defect."""

    def test_provenance_with_more_than_one_strategy_is_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import tradebot.backtest.validation_report as report_module

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        validation_config_path = tmp_path / "validation.yaml"
        validation_config_path.write_text(
            _lean_validation_policy_yaml(worker_count=5), encoding="utf-8"
        )
        runtime_config_dir = _spy_only_runtime_config_dir(tmp_path)
        output_dir = tmp_path / "evidence"

        real_read = report_module.read_verified_backtest_artifacts
        extra_strategy = _spy_strategy_config().model_copy(update={"name": "qqq_mean_reversion"})

        def _tampered_read(run_dir):
            verified = real_read(run_dir)
            tampered_provenance = verified.provenance.model_copy(
                update={
                    "strategy_configs": verified.provenance.strategy_configs + (extra_strategy,)
                }
            )
            return verified.model_copy(update={"provenance": tampered_provenance})

        monkeypatch.setattr(report_module, "read_verified_backtest_artifacts", _tampered_read)

        with pytest.raises(ValueError, match="exactly one"):
            run_validation(
                validation_config_path=validation_config_path,
                dataset_manifest_path=manifest_path,
                runtime_config_dir=runtime_config_dir,
                backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
                output_dir=output_dir,
            )

    def test_provenance_fixed_field_mismatch_is_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import tradebot.backtest.validation_report as report_module

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        validation_config_path = tmp_path / "validation.yaml"
        validation_config_path.write_text(
            _lean_validation_policy_yaml(worker_count=5), encoding="utf-8"
        )
        runtime_config_dir = _spy_only_runtime_config_dir(tmp_path)
        output_dir = tmp_path / "evidence"

        real_read = report_module.read_verified_backtest_artifacts

        def _tampered_read(run_dir):
            verified = real_read(run_dir)
            [spy_config] = verified.provenance.strategy_configs
            mismatched = spy_config.model_copy(update={"symbol": "QQQ"})
            tampered_provenance = verified.provenance.model_copy(
                update={"strategy_configs": (mismatched,)}
            )
            return verified.model_copy(update={"provenance": tampered_provenance})

        monkeypatch.setattr(report_module, "read_verified_backtest_artifacts", _tampered_read)

        with pytest.raises(ValueError, match="fixed"):
            run_validation(
                validation_config_path=validation_config_path,
                dataset_manifest_path=manifest_path,
                runtime_config_dir=runtime_config_dir,
                backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
                output_dir=output_dir,
            )


# ---------------------------------------------------------------------------
# Part 4: worker_count policy wiring, the one-open-holdout lock, and
# CLI/e2e byte-identical cross-directory determinism -- every proof below
# reuses _tiny_validation_policy_yaml's own collapsed single-candidate
# parameter space (never the full committed grid), and a single required
# cost multiplier plus a single diagnostic one (never the full [1,2] plus
# [3] committed set), to keep this module's own total real-subprocess/
# ProcessPoolExecutor footprint tractable in one pytest process while still
# exercising the real subprocess-isolated engine/risk/gateway path. Full
# [1,2]/[3] cost-multiplier coverage is already proven by
# TestCliRealEndToEndRun above and by the classify_strategy-level proofs.
# ---------------------------------------------------------------------------


def _lean_validation_policy_yaml(**overrides: object) -> str:
    return _tiny_validation_policy_yaml(
        required_cost_multipliers=[1], diagnostic_cost_multipliers=[2], **overrides
    )


def test_default_worker_count_formula_is_min_five_max_one_half_cpu(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fast, no-I/O unit proof of the exact formula config/validation.yaml's
    own comment documents -- the end-to-end wiring proof (that
    ValidationRunner is actually constructed with this value) is a separate,
    real-subprocess integration test below."""
    import scripts.run_validation as run_validation_module

    monkeypatch.setattr(run_validation_module.os, "cpu_count", lambda: 8)
    assert run_validation_module._default_worker_count() == min(5, max(1, 8 // 2)) == 4
    monkeypatch.setattr(run_validation_module.os, "cpu_count", lambda: 1)
    assert run_validation_module._default_worker_count() == 1
    monkeypatch.setattr(run_validation_module.os, "cpu_count", lambda: None)
    assert run_validation_module._default_worker_count() == 1


class TestWorkerCountPolicy:
    def test_worker_count_explicit_policy_value_is_honored_by_validation_runner(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        validation_config_path = tmp_path / "validation.yaml"
        validation_config_path.write_text(
            _lean_validation_policy_yaml(worker_count=2), encoding="utf-8"
        )
        runtime_config_dir = _spy_only_runtime_config_dir(tmp_path)

        captured: dict[str, int] = {}
        real_init = run_validation_module.ValidationRunner.__init__

        def _capturing_init(self, output_root, *, max_workers=1, **kwargs):
            captured["max_workers"] = max_workers
            real_init(self, output_root, max_workers=max_workers, **kwargs)

        monkeypatch.setattr(run_validation_module.ValidationRunner, "__init__", _capturing_init)
        run_validation_module.run_validation(
            validation_config_path=validation_config_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "evidence",
        )
        assert captured["max_workers"] == 2


def _no_final_holdout_receipt_was_ever_written(output_dir: Path) -> bool:
    """True iff `output_dir` carries no receipt (cached, staged, or final)
    for any `run_stage="final_holdout"` request -- the exact "before ...
    output/report mutation" proof this module's own seal-refusal tests need,
    since the final-holdout seal checkpoint now sits strictly after
    outer-OOS replay (Phase 9 Packet B remediation), so `output_dir` may
    legitimately already contain real outer-OOS run/report artifacts by the
    time a seal refusal happens."""
    summary_path = output_dir / "phase9_verification_summary.json"
    if summary_path.exists():
        return False
    receipts_root = output_dir / "runs-store" / "runs"
    if not receipts_root.is_dir():
        return True
    for receipt_path in receipts_root.glob("*/receipt.json"):
        payload = json.loads(receipt_path.read_text(encoding="utf-8"))
        if payload["run_key"]["run_stage"] == "final_holdout":
            return False
    return True


class TestOneOpenHoldoutLock:
    def test_runtime_and_base_config_mismatch_refuse_before_any_runner_call(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        submitted: list[tuple[str, ...]] = []

        def _recording_batch(runner, output_dir, requests):
            submitted.append(tuple(request.run_key.run_stage for request in requests))
            return _fake_run_batch_using_real_keys(runner, output_dir, requests)

        monkeypatch.setattr(run_validation_module, "_run_batch", _recording_batch)
        monkeypatch.setattr(run_validation_module, "write_phase9_reports", lambda *a, **k: ())
        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        runtime_config_dir = _spy_only_runtime_config_dir(tmp_path)
        policy_path = tmp_path / "validation.yaml"
        policy_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")
        base_config_path = tmp_path / "backtest.yaml"
        original_base = (DEFAULT_CONFIG_DIR / "backtest.yaml").read_text(encoding="utf-8")
        base_config_path.write_text(original_base, encoding="utf-8")

        run_validation_module.run_validation(
            validation_config_path=policy_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=base_config_path,
            output_dir=tmp_path / "first",
        )
        submitted.clear()

        strategy_path = runtime_config_dir / "strategies" / "spy_mean_reversion.yaml"
        original_strategy = strategy_path.read_text(encoding="utf-8")
        changed_strategy = yaml.safe_load(original_strategy)
        changed_strategy["parameters"]["entry_threshold_sigma"] = 1.6
        strategy_path.write_text(yaml.safe_dump(changed_strategy), encoding="utf-8")
        with pytest.raises(RunValidationInputError, match="changed plan"):
            run_validation_module.run_validation(
                validation_config_path=policy_path,
                dataset_manifest_path=manifest_path,
                runtime_config_dir=runtime_config_dir,
                backtest_config_path=base_config_path,
                output_dir=tmp_path / "runtime-mismatch",
            )
        assert submitted == []
        assert not (tmp_path / "runtime-mismatch").exists()

        strategy_path.write_text(original_strategy, encoding="utf-8")
        changed_base = yaml.safe_load(original_base)
        changed_base["starting_cash"] = "99999.00"
        base_config_path.write_text(yaml.safe_dump(changed_base), encoding="utf-8")
        with pytest.raises(RunValidationInputError, match="changed plan"):
            run_validation_module.run_validation(
                validation_config_path=policy_path,
                dataset_manifest_path=manifest_path,
                runtime_config_dir=runtime_config_dir,
                backtest_config_path=base_config_path,
                output_dir=tmp_path / "base-mismatch",
            )
        assert submitted == []
        assert not (tmp_path / "base-mismatch").exists()

    def test_refuses_a_second_run_under_a_different_policy_hash(self, tmp_path: Path) -> None:
        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        runtime_config_dir = _spy_only_runtime_config_dir(tmp_path)
        policy_a_path = tmp_path / "validation_a.yaml"
        policy_a_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")

        first = run_validation(
            validation_config_path=policy_a_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "evidence-first",
        )
        assert first == tmp_path / "evidence-first"

        # A different validation_policy_sha256 against the identical
        # dataset must be refused before this process's first
        # final_holdout-kind request/output/report mutation (Phase 9
        # Packet B remediation: the seal checkpoint now sits after every
        # strategy's own outer-OOS replay is complete, so a real, legitimate
        # outer-OOS pass may still occur here before the refusal -- only the
        # final holdout itself is guaranteed untouched). The exact refusal
        # point depends on whether an existing seal already covers this
        # dataset identity: the cheap `_preflight_existing_holdout_seal`
        # check (before any runner work) catches a policy_sha256 mismatch
        # immediately when a seal is already present; if none is present
        # yet, the mismatch is instead caught later at the real seal-write
        # attempt. Both refusal messages are legitimate "already sealed
        # under a different/changed plan" outcomes.
        policy_b_path = tmp_path / "validation_b.yaml"
        policy_b_path.write_text(
            _lean_validation_policy_yaml(minimum_oos_round_trips=2), encoding="utf-8"
        )
        second_output = tmp_path / "evidence-second"
        with pytest.raises(RunValidationInputError, match="different|changed plan"):
            run_validation(
                validation_config_path=policy_b_path,
                dataset_manifest_path=manifest_path,
                runtime_config_dir=runtime_config_dir,
                backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
                output_dir=second_output,
            )
        assert _no_final_holdout_receipt_was_ever_written(second_output)


class TestCrossDirectoryDeterminism:
    def test_byte_identical_evidence_across_two_output_directories(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A rerun under the identical (dataset, policy) pair remains
        allowed by the one-open-holdout lock -- this doubles as that
        proof, byte-comparing every canonical evidence file across two
        independent --output directories."""
        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        validation_config_path = tmp_path / "validation.yaml"
        validation_config_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")
        runtime_config_dir = _spy_only_runtime_config_dir(tmp_path)
        import scripts.run_validation as run_validation_module

        real_write_reports = run_validation_module.write_phase9_reports
        report_calls: list[tuple[tuple, dict]] = []

        def _capturing_write_reports(*args, **kwargs):
            report_calls.append((args, kwargs))
            return real_write_reports(*args, **kwargs)

        monkeypatch.setattr(run_validation_module, "write_phase9_reports", _capturing_write_reports)

        first_output = run_validation(
            validation_config_path=validation_config_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "evidence-dir-a",
        )
        second_output = run_validation(
            validation_config_path=validation_config_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "evidence-dir-b",
        )

        comparable_names = {
            "validation_protocol.json",
            "dataset_manifest.json",
            "fold_plan.json",
            "candidate_catalog.json",
            "run_receipts.jsonl",
            "phase9_verification_summary.json",
            "spy_mean_reversion.json",
        }
        first_files = {
            p.relative_to(first_output): p
            for p in first_output.rglob("*")
            if p.is_file() and p.name in comparable_names
        }
        second_files = {
            p.relative_to(second_output): p
            for p in second_output.rglob("*")
            if p.is_file() and p.name in comparable_names
        }
        assert first_files.keys() == second_files.keys()
        assert first_files, "expected at least one comparable evidence file"
        for relative_path, first_path in first_files.items():
            second_path = second_files[relative_path]
            assert (
                first_path.read_bytes() == second_path.read_bytes()
            ), f"{relative_path} differs between output directories"

        # An exact resume in a relocated output must not emit receipts that
        # point only to the first run's now-unrelated output tree.  Every
        # canonical receipt in the second report must resolve to a complete,
        # locally re-verifiable artifact directory in that second output.
        from tradebot.backtest.artifact_reader import read_verified_backtest_artifacts

        receipt_rows = [
            json.loads(line)
            for line in (second_output / "run_receipts.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
            if line.strip()
        ]
        for row in receipt_rows:
            run_dir = second_output / "runs-store" / row["run_dir"]
            verified = read_verified_backtest_artifacts(run_dir)
            assert (
                hashlib.sha256((run_dir / "manifest.json").read_bytes()).hexdigest()
                == row["result_hash"]
            )
            assert verified.run_id

        # Report aggregates are descriptions, never authorities.  A forged
        # favorable aggregate must be rejected against the re-opened receipt
        # artifacts before any byte of the already-published exact set moves.
        assert len(report_calls) == 2
        call_args, call_kwargs = report_calls[-1]
        forged_kwargs = dict(call_kwargs)
        forged_trace = json.loads(json.dumps(call_kwargs["selection_trace"], default=str))
        first_required = forged_trace[0]["required_aggregates"]["outer_oos"]
        first_required[sorted(first_required)[0]]["net_profit"] = "999999999"
        forged_kwargs["selection_trace"] = tuple(forged_trace)
        before = {
            path.relative_to(second_output): path.read_bytes()
            for path in second_output.rglob("*")
            if path.is_file()
        }
        with pytest.raises(ValueError, match="disagrees with authenticated artifacts"):
            real_write_reports(*call_args, **forged_kwargs)
        after = {
            path.relative_to(second_output): path.read_bytes()
            for path in second_output.rglob("*")
            if path.is_file()
        }
        assert after == before


# ---------------------------------------------------------------------------
# Phase 9 Packet B v5 focused remediation: independent per-outer-fold
# selection (invariant (A)) and the has_sufficient_history/round-trip-count
# separation (invariant (D)). Both proofs exercise the real production
# orchestration functions in scripts/run_validation.py directly, with only
# the expensive real-subprocess replay step (`_run_batch`) faked out --
# never the candidate-building, request-materialization, or selection-
# ranking logic itself, which all run for real.
# ---------------------------------------------------------------------------


def _fake_verified_artifacts(
    *, net_profit: str, trade_count: int, profit_factor: str, drawdown_fraction: str
):
    from types import SimpleNamespace

    return SimpleNamespace(
        metrics=SimpleNamespace(
            trades=SimpleNamespace(
                net_profit=Decimal(net_profit),
                trade_count=trade_count,
                profit_factor=SimpleNamespace(value=Decimal(profit_factor)),
            ),
            equity=SimpleNamespace(
                max_drawdown=SimpleNamespace(
                    percent=SimpleNamespace(value=Decimal(drawdown_fraction))
                )
            ),
            control_activations=(),
        )
    )


def _spy_strategy_config():
    from tradebot.core.config import StrategyConfig

    return StrategyConfig.model_validate(
        yaml.safe_load(
            (DEFAULT_CONFIG_DIR / "strategies" / "spy_mean_reversion.yaml").read_text(
                encoding="utf-8"
            )
        )
    )


def _minimal_spy_dataset_manifest(tmp_path: Path):
    from tradebot.backtest.validation_models import DatasetFileEvidence, DatasetManifest
    from tradebot.core.timeframe import Timeframe

    data_dir = tmp_path / "phase9-dataset" / "series"
    data_dir.mkdir(parents=True, exist_ok=True)
    bar_path = data_dir / "spy.jsonl"
    rows = []
    start = _ANCHOR
    for i in range(5):
        bar_start = start + timedelta(days=i)
        rows.append(
            json.dumps(
                {
                    "symbol": "SPY",
                    "timeframe": {"amount": 1, "unit": "day", "anchor": "calendar"},
                    "start": bar_start.isoformat(),
                    "end": (bar_start + timedelta(days=1)).isoformat(),
                    "open": 100.0,
                    "high": 101.0,
                    "low": 99.0,
                    "close": 100.5,
                    "volume": 1000.0,
                }
            )
        )
    bar_path.write_text("\n".join(rows) + "\n", encoding="utf-8")

    return DatasetManifest(
        schema_version=1,
        creation_boundary=datetime(2023, 1, 1, tzinfo=UTC),
        local_root=tmp_path / "phase9-dataset",
        calendar_files=(),
        files=(
            DatasetFileEvidence(
                path="series/spy.jsonl",
                source="alpaca",
                feed_or_venue="sip",
                adjustment="all",
                symbol="SPY",
                timeframe=Timeframe.from_config("15min", "equity"),
                first_bar=_ANCHOR,
                last_bar=datetime(2023, 1, 1, tzinfo=UTC),
                row_count=len(rows),
                content_sha256="a" * 64,
                gap_summary=(),
                aggregation_policy="exclude_partial",
            ),
        ),
    )


class TestIndependentPerFoldSelection:
    """Phase 9 Packet B v5 remediation, invariant (A): production performs
    independent typed InnerValidationEvidence selection inside every outer
    fold's own training window; nested expanding training histories are
    never summed as though they were independent samples."""

    def test_each_outer_fold_selects_its_own_winner_from_its_own_evidence_only(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module
        from tradebot.backtest.optimizer import build_one_factor_candidates
        from tradebot.backtest.validation_models import ValidationFold, load_validation_config

        strategy = _spy_strategy_config()
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        candidates = build_one_factor_candidates(strategy, policy)
        baseline_hash = next(
            c.candidate_hash
            for c in candidates
            if dict(c.parameter_values)
            == {
                "moving_average_period": "20",
                "entry_threshold_sigma": "1.5",
                "stop_atr_multiple": "2.0",
                "stop_atr_period": "14",
            }
        )
        favored_hash = next(
            c.candidate_hash
            for c in candidates
            if dict(c.parameter_values).get("moving_average_period") == "30"
        )
        assert favored_hash != baseline_hash

        fold_a = ValidationFold(
            index=0,
            kind="outer_oos",
            train_start=_ANCHOR,
            train_end=_ANCHOR + timedelta(days=400),
            score_start=_ANCHOR + timedelta(days=400),
            score_end=_ANCHOR + timedelta(days=460),
        )
        fold_b = ValidationFold(
            index=1,
            kind="outer_oos",
            train_start=_ANCHOR,
            train_end=_ANCHOR + timedelta(days=500),
            score_start=_ANCHOR + timedelta(days=500),
            score_end=_ANCHOR + timedelta(days=560),
        )
        fold_a_sha = run_validation_module._fold_sha256(fold_a)
        assert fold_a_sha != run_validation_module._fold_sha256(fold_b)

        def _fake_run_batch(runner, output_dir, requests):
            receipts = ()
            verified = {}
            for request in requests:
                fold_sha = request.run_key.fold_sha256
                cand_hash = request.run_key.candidate_hash
                # fold_a favors `favored_hash`; fold_b favors `baseline_hash`
                # -- the exact opposite pattern, so a correct independent
                # per-fold selection must disagree between the two folds,
                # while a buggy cross-fold sum could never do so for a
                # symmetric swap like this one.
                if fold_sha == fold_a_sha:
                    profit = "1000" if cand_hash == favored_hash else "1"
                else:
                    profit = "1000" if cand_hash == baseline_hash else "1"
                verified[request.run_key.digest] = _fake_verified_artifacts(
                    net_profit=profit,
                    trade_count=20,
                    profit_factor="1.5",
                    drawdown_fraction="0.02",
                )
            return receipts, verified, ()

        monkeypatch.setattr(run_validation_module, "_run_batch", _fake_run_batch)

        manifest = _minimal_spy_dataset_manifest(tmp_path)

        _, winner_a, _, _, _, _ = run_validation_module._select_candidate_for_one_fold(
            strategy,
            policy,
            fold_a,
            base_backtest_config=run_validation_module.BacktestConfig(),
            dataset_manifest=manifest,
            policy_sha256="a" * 64,
            manifest_sha256="b" * 64,
            source_config_dir=DEFAULT_CONFIG_DIR,
            work_root=tmp_path / "work-a",
            runner=None,
            output_dir=tmp_path / "out-a",
        )
        _, winner_b, _, _, _, _ = run_validation_module._select_candidate_for_one_fold(
            strategy,
            policy,
            fold_b,
            base_backtest_config=run_validation_module.BacktestConfig(),
            dataset_manifest=manifest,
            policy_sha256="a" * 64,
            manifest_sha256="b" * 64,
            source_config_dir=DEFAULT_CONFIG_DIR,
            work_root=tmp_path / "work-b",
            runner=None,
            output_dir=tmp_path / "out-b",
        )

        assert winner_a.candidate_hash == favored_hash
        assert winner_b.candidate_hash == baseline_hash
        assert winner_a.candidate_hash != winner_b.candidate_hash


class TestHasSufficientHistoryNeverConflatedWithRoundTripCount:
    """Phase 9 Packet B v5 remediation, invariant (D): a valid-history
    low-trade result does not add required_history_unavailable."""

    def test_low_round_trip_count_with_valid_history_stays_sufficient(self) -> None:
        import scripts.run_validation as run_validation_module
        from tradebot.backtest.optimizer import build_one_factor_candidates
        from tradebot.backtest.validation_models import load_validation_config
        from tradebot.backtest.validation_report import classify_strategy

        strategy = _spy_strategy_config()
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        candidate = build_one_factor_candidates(strategy, policy)[0]
        aggregate = {
            ("outer_oos", 1, "net_profit"): Decimal("100"),
            ("outer_oos", 1, "round_trips"): 1,
            ("outer_oos", 1, "profit_factor"): Decimal("1.5"),
            ("outer_oos", 1, "drawdown"): Decimal("2"),
            ("outer_oos", 2, "net_profit"): Decimal("50"),
            ("outer_oos", 2, "profit_factor"): Decimal("1.4"),
            ("outer_oos", 3, "net_profit"): Decimal("30"),
            ("outer_oos", 3, "profit_factor"): Decimal("1.3"),
            ("holdout", 1, "net_profit"): Decimal("40"),
            ("holdout", 1, "round_trips"): 1,
            ("holdout", 1, "profit_factor"): Decimal("1.4"),
            ("holdout", 1, "drawdown"): Decimal("1"),
            ("holdout", 2, "net_profit"): Decimal("20"),
            ("holdout", 2, "profit_factor"): Decimal("1.3"),
            ("holdout", 3, "net_profit"): Decimal("10"),
            ("holdout", 3, "profit_factor"): Decimal("1.2"),
        }
        # policy.minimum_oos_round_trips is always >= 1 in the committed
        # policy, so a real 1-round-trip outer-OOS result is genuinely
        # below the minimum -- exactly the "valid history, low trade count"
        # scenario invariant (D) protects.
        assert aggregate[("outer_oos", 1, "round_trips")] < policy.minimum_oos_round_trips

        evidence = run_validation_module._build_strategy_evidence(
            strategy,
            policy,
            selected_candidate=candidate,
            has_profitable_neighborhood=True,
            has_hidden_control_activation=False,
            aggregate=aggregate,
        )
        assert evidence.has_sufficient_history is True

        verdict = classify_strategy(evidence)
        assert verdict.classification is StrategyTechnicalClassification.INSUFFICIENT_EVIDENCE
        assert "insufficient_evidence:outer_oos_round_trip_count_below_minimum" in verdict.reasons


class TestConfiguredDiagnosticIsolation:
    def test_multiplier_two_is_non_gating_when_configured_as_diagnostic(self) -> None:
        import scripts.run_validation as run_validation_module
        from tradebot.backtest.optimizer import build_one_factor_candidates
        from tradebot.backtest.validation_models import ValidationConfig, load_validation_config

        base = load_validation_config(DEFAULT_CONFIG_DIR)
        policy = ValidationConfig.model_validate(
            {
                **base.model_dump(mode="json"),
                "minimum_oos_round_trips": 1,
                "required_cost_multipliers": [1],
                "diagnostic_cost_multipliers": [2],
            }
        )
        strategy = _spy_strategy_config()
        candidate = build_one_factor_candidates(strategy, policy)[0]
        aggregate = {
            (stage, multiplier, field): value
            for stage in ("outer_oos", "holdout")
            for multiplier, values in {
                1: {
                    "net_profit": Decimal("100"),
                    "round_trips": 10,
                    "profit_factor": Decimal("1.5"),
                    "drawdown": Decimal("2"),
                },
                2: {
                    "net_profit": Decimal("-999"),
                    "round_trips": 10,
                    "profit_factor": Decimal("0.5"),
                    "drawdown": Decimal("99"),
                },
            }.items()
            for field, value in values.items()
        }

        evidence = run_validation_module._build_strategy_evidence(
            strategy,
            policy,
            selected_candidate=candidate,
            has_profitable_neighborhood=True,
            has_hidden_control_activation=False,
            aggregate=aggregate,
        )
        verdict = classify_strategy(evidence)
        assert verdict.classification is StrategyTechnicalClassification.ELIGIBLE_FOR_GATE_A_REVIEW


# ---------------------------------------------------------------------------
# Phase 9 Packet B remediation: durable content-addressed final-holdout
# seal -- fast, `_run_batch`-faked full-pipeline proofs (the real
# subprocess-isolated engine proof already lives in TestCliRealEndToEndRun/
# TestOneOpenHoldoutLock/TestCrossDirectoryDeterminism above; these proofs
# exercise the real fold-planning/candidate-selection/request-materialization/
# seal-payload/write_phase9_reports orchestration end to end, with only the
# expensive real subprocess replay faked out).
# ---------------------------------------------------------------------------


def _fake_run_batch_using_real_keys(runner, output_dir, requests):
    receipts = tuple(
        ValidationRunReceipt(
            run_key=request.run_key,
            run_dir=Path("runs") / request.run_key.digest,
            result_hash="f" * 64,
        )
        for request in requests
    )
    verified = {
        request.run_key.digest: _fake_verified_artifacts(
            net_profit="1000", trade_count=20, profit_factor="1.5", drawdown_fraction="0.02"
        )
        for request in requests
    }
    return receipts, verified, ()


class TestFinalHoldoutSealAdversarial:
    def test_seal_registry_path_depends_only_on_dataset_identity(self) -> None:
        import scripts.run_validation as run_validation_module

        path_a = run_validation_module._seal_registry_path("a" * 64)
        path_b = run_validation_module._seal_registry_path("a" * 64)
        assert path_a == path_b
        assert path_a.name == "a" * 64 + ".json"

    def test_dangling_symlink_at_registry_path_is_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Phase 9 Packet B remediation: dangling symlink/Windows
        reparse-point containment. A registry locator that `os.path.
        lexists` (a symlink or reparse-point directory entry is present)
        but does not `Path.exists` (its target is missing/broken) must be
        refused explicitly here -- before this call ever treats the path as
        "doesn't exist yet" and proceeds toward open/unlink/publish through
        it. Real symlink creation needs elevated Windows privileges this
        environment lacks, so the dangling condition is simulated directly
        at the `os.path.lexists` boundary this containment check reads,
        rather than skipped."""
        import os

        import scripts.run_validation as run_validation_module

        registry_root = tmp_path / "registry"
        registry_root.mkdir(parents=True)
        monkeypatch.setattr(run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", registry_root)
        target = run_validation_module._seal_registry_path("a" * 64)
        real_lexists = os.path.lexists

        def _fake_lexists(path: object) -> bool:
            if Path(path) == target:
                return True
            return real_lexists(path)

        monkeypatch.setattr(run_validation_module.os.path, "lexists", _fake_lexists)
        with pytest.raises(RunValidationInputError, match="dangling symlink"):
            run_validation_module._checked_registry_file_path(target, create_parents=False)

    def _base_seal_payload(self) -> dict:
        return {
            "schema_version": 1,
            "dataset_manifest_sha256": "1" * 64,
            "validation_policy_sha256": "2" * 64,
            "required_cost_multipliers": [1, 2],
            "diagnostic_cost_multipliers": [3],
            "engine_version": "3" * 64,
            "fold_plan": [{"index": 0, "kind": "outer_oos"}],
            "strategies": {
                "spy_mean_reversion": {
                    "selected_candidate": {
                        "strategy_type": "mean_reversion",
                        "parameter_values": [["moving_average_period", "20"]],
                        "candidate_hash": "4" * 64,
                    },
                    "runtime_config_sha256": "5" * 64,
                    "provenance_version": "6" * 64,
                    "planned_holdout_runs": [
                        {
                            "candidate_hash": "4" * 64,
                            "cost_multiplier": 1,
                            "fold_index": 1,
                            "fold_sha256": "7" * 64,
                            "window_start": "2021-01-04T00:00:00Z",
                            "window_end": "2023-01-04T00:00:00Z",
                            "score_start": "2022-07-04T00:00:00Z",
                            "score_end": "2023-01-04T00:00:00Z",
                            "backtest_config_sha256": "8" * 64,
                        }
                    ],
                }
            },
        }

    @staticmethod
    def _mutate_candidate_hash(payload: dict) -> None:
        strategy = payload["strategies"]["spy_mean_reversion"]
        strategy["selected_candidate"] = {
            **strategy["selected_candidate"],
            "candidate_hash": "9" * 64,
        }

    @staticmethod
    def _mutate_runtime_config_sha256(payload: dict) -> None:
        payload["strategies"]["spy_mean_reversion"]["runtime_config_sha256"] = "9" * 64

    @staticmethod
    def _mutate_backtest_config_sha256(payload: dict) -> None:
        payload["strategies"]["spy_mean_reversion"]["planned_holdout_runs"][0][
            "backtest_config_sha256"
        ] = ("9" * 64)

    @staticmethod
    def _mutate_required_cost_multipliers(payload: dict) -> None:
        payload["required_cost_multipliers"] = [1]

    @staticmethod
    def _mutate_engine_version(payload: dict) -> None:
        payload["engine_version"] = "9" * 64

    @staticmethod
    def _mutate_fold_plan(payload: dict) -> None:
        payload["fold_plan"] = [
            {"index": 0, "kind": "outer_oos"},
            {"index": 1, "kind": "final_holdout"},
        ]

    @pytest.mark.parametrize(
        "mutate",
        [
            _mutate_candidate_hash,
            _mutate_runtime_config_sha256,
            _mutate_backtest_config_sha256,
            _mutate_required_cost_multipliers,
            _mutate_engine_version,
            _mutate_fold_plan,
        ],
        ids=[
            "candidate_hash",
            "runtime_config_sha256",
            "backtest_config_sha256",
            "cost_multipliers",
            "engine_version",
            "fold_plan",
        ],
    )
    def test_every_frozen_bundle_component_mismatch_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mutate
    ) -> None:
        """Pure-payload proof (no real engine work) that `_enforce_and_seal_
        holdout_plan` rejects a changed frozen bundle one component at a
        time -- selected candidate, generated runtime/backtest-config
        identity, cost multipliers, engine identity, and fold plan."""
        import copy

        import scripts.run_validation as run_validation_module

        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        first = self._base_seal_payload()
        run_validation_module._enforce_and_seal_holdout_plan(first)

        second = copy.deepcopy(self._base_seal_payload())
        mutate(second)
        with pytest.raises(RunValidationInputError, match="changed plan|different"):
            run_validation_module._enforce_and_seal_holdout_plan(second)

    def test_seal_bytes_contain_no_absolute_path(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        payload = self._base_seal_payload()
        run_validation_module._enforce_and_seal_holdout_plan(payload)
        seal_path = run_validation_module._seal_registry_path(payload["dataset_manifest_sha256"])
        seal_bytes = seal_path.read_bytes()
        assert str(tmp_path).encode("utf-8") not in seal_bytes
        assert b"C:" not in seal_bytes

    def test_two_concurrent_different_first_plans_cannot_both_open_holdout(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A replace-based check-then-write lets both callers win.  The
        registry must instead make first creation exclusive so exactly one
        frozen plan becomes authoritative for this dataset."""
        import copy
        import threading

        import scripts.run_validation as run_validation_module

        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        first = self._base_seal_payload()
        second = copy.deepcopy(first)
        second["engine_version"] = "9" * 64

        accepted: list[str] = []
        refused: list[BaseException] = []

        def _attempt(payload: dict) -> None:
            try:
                run_validation_module._enforce_and_seal_holdout_plan(payload)
                accepted.append(payload["engine_version"])
            except BaseException as exc:  # recorded and asserted below
                refused.append(exc)

        threads = [
            threading.Thread(target=_attempt, args=(payload,)) for payload in (first, second)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)

        assert len(accepted) == 1
        assert len(refused) == 1
        assert isinstance(refused[0], RunValidationInputError)

    def test_exact_peer_never_observes_a_partially_written_seal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import threading

        import scripts.run_validation as run_validation_module

        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        # Phase 9 Packet B remediation: crash-safe seal publication now
        # writes its own sibling temp file via a plain `open()` call inside
        # `_atomic_create_once` (never `os.fdopen`, which that function no
        # longer uses) -- pausing here, right after the temp file is
        # created but before any bytes are written to it, is an equal-or-
        # stronger proof of the identical property this test proves: a
        # concurrent peer must never observe a partially-written seal at
        # the final, immutable registry path (with this implementation, the
        # peer cannot observe *anything* at that path until the later
        # atomic `os.link` publishes the fully-written, already-`fsync`'d
        # temp file in one step).
        import builtins

        real_open = builtins.open
        writer_entered = threading.Event()
        release_writer = threading.Event()
        first_call = True

        class _PausedStream:
            def __init__(self, stream):
                self._stream = stream

            def __enter__(self):
                writer_entered.set()
                assert release_writer.wait(timeout=10)
                return self._stream

            def __exit__(self, *args):
                return self._stream.__exit__(*args)

        def _pausing_open(*args, **kwargs):
            nonlocal first_call
            stream = real_open(*args, **kwargs)
            if first_call:
                first_call = False
                return _PausedStream(stream)
            return stream

        monkeypatch.setattr(run_validation_module, "open", _pausing_open, raising=False)
        errors: list[BaseException] = []

        def _attempt() -> None:
            try:
                run_validation_module._enforce_and_seal_holdout_plan(self._base_seal_payload())
            except BaseException as exc:
                errors.append(exc)

        writer = threading.Thread(target=_attempt)
        writer.start()
        assert writer_entered.wait(timeout=10)
        peer = threading.Thread(target=_attempt)
        peer.start()
        peer.join(timeout=1)
        release_writer.set()
        writer.join(timeout=10)
        peer.join(timeout=10)

        assert errors == []

    def test_injected_failure_before_atomic_seal_publish_leaves_no_seal_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Phase 9 Packet B remediation: crash-safe immutable seal
        publication. The seal must be written to a full sibling temp file,
        flush+fsync'd, then published via one atomic no-replace link --
        never streamed directly into its own final registry path. A
        failure at any point up to and including the final atomic publish
        call must leave the registry exactly as it was before this call
        (here: absent) -- never a truncated/partial file directly at the
        final seal path, which would otherwise permanently poison this
        dataset identity (every future call would find `seal_path.is_file()`
        True and fail to parse the truncated JSON forever)."""
        import scripts.run_validation as run_validation_module

        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        payload = self._base_seal_payload()
        seal_path = run_validation_module._seal_registry_path(payload["dataset_manifest_sha256"])
        real_link = run_validation_module.os.link

        def _failing_link(*_args, **_kwargs):
            raise OSError("injected crash before atomic publish")

        monkeypatch.setattr(run_validation_module.os, "link", _failing_link)
        with pytest.raises(RunValidationInputError, match="injected crash"):
            run_validation_module._enforce_and_seal_holdout_plan(payload)
        assert not seal_path.exists()
        assert list(seal_path.parent.glob("*.tmp")) == []

        monkeypatch.setattr(run_validation_module.os, "link", real_link)
        run_validation_module._enforce_and_seal_holdout_plan(payload)
        assert seal_path.is_file()
        assert (
            json.loads(seal_path.read_text(encoding="utf-8"))["dataset_manifest_sha256"]
            == payload["dataset_manifest_sha256"]
        )

    def test_injected_failure_before_atomic_completion_publish_leaves_no_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The identical crash-safe atomic-publish requirement applies to
        the per-run frozen holdout completion registry entries
        (`_publish_holdout_completion`), not only the top-level seal."""
        import scripts.run_validation as run_validation_module

        registry_root = tmp_path / "registry"
        registry_root.mkdir(parents=True)
        monkeypatch.setattr(run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", registry_root)
        completion_path = run_validation_module._holdout_completion_path(
            "1" * 64, "2" * 64, "3" * 64
        )
        payload = {"schema_version": 1, "note": "fake completion payload"}
        real_link = run_validation_module.os.link

        def _failing_link(*_args, **_kwargs):
            raise OSError("injected crash before atomic publish")

        monkeypatch.setattr(run_validation_module.os, "link", _failing_link)
        with pytest.raises(OSError, match="injected crash"):
            run_validation_module._publish_holdout_completion(completion_path, payload)
        assert not completion_path.exists()
        assert list(completion_path.parent.glob("*.tmp")) == []

        monkeypatch.setattr(run_validation_module.os, "link", real_link)
        run_validation_module._publish_holdout_completion(completion_path, payload)
        assert completion_path.is_file()

    def test_relocated_identical_dataset_reuses_the_identical_seal_and_allows_resume(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        monkeypatch.setattr(run_validation_module, "_run_batch", _fake_run_batch_using_real_keys)
        monkeypatch.setattr(run_validation_module, "write_phase9_reports", lambda *a, **k: ())
        runtime_config_dir = _spy_only_runtime_config_dir(tmp_path)

        policy_path_a = tmp_path / "loc-a" / "validation.yaml"
        policy_path_a.parent.mkdir(parents=True)
        policy_path_a.write_text(_lean_validation_policy_yaml(), encoding="utf-8")
        manifest_path_a = _build_all_five_dataset_manifest(tmp_path / "loc-a")

        run_validation_module.run_validation(
            validation_config_path=policy_path_a,
            dataset_manifest_path=manifest_path_a,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "out-a",
        )

        # An entirely different location for a byte-identical policy and
        # byte-identical dataset content -- _build_all_five_dataset_manifest
        # is a pure, deterministic function of no location-dependent input,
        # so this is exactly "the same dataset bytes at a relocated manifest
        # path".
        policy_path_b = tmp_path / "loc-b" / "validation.yaml"
        policy_path_b.parent.mkdir(parents=True)
        policy_path_b.write_text(_lean_validation_policy_yaml(), encoding="utf-8")
        manifest_path_b = _build_all_five_dataset_manifest(tmp_path / "loc-b")

        run_validation_module.run_validation(
            validation_config_path=policy_path_b,
            dataset_manifest_path=manifest_path_b,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "out-b",
        )

        registry_root = run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT
        seal_files = list(registry_root.glob("*.json"))
        assert len(seal_files) == 1, (
            "a relocated, byte-identical dataset manifest must reuse the identical seal, "
            f"never create a second one; found {seal_files!r}"
        )

    def test_seal_binds_every_exact_planned_holdout_run_key(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        monkeypatch.setattr(run_validation_module, "_run_batch", _fake_run_batch_using_real_keys)
        monkeypatch.setattr(run_validation_module, "write_phase9_reports", lambda *a, **k: ())
        runtime_config_dir = _spy_only_runtime_config_dir(tmp_path)
        policy_path = tmp_path / "validation.yaml"
        policy_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")
        manifest_path = _build_all_five_dataset_manifest(tmp_path)

        run_validation_module.run_validation(
            validation_config_path=policy_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "out",
        )

        seal_path = next((tmp_path / "registry").glob("*.json"))
        seal = json.loads(seal_path.read_text(encoding="utf-8"))
        planned = seal["strategies"]["spy_mean_reversion"]["planned_holdout_runs"]
        assert planned
        for entry in planned:
            key = ValidationRunKey.model_validate(entry["run_key"])
            assert key.run_stage == "final_holdout"
            assert entry["run_key_digest"] == key.digest

    def test_seal_mismatch_on_engine_version_refuses_before_holdout(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        submitted_stages: list[tuple[str, ...]] = []

        def _recording_batch(runner, output_dir, requests):
            submitted_stages.append(tuple(request.run_key.run_stage for request in requests))
            return _fake_run_batch_using_real_keys(runner, output_dir, requests)

        monkeypatch.setattr(run_validation_module, "_run_batch", _recording_batch)
        monkeypatch.setattr(run_validation_module, "write_phase9_reports", lambda *a, **k: ())
        runtime_config_dir = _spy_only_runtime_config_dir(tmp_path)
        policy_path = tmp_path / "validation.yaml"
        policy_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")
        manifest_path = _build_all_five_dataset_manifest(tmp_path)

        run_validation_module.run_validation(
            validation_config_path=policy_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "out-first",
        )
        submitted_stages.clear()

        # Identical dataset and policy hashes (same registry entry), but a
        # changed engine identity -- must refuse as a changed frozen plan,
        # never a silent second holdout.
        monkeypatch.setattr(run_validation_module, "_engine_version", lambda: "f" * 64)
        second_output = tmp_path / "out-second"
        with pytest.raises(RunValidationInputError, match="changed plan"):
            run_validation_module.run_validation(
                validation_config_path=policy_path,
                dataset_manifest_path=manifest_path,
                runtime_config_dir=runtime_config_dir,
                backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
                output_dir=second_output,
            )
        assert _no_final_holdout_receipt_was_ever_written(second_output)
        assert submitted_stages == [], "a sealed-plan mismatch must refuse before any runner call"

    def test_pre_selection_failure_leaves_no_seal(self, tmp_path: Path) -> None:
        import scripts.run_validation as run_validation_module

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        runtime_config_dir = _spy_only_runtime_config_dir(tmp_path)
        # The real committed policy (24-month minimum training) cannot be
        # supported by this test's own ~4-month synthetic dataset --
        # plan_walk_forward_folds fails before any selection/replay/seal
        # work ever begins.
        with pytest.raises(RunValidationInputError):
            run_validation_module.run_validation(
                validation_config_path=DEFAULT_CONFIG_DIR / "validation.yaml",
                dataset_manifest_path=manifest_path,
                runtime_config_dir=runtime_config_dir,
                backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
                output_dir=tmp_path / "out",
            )
        registry_root = run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT
        assert not registry_root.exists() or not list(registry_root.glob("*.json"))


# ---------------------------------------------------------------------------
# Task 8: candidate-wide capital-safety terminal disqualification
# orchestration -- fast, `_run_batch`-faked full-pipeline proofs (the real
# subprocess-isolated engine proof of the underlying defect/evidence lives
# in tests/backtest/test_runner_capital_safety.py). `_run_batch` is faked at
# the exact seam every real call site (baseline/wave/outer-OOS/holdout
# batches) already shares, so poisoning one strategy's own requests
# exercises the real production orchestration in `scripts/run_validation.py`
# end to end.
# ---------------------------------------------------------------------------


def _two_strategy_runtime_config_dir(tmp_path: Path) -> Path:
    config_dir = tmp_path / "runtime-config-two"
    (config_dir / "strategies").mkdir(parents=True)
    (config_dir / "settings.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "settings.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    (config_dir / "risk.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "risk.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    for name in ("spy_mean_reversion", "btc_momentum_breakout"):
        (config_dir / "strategies" / f"{name}.yaml").write_text(
            (DEFAULT_CONFIG_DIR / "strategies" / f"{name}.yaml").read_text(encoding="utf-8"),
            encoding="utf-8",
        )
    return config_dir


# Phase 9 P1-1 remediation: the exact real (symbol, canonical timeframe
# text) `write_phase9_reports` authenticates a strategy's own ineligibility
# evidence against -- genuine `config/strategies/*.yaml` content, never a
# fixed SPY-shaped stand-in that would silently fail a wrong-strategy
# ineligibility's own real symbol/timeframe authentication.
_REAL_STRATEGY_SYMBOL_AND_TIMEFRAME = {
    "spy_mean_reversion": ("SPY", "15minute:session_open"),
    "btc_momentum_breakout": ("BTC/USD", "1hour:calendar"),
}


def _build_ineligibility_for_run_key(run_key: ValidationRunKey):
    from datetime import UTC, datetime, timedelta

    from tradebot.backtest.capital_safety_protocol import (
        CapitalSafetyIneligibilityEvidence,
        _capital_safety_evidence_digest,
    )
    from tradebot.backtest.validation_models import build_validation_candidate_ineligibility
    from tradebot.backtest.validation_runner import validation_terminal_authority_sha256

    symbol, timeframe = _REAL_STRATEGY_SYMBOL_AND_TIMEFRAME.get(
        run_key.strategy_name, ("SPY", "15minute:session_open")
    )
    entry_decision_time = datetime(2026, 1, 2, tzinfo=UTC)
    fields = dict(
        reason_code="partial_fill_entry_no_episode_protective_exit_relationship_mismatch",
        strategy_id=run_key.strategy_name,
        symbol=symbol,
        timeframe=timeframe,
        exit_trigger_key="trg-exit",
        exit_decision_time=entry_decision_time + timedelta(hours=2),
        entry_trigger_key="trg-enter",
        entry_reservation_id="er-1",
        entry_decision_time=entry_decision_time,
        parent_client_order_id="tb-1",
        quantity_scale=8,
        requested_quantity=100,
        filled_quantity=20,
        remaining_quantity=80,
        released_quantity=0,
        closure_position_episode_id="pe-1",
        closure_closed_at=entry_decision_time - timedelta(hours=1),
    )
    digest = _capital_safety_evidence_digest(
        CapitalSafetyIneligibilityEvidence.model_construct(evidence_digest="0" * 64, **fields)
    )
    evidence = CapitalSafetyIneligibilityEvidence(evidence_digest=digest, **fields)
    return build_validation_candidate_ineligibility(
        run_key=run_key,
        run_id="run-1",
        sidecar_content_hash="a" * 64,
        evidence=evidence,
        captured_at=datetime(2026, 1, 2, tzinfo=UTC),
        terminal_authority_sha256=validation_terminal_authority_sha256(),
    )


def _fake_run_batch_poisoning_strategy(poisoned_strategy_name: str):
    def _fake(runner, output_dir, requests):
        receipts = []
        verified = {}
        ineligibilities = []
        for request in requests:
            if request.run_key.strategy_name == poisoned_strategy_name:
                ineligibilities.append(_build_ineligibility_for_run_key(request.run_key))
                continue
            receipts.append(
                ValidationRunReceipt(
                    run_key=request.run_key,
                    run_dir=Path("runs") / request.run_key.digest,
                    result_hash="f" * 64,
                )
            )
            verified[request.run_key.digest] = _fake_verified_artifacts(
                net_profit="1000", trade_count=20, profit_factor="1.5", drawdown_fraction="0.02"
            )
        return tuple(receipts), verified, tuple(ineligibilities)

    return _fake


class TestCapitalSafetyIneligibilityOrchestration:
    def test_pre_freeze_all_ineligible_strategy_terminates_alone(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Task 8, pre-freeze: a strategy whose own baseline candidate is
        candidate-wide capital-safety ineligible has no candidate left to
        select -- it must produce a deterministic non-Gate-A terminal
        outcome (never a verdict, never a receipt, never a candidate-catalog
        entry) while the unrelated strategy proceeds to an ordinary verdict."""
        import scripts.run_validation as run_validation_module

        captured: dict[str, object] = {}

        def _recording_write_phase9_reports(output_dir, **kwargs):
            captured.update(kwargs)
            return ()

        monkeypatch.setattr(
            run_validation_module,
            "_run_batch",
            _fake_run_batch_poisoning_strategy("spy_mean_reversion"),
        )
        monkeypatch.setattr(
            run_validation_module, "write_phase9_reports", _recording_write_phase9_reports
        )

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        runtime_config_dir = _two_strategy_runtime_config_dir(tmp_path)
        policy_path = tmp_path / "validation.yaml"
        policy_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")

        run_validation_module.run_validation(
            validation_config_path=policy_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "out",
        )

        verdict_names = {v.strategy_name for v in captured["verdicts"]}
        assert "spy_mean_reversion" not in verdict_names
        assert "btc_momentum_breakout" in verdict_names
        assert "spy_mean_reversion" not in captured["candidates_by_strategy"]
        assert "btc_momentum_breakout" in captured["candidates_by_strategy"]
        assert all(r.run_key.strategy_name != "spy_mean_reversion" for r in captured["receipts"])
        assert all(
            entry["strategy_name"] != "spy_mean_reversion" for entry in captured["selection_trace"]
        )
        ineligibilities = captured["ineligibilities"]
        assert ineligibilities
        assert {i.run_key.strategy_name for i in ineligibilities} == {"spy_mean_reversion"}

    def test_post_freeze_ineligible_strategy_terminates_alone(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Task 8, post-freeze: the already-sealed finalist candidate turns
        out capital-safety ineligible only once the real final-holdout
        replay runs -- the seal is never unsealed/reselected/substituted,
        this one strategy alone terminates, and the unrelated strategy still
        reaches an ordinary verdict."""
        import scripts.run_validation as run_validation_module

        def _fake_run_batch_poisoning_holdout_only(runner, output_dir, requests):
            receipts = []
            verified = {}
            ineligibilities = []
            for request in requests:
                if (
                    request.run_key.strategy_name == "spy_mean_reversion"
                    and request.run_key.run_stage == "final_holdout"
                ):
                    ineligibilities.append(_build_ineligibility_for_run_key(request.run_key))
                    continue
                receipts.append(
                    ValidationRunReceipt(
                        run_key=request.run_key,
                        run_dir=Path("runs") / request.run_key.digest,
                        result_hash="f" * 64,
                    )
                )
                verified[request.run_key.digest] = _fake_verified_artifacts(
                    net_profit="1000", trade_count=20, profit_factor="1.5", drawdown_fraction="0.02"
                )
            return tuple(receipts), verified, tuple(ineligibilities)

        captured: dict[str, object] = {}

        def _recording_write_phase9_reports(output_dir, **kwargs):
            captured.update(kwargs)
            return ()

        monkeypatch.setattr(
            run_validation_module, "_run_batch", _fake_run_batch_poisoning_holdout_only
        )
        monkeypatch.setattr(
            run_validation_module, "write_phase9_reports", _recording_write_phase9_reports
        )

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        runtime_config_dir = _two_strategy_runtime_config_dir(tmp_path)
        policy_path = tmp_path / "validation.yaml"
        policy_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")

        run_validation_module.run_validation(
            validation_config_path=policy_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "out",
        )

        verdict_names = {v.strategy_name for v in captured["verdicts"]}
        assert "spy_mean_reversion" not in verdict_names
        assert "btc_momentum_breakout" in verdict_names
        assert "spy_mean_reversion" not in captured["candidates_by_strategy"]
        assert all(r.run_key.strategy_name != "spy_mean_reversion" for r in captured["receipts"])
        ineligibilities = captured["ineligibilities"]
        assert ineligibilities
        assert {i.run_key.strategy_name for i in ineligibilities} == {"spy_mean_reversion"}
        assert all(i.run_key.run_stage == "final_holdout" for i in ineligibilities)
        # The seal itself is untouched -- a genuine registry entry was
        # created (Pass A2/seal construction ran normally for both
        # strategies; only the later holdout replay discovered the defect).
        registry_root = run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT
        assert registry_root.exists() and list(registry_root.glob("*.json"))

    def test_all_strategies_terminal_pre_freeze_skips_holdout_seal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Task 8 P1-3 remediation: when *every* configured strategy becomes
        candidate-wide capital-safety terminal before the final-holdout seal
        checkpoint, `run_validation` must never create/enforce an immutable
        *empty* holdout seal for this dataset identity -- that would
        permanently occupy this dataset's one-time seal-registry slot and
        refuse a later, genuinely remediated run's own non-empty seal. It
        must instead produce a deterministic terminal-only, non-Gate-A
        report and return cleanly."""
        import scripts.run_validation as run_validation_module

        def _fake_run_batch_poisoning_every_request(runner, output_dir, requests):
            return (
                (),
                {},
                tuple(_build_ineligibility_for_run_key(request.run_key) for request in requests),
            )

        captured: dict[str, object] = {}

        def _recording_write_phase9_reports(output_dir, **kwargs):
            captured.update(kwargs)
            return ()

        monkeypatch.setattr(
            run_validation_module, "_run_batch", _fake_run_batch_poisoning_every_request
        )
        monkeypatch.setattr(
            run_validation_module, "write_phase9_reports", _recording_write_phase9_reports
        )

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        runtime_config_dir = _two_strategy_runtime_config_dir(tmp_path)
        policy_path = tmp_path / "validation.yaml"
        policy_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")

        result = run_validation_module.run_validation(
            validation_config_path=policy_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "out",
        )

        assert result == tmp_path / "out"
        assert captured["verdicts"] == ()
        assert captured["candidates_by_strategy"] == {}
        assert captured["receipts"] == ()
        assert captured["selection_trace"] == ()
        assert captured["holdout_seal_sha256"] is None
        ineligibilities = captured["ineligibilities"]
        assert ineligibilities
        assert {i.run_key.strategy_name for i in ineligibilities} == {
            "spy_mean_reversion",
            "btc_momentum_breakout",
        }

        # No immutable seal was ever created for this dataset -- a later
        # remediated run against the identical dataset must remain free to
        # seal its own genuine, non-empty selection-policy bundle.
        registry_root = run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT
        assert not registry_root.exists() or not list(registry_root.glob("*.json"))

    def test_all_strategies_terminal_real_writer_proves_no_empty_seal_and_no_metrics(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Phase 9 P2-1 remediation: the sibling
        `test_all_strategies_terminal_pre_freeze_skips_holdout_seal` above
        monkeypatches `write_phase9_reports` itself with a bare recorder --
        it never exercises the real authentication/publication boundary at
        all. This test leaves `write_phase9_reports` untouched: only
        `_run_batch` is faked (to avoid a real subprocess replay), so the
        genuine `write_phase9_reports` authenticates and publishes the
        all-strategies-terminal pre-freeze outcome for real. Proves no
        empty holdout seal is ever created, no strategy carries a
        classification/ranking/Gate-A-eligible outcome, and the resulting
        terminal-only report is byte-identical across two independent
        output directories for the identical dataset/policy."""
        import scripts.run_validation as run_validation_module

        def _fake_run_batch_poisoning_every_request(runner, output_dir, requests):
            # The real ValidationRunner always creates its own runs-store
            # directory before its first real subprocess submission -- this
            # fake never calls the real runner at all, and the genuine
            # write_phase9_reports (deliberately not monkeypatched by this
            # test) requires runs-store to already exist.
            (output_dir / "runs-store").mkdir(parents=True, exist_ok=True)
            return (
                (),
                {},
                tuple(_build_ineligibility_for_run_key(request.run_key) for request in requests),
            )

        monkeypatch.setattr(
            run_validation_module, "_run_batch", _fake_run_batch_poisoning_every_request
        )

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        runtime_config_dir = _two_strategy_runtime_config_dir(tmp_path)
        policy_path = tmp_path / "validation.yaml"
        policy_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")

        output_dir_a = tmp_path / "out_a"
        result_a = run_validation_module.run_validation(
            validation_config_path=policy_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=output_dir_a,
        )
        assert result_a == output_dir_a

        report_names = (
            "phase9_verification_summary.json",
            "capital_safety_ineligible.jsonl",
            "candidate_catalog.json",
            "run_receipts.jsonl",
            "selection_trace.jsonl",
            "dataset_manifest.json",
            "fold_plan.json",
            "validation_protocol.json",
        )
        for name in report_names:
            assert (output_dir_a / name).is_file()

        summary = json.loads(
            (output_dir_a / "phase9_verification_summary.json").read_text(encoding="utf-8")
        )
        # No metrics/ranking/Gate-A eligibility of any kind survives an
        # all-terminal pre-freeze outcome.
        assert summary["strategy_count"] == 0
        assert summary["classifications"] == {}
        assert summary["eligible_strategy_names"] == []
        assert summary["capital_safety_ineligible_count"] > 0
        assert set(summary["capital_safety_ineligible_strategy_names"]) == {
            "spy_mean_reversion",
            "btc_momentum_breakout",
        }
        assert (output_dir_a / "run_receipts.jsonl").read_text(encoding="utf-8") == ""
        assert (output_dir_a / "selection_trace.jsonl").read_text(encoding="utf-8") == ""
        assert (output_dir_a / "candidate_catalog.json").read_text(encoding="utf-8") == "{}\n"

        # No immutable holdout seal was ever created for this dataset
        # identity -- an all-terminal pre-freeze outcome never reaches the
        # final-holdout seal checkpoint.
        registry_root = run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT
        assert not registry_root.exists() or not list(registry_root.glob("*.json"))

        # Deterministic: an independent second output directory for the
        # identical dataset/policy produces byte-identical terminal
        # evidence.
        output_dir_b = tmp_path / "out_b"
        run_validation_module.run_validation(
            validation_config_path=policy_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=output_dir_b,
        )
        for name in report_names:
            assert (output_dir_a / name).read_bytes() == (output_dir_b / name).read_bytes()

    def test_late_fold_nonbaseline_terminal_purges_earlier_fold_evidence(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Task 8 P2-1 remediation: a nonbaseline candidate that earned real
        (never-selected-as-winner) inner-validation evidence in an earlier
        outer fold, but only proves candidate-wide capital-safety terminal
        in a later fold's own independent wave-2 evaluation of the identical
        candidate, must never leave that earlier fold's own now-falsified
        evidence behind in the campaign catalog, that fold's own selection
        trace, or the accumulated receipts -- while the strategy itself
        (its own baseline survives every fold) still reaches an ordinary
        verdict, and the unrelated strategy is untouched."""
        import scripts.run_validation as run_validation_module
        from tradebot.backtest.validation_models import (
            ParameterCandidate,
            ValidationFold,
            _parameter_candidate_hash,
        )

        anchor = datetime(2021, 1, 4, tzinfo=UTC)

        def _shift(months: int) -> datetime:
            return run_validation_module._shift_months(anchor, months)

        fold0 = ValidationFold(
            index=0,
            kind="outer_oos",
            train_start=anchor,
            train_end=_shift(2),
            score_start=_shift(2),
            score_end=_shift(3),
        )
        fold1 = ValidationFold(
            index=1,
            kind="outer_oos",
            train_start=anchor,
            train_end=_shift(3),
            score_start=_shift(3),
            score_end=_shift(4),
        )
        holdout = ValidationFold(
            index=2,
            kind="final_holdout",
            train_start=anchor,
            train_end=_shift(4),
            score_start=_shift(4),
            score_end=_shift(4) + timedelta(days=5),
        )
        fixed_folds = (fold0, fold1, holdout)
        monkeypatch.setattr(
            run_validation_module,
            "plan_walk_forward_folds",
            lambda manifest, policy: fixed_folds,
        )

        target_parameter_values = (
            ("entry_threshold_sigma", "1.6"),
            ("moving_average_period", "20"),
            ("stop_atr_multiple", "2.0"),
            ("stop_atr_period", "14"),
        )
        target_candidate = ParameterCandidate(
            strategy_type="mean_reversion",
            parameter_values=target_parameter_values,
            candidate_hash=_parameter_candidate_hash("mean_reversion", target_parameter_values),
        )

        real_plan_fold_expansion_wave = run_validation_module._plan_fold_expansion_wave

        def _fake_plan_fold_expansion_wave(
            strategy, policy, baseline_evidence, *, has_control_activation=False
        ):
            if strategy.name == "spy_mean_reversion":
                return (target_candidate,)
            return real_plan_fold_expansion_wave(
                strategy, policy, baseline_evidence, has_control_activation=has_control_activation
            )

        monkeypatch.setattr(
            run_validation_module, "_plan_fold_expansion_wave", _fake_plan_fold_expansion_wave
        )

        fold1_sha = run_validation_module._fold_sha256(fold1)

        def _fake_run_batch(runner, output_dir, requests):
            receipts = []
            verified = {}
            ineligibilities = []
            for request in requests:
                key = request.run_key
                if (
                    key.strategy_name == "spy_mean_reversion"
                    and key.candidate_hash == target_candidate.candidate_hash
                    and key.fold_sha256 == fold1_sha
                ):
                    ineligibilities.append(_build_ineligibility_for_run_key(key))
                    continue
                receipts.append(
                    ValidationRunReceipt(
                        run_key=key, run_dir=Path("runs") / key.digest, result_hash="f" * 64
                    )
                )
                if key.candidate_hash == target_candidate.candidate_hash:
                    # Real, but strictly weaker than baseline -- never a
                    # fold's own selected winner.
                    verified[key.digest] = _fake_verified_artifacts(
                        net_profit="10",
                        trade_count=5,
                        profit_factor="1.05",
                        drawdown_fraction="0.05",
                    )
                else:
                    verified[key.digest] = _fake_verified_artifacts(
                        net_profit="1000",
                        trade_count=20,
                        profit_factor="1.5",
                        drawdown_fraction="0.02",
                    )
            return tuple(receipts), verified, tuple(ineligibilities)

        captured: dict[str, object] = {}

        def _recording_write_phase9_reports(output_dir, **kwargs):
            captured.update(kwargs)
            return ()

        monkeypatch.setattr(run_validation_module, "_run_batch", _fake_run_batch)
        monkeypatch.setattr(
            run_validation_module, "write_phase9_reports", _recording_write_phase9_reports
        )

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        runtime_config_dir = _two_strategy_runtime_config_dir(tmp_path)
        policy_path = tmp_path / "validation.yaml"
        policy_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")

        run_validation_module.run_validation(
            validation_config_path=policy_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "out",
        )

        # The strategy itself survives (its own baseline was never
        # affected) -- it still reaches an ordinary verdict.
        verdict_names = {v.strategy_name for v in captured["verdicts"]}
        assert "spy_mean_reversion" in verdict_names
        assert "btc_momentum_breakout" in verdict_names

        # The purged candidate never appears in the campaign catalog.
        spy_candidates = captured["candidates_by_strategy"]["spy_mean_reversion"]
        assert target_candidate.candidate_hash not in {c.candidate_hash for c in spy_candidates}

        # Nor in any accumulated receipt for this strategy (fold 0's own
        # real, now-falsified inner-validation receipt is purged too).
        assert all(
            r.run_key.candidate_hash != target_candidate.candidate_hash
            for r in captured["receipts"]
            if r.run_key.strategy_name == "spy_mean_reversion"
        )

        # Nor in fold 0's own selection trace (the earlier fold that
        # genuinely evaluated it before the defect was known).
        spy_trace = next(
            entry
            for entry in captured["selection_trace"]
            if entry["strategy_name"] == "spy_mean_reversion"
        )
        for fold_entry in spy_trace["outer_folds"]:
            assert all(
                candidate["candidate_hash"] != target_candidate.candidate_hash
                for candidate in fold_entry["candidates"]
            )

        # The unrelated strategy's own candidates/receipts are untouched.
        assert "btc_momentum_breakout" in captured["candidates_by_strategy"]

        # The late-discovered ineligibility itself is still reported.
        ineligibilities = captured["ineligibilities"]
        assert any(
            i.run_key.strategy_name == "spy_mean_reversion"
            and i.candidate_hash == target_candidate.candidate_hash
            for i in ineligibilities
        )

    def test_late_fold_prior_winner_terminal_disqualifies_the_whole_strategy(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Phase 9 P2-2 remediation: unlike the sibling test above (a
        candidate that never won any fold), this candidate genuinely wins
        fold 0's own inner-validation selection -- it is fold 0's own real
        `selected_candidate_hash` -- and only proves candidate-wide
        capital-safety terminal later, in fold 1's own independent
        evaluation of the identical candidate. The entire strategy must
        become terminal (never reselected onto a substitute winner for fold
        0, never silently kept alive with a different candidate); the
        unrelated strategy still reaches an ordinary verdict."""
        import scripts.run_validation as run_validation_module
        from tradebot.backtest.validation_models import (
            ParameterCandidate,
            ValidationFold,
            _parameter_candidate_hash,
        )

        anchor = datetime(2021, 1, 4, tzinfo=UTC)

        def _shift(months: int) -> datetime:
            return run_validation_module._shift_months(anchor, months)

        fold0 = ValidationFold(
            index=0,
            kind="outer_oos",
            train_start=anchor,
            train_end=_shift(2),
            score_start=_shift(2),
            score_end=_shift(3),
        )
        fold1 = ValidationFold(
            index=1,
            kind="outer_oos",
            train_start=anchor,
            train_end=_shift(3),
            score_start=_shift(3),
            score_end=_shift(4),
        )
        holdout = ValidationFold(
            index=2,
            kind="final_holdout",
            train_start=anchor,
            train_end=_shift(4),
            score_start=_shift(4),
            score_end=_shift(4) + timedelta(days=5),
        )
        fixed_folds = (fold0, fold1, holdout)
        monkeypatch.setattr(
            run_validation_module,
            "plan_walk_forward_folds",
            lambda manifest, policy: fixed_folds,
        )

        target_parameter_values = (
            ("entry_threshold_sigma", "1.6"),
            ("moving_average_period", "20"),
            ("stop_atr_multiple", "2.0"),
            ("stop_atr_period", "14"),
        )
        target_candidate = ParameterCandidate(
            strategy_type="mean_reversion",
            parameter_values=target_parameter_values,
            candidate_hash=_parameter_candidate_hash("mean_reversion", target_parameter_values),
        )

        real_plan_fold_expansion_wave = run_validation_module._plan_fold_expansion_wave

        def _fake_plan_fold_expansion_wave(
            strategy, policy, baseline_evidence, *, has_control_activation=False
        ):
            if strategy.name == "spy_mean_reversion":
                return (target_candidate,)
            return real_plan_fold_expansion_wave(
                strategy, policy, baseline_evidence, has_control_activation=has_control_activation
            )

        monkeypatch.setattr(
            run_validation_module, "_plan_fold_expansion_wave", _fake_plan_fold_expansion_wave
        )

        fold1_sha = run_validation_module._fold_sha256(fold1)

        def _fake_run_batch(runner, output_dir, requests):
            receipts = []
            verified = {}
            ineligibilities = []
            for request in requests:
                key = request.run_key
                if (
                    key.strategy_name == "spy_mean_reversion"
                    and key.candidate_hash == target_candidate.candidate_hash
                    and key.fold_sha256 == fold1_sha
                ):
                    ineligibilities.append(_build_ineligibility_for_run_key(key))
                    continue
                receipts.append(
                    ValidationRunReceipt(
                        run_key=key, run_dir=Path("runs") / key.digest, result_hash="f" * 64
                    )
                )
                if key.candidate_hash == target_candidate.candidate_hash:
                    # Real, and strictly stronger than baseline -- this is
                    # fold 0's own genuine selected winner.
                    verified[key.digest] = _fake_verified_artifacts(
                        net_profit="2000",
                        trade_count=30,
                        profit_factor="2.0",
                        drawdown_fraction="0.01",
                    )
                else:
                    verified[key.digest] = _fake_verified_artifacts(
                        net_profit="1000",
                        trade_count=20,
                        profit_factor="1.5",
                        drawdown_fraction="0.02",
                    )
            return tuple(receipts), verified, tuple(ineligibilities)

        captured: dict[str, object] = {}

        def _recording_write_phase9_reports(output_dir, **kwargs):
            captured.update(kwargs)
            return ()

        monkeypatch.setattr(run_validation_module, "_run_batch", _fake_run_batch)
        monkeypatch.setattr(
            run_validation_module, "write_phase9_reports", _recording_write_phase9_reports
        )

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        runtime_config_dir = _two_strategy_runtime_config_dir(tmp_path)
        policy_path = tmp_path / "validation.yaml"
        policy_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")

        run_validation_module.run_validation(
            validation_config_path=policy_path,
            dataset_manifest_path=manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
            output_dir=tmp_path / "out",
        )

        # The entire strategy is terminal -- fold 0's own real winner is now
        # disqualified, so no substitute candidate is ever silently
        # reselected in its place, and this strategy carries no verdict.
        verdict_names = {v.strategy_name for v in captured["verdicts"]}
        assert "spy_mean_reversion" not in verdict_names
        assert "spy_mean_reversion" not in captured["candidates_by_strategy"]
        assert all(r.run_key.strategy_name != "spy_mean_reversion" for r in captured["receipts"])
        assert all(
            entry["strategy_name"] != "spy_mean_reversion" for entry in captured["selection_trace"]
        )

        # The unrelated strategy is entirely untouched and still reaches an
        # ordinary verdict.
        assert "btc_momentum_breakout" in verdict_names
        assert "btc_momentum_breakout" in captured["candidates_by_strategy"]

        # The late-discovered ineligibility itself is still reported, bound
        # to the exact prior-fold winner it disqualifies.
        ineligibilities = captured["ineligibilities"]
        assert any(
            i.run_key.strategy_name == "spy_mean_reversion"
            and i.candidate_hash == target_candidate.candidate_hash
            for i in ineligibilities
        )

    def test_generic_batch_error_is_whole_validation_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Safety: a generic/malformed/timeout error surfaced by the
        underlying batch runner is never caught, downgraded to a partial
        terminal outcome, or silently absorbed anywhere in this
        orchestration -- it must propagate uncaught out of `run_validation`,
        exactly like every other unexpected exception this module never
        wraps in a broad `except`."""
        import scripts.run_validation as run_validation_module
        from tradebot.backtest.validation_runner import ValidationRunError

        def _fake_run_batch_raising(runner, output_dir, requests):
            raise ValidationRunError("simulated subprocess timeout during batch execution")

        monkeypatch.setattr(run_validation_module, "_run_batch", _fake_run_batch_raising)

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        runtime_config_dir = _two_strategy_runtime_config_dir(tmp_path)
        policy_path = tmp_path / "validation.yaml"
        policy_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")

        with pytest.raises(ValidationRunError, match="simulated subprocess timeout"):
            run_validation_module.run_validation(
                validation_config_path=policy_path,
                dataset_manifest_path=manifest_path,
                runtime_config_dir=runtime_config_dir,
                backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
                output_dir=tmp_path / "out",
            )
        assert not (tmp_path / "out" / "phase9_verification_summary.json").exists()

    def test_generic_non_validation_run_exception_from_batch_is_whole_validation_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Phase 9 P3 remediation: the sibling test above only proves a
        `ValidationRunError` carrying timeout-shaped text propagates fatally
        -- this proves an entirely generic, non-`ValidationRunError`
        exception (a genuine bug, an `OSError`, anything unexpected) from
        the underlying batch runner is equally never caught, downgraded, or
        silently absorbed anywhere in this orchestration."""
        import scripts.run_validation as run_validation_module

        def _fake_run_batch_raising(runner, output_dir, requests):
            raise RuntimeError("simulated generic non-ValidationRunError batch failure")

        monkeypatch.setattr(run_validation_module, "_run_batch", _fake_run_batch_raising)

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        runtime_config_dir = _two_strategy_runtime_config_dir(tmp_path)
        policy_path = tmp_path / "validation.yaml"
        policy_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")

        with pytest.raises(RuntimeError, match="simulated generic non-ValidationRunError"):
            run_validation_module.run_validation(
                validation_config_path=policy_path,
                dataset_manifest_path=manifest_path,
                runtime_config_dir=runtime_config_dir,
                backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
                output_dir=tmp_path / "out",
            )
        assert not (tmp_path / "out" / "phase9_verification_summary.json").exists()

    def test_incomplete_batch_disposition_from_the_real_run_batch_is_whole_validation_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Phase 9 P1-2/P3 remediation: exercises the REAL `_run_batch`
        (never monkeypatched away) against an underlying `ValidationRunner.
        run` that returns a malformed/incomplete `ValidationRunBatchResult`
        -- empty receipts and empty ineligibilities for a real, non-empty
        request set. `_run_batch`'s own exact-disposition proof (every
        request has exactly one of an authenticated receipt or exact-scope
        terminal ineligibility coverage) must catch this immediately and
        raise `ValidationRunError`, which must propagate uncaught out of
        `run_validation` -- never silently treated as "every request is
        terminal" or absorbed into a partial report."""
        import scripts.run_validation as run_validation_module
        from tradebot.backtest.validation_models import ValidationRunBatchResult
        from tradebot.backtest.validation_runner import ValidationRunError, ValidationRunner

        def _fake_run(self, requests):
            return ValidationRunBatchResult()

        monkeypatch.setattr(ValidationRunner, "run", _fake_run)

        manifest_path = _build_all_five_dataset_manifest(tmp_path)
        runtime_config_dir = _two_strategy_runtime_config_dir(tmp_path)
        policy_path = tmp_path / "validation.yaml"
        policy_path.write_text(_lean_validation_policy_yaml(), encoding="utf-8")

        with pytest.raises(ValidationRunError, match="incomplete batch disposition"):
            run_validation_module.run_validation(
                validation_config_path=policy_path,
                dataset_manifest_path=manifest_path,
                runtime_config_dir=runtime_config_dir,
                backtest_config_path=DEFAULT_CONFIG_DIR / "backtest.yaml",
                output_dir=tmp_path / "out",
            )
        assert not (tmp_path / "out" / "phase9_verification_summary.json").exists()


# ---------------------------------------------------------------------------
# Phase 9 P1-2/P2 remediation: direct, deterministic unit tests of `_run_
# batch`'s own exact-disposition proof itself -- a stub `runner.run(...)`
# (never a real `ValidationRunner`/subprocess) driving `_run_batch` for one
# request at a time, so every disposition combination (durable pre-existing
# scope coverage, wrong scope coverage, and overlapping receipt+coverage) is
# exercised directly and fast, without a full `run_validation()` pass. The
# "missing coverage is fatal" case itself is already proven end to end by
# `test_incomplete_batch_disposition_from_the_real_run_batch_is_whole_
# validation_fatal` above.
# ---------------------------------------------------------------------------


def _direct_batch_request(
    tmp_path: Path,
    *,
    name_suffix: str,
    strategy_name: str = "spy_mean_reversion",
    validation_policy_sha256: str = "a" * 64,
    dataset_manifest_sha256: str = "b" * 64,
    fold_sha256: str = "c" * 64,
    candidate_hash: str = "d" * 64,
    cost_multiplier: int = 1,
    run_stage: str = "training",
    score_start: datetime | None = None,
    score_end: datetime | None = None,
):
    """One genuinely valid, self-consistent `ValidationRunRequest` for a
    direct `_run_batch` unit test -- never launched as a real subprocess (no
    test here ever calls `runner.run` for real), so its own config/data/
    runtime-config content only needs to be genuinely hashable and
    `BacktestConfig`/`BacktestRunProvenance`-loadable, not realistically
    tradeable."""
    from tradebot.backtest.artifacts import BacktestRunProvenance
    from tradebot.backtest.config import BacktestConfig
    from tradebot.backtest.validation_runner import (
        ValidationRunRequest,
        build_validation_run_key,
        hash_config_file,
        hash_materialized_data,
        hash_runtime_config_dir,
    )
    from tradebot.core.config import load_risk_config, load_settings

    inputs_dir = tmp_path / f"inputs-{name_suffix}"
    inputs_dir.mkdir()
    config_path = inputs_dir / "config.yaml"
    config_path.write_text(yaml.safe_dump({"starting_cash": "10000.00"}), encoding="utf-8")
    data_path = inputs_dir / "data.jsonl"
    data_path.write_text("{}\n", encoding="utf-8")
    runtime_dir = inputs_dir / "runtime-config"
    (runtime_dir / "strategies").mkdir(parents=True)
    (runtime_dir / "settings.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "settings.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    (runtime_dir / "risk.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "risk.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    provenance = BacktestRunProvenance(
        settings=load_settings(DEFAULT_CONFIG_DIR),
        risk_config=load_risk_config(DEFAULT_CONFIG_DIR),
        strategy_configs=(),
    )
    run_key = build_validation_run_key(
        strategy_name=strategy_name,
        validation_policy_sha256=validation_policy_sha256,
        dataset_manifest_sha256=dataset_manifest_sha256,
        fold_sha256=fold_sha256,
        candidate_hash=candidate_hash,
        backtest_config=BacktestConfig.model_validate(
            yaml.safe_load(config_path.read_text(encoding="utf-8"))
        ),
        config_sha256=hash_config_file(config_path),
        data_sha256=hash_materialized_data((data_path,)),
        runtime_config_sha256=hash_runtime_config_dir(runtime_dir),
        cost_multiplier=cost_multiplier,
        provenance=provenance,
        run_stage=run_stage,
        replay_start=_ANCHOR,
        replay_end=_ANCHOR + timedelta(days=2),
        score_start=score_start,
        score_end=score_end,
    )
    return ValidationRunRequest(
        run_key=run_key,
        config_path=config_path,
        data_paths=(data_path,),
        runtime_config_dir=runtime_dir,
        score_start=score_start,
        score_end=score_end,
    )


class TestRunBatchDirectDispositionCoverage:
    """Phase 9 P1-2/P2 remediation: direct, deterministic proofs of
    `_run_batch`'s own exact-disposition contract, one scenario at a time,
    driven by a stub `runner.run(...)` -- never a real `ValidationRunner`."""

    def test_durable_pre_existing_scope_covers_a_newly_skipped_request(
        self, tmp_path: Path
    ) -> None:
        """A candidate already durably terminal *before* this exact call
        (`ValidationRunner.run`'s own "Task 8 aggregation seam") is silently
        skipped there -- its own digest never appears in any receipt -- while
        the identical candidate's own scope is still present in this call's
        own returned `ineligibilities`, bound to a *different* triggering
        run_key (an earlier fold's own replay of the identical candidate).
        `_run_batch` must recognize this as complete, scope-based coverage,
        never as a missing disposition."""
        import scripts.run_validation as run_validation_module

        request = _direct_batch_request(tmp_path, name_suffix="new", fold_sha256="c" * 64)
        prior_terminal_request = _direct_batch_request(
            tmp_path, name_suffix="prior", fold_sha256="9" * 64
        )
        ineligibility = _build_ineligibility_for_run_key(prior_terminal_request.run_key)

        class _StubRunner:
            def run(self, requests):
                from tradebot.backtest.validation_models import ValidationRunBatchResult

                return ValidationRunBatchResult(receipts=(), ineligibilities=(ineligibility,))

        receipts, verified_by_digest, ineligibilities = run_validation_module._run_batch(
            _StubRunner(), tmp_path / "out", (request,)
        )
        assert receipts == ()
        assert request.run_key.digest not in verified_by_digest
        assert ineligibilities == (ineligibility,)

    def test_wrong_terminal_scope_is_fatal(self, tmp_path: Path) -> None:
        """An ineligibility present in the batch result, but scoped to a
        genuinely different candidate (a different `candidate_hash`, every
        other scope field identical), must never be treated as covering an
        unrelated request -- a request left with neither a receipt nor its
        own exact-scope coverage is always a fatal incomplete disposition,
        even when some other candidate's own terminal record is present."""
        import scripts.run_validation as run_validation_module
        from tradebot.backtest.validation_runner import ValidationRunError

        request = _direct_batch_request(tmp_path, name_suffix="new", candidate_hash="d" * 64)
        wrong_scope_request = _direct_batch_request(
            tmp_path, name_suffix="wrong-scope", candidate_hash="e" * 64
        )
        ineligibility = _build_ineligibility_for_run_key(wrong_scope_request.run_key)

        class _StubRunner:
            def run(self, requests):
                from tradebot.backtest.validation_models import ValidationRunBatchResult

                return ValidationRunBatchResult(receipts=(), ineligibilities=(ineligibility,))

        with pytest.raises(ValidationRunError, match="incomplete batch disposition"):
            run_validation_module._run_batch(_StubRunner(), tmp_path / "out", (request,))

    def test_request_with_both_receipt_and_terminal_coverage_is_fatal(self, tmp_path: Path) -> None:
        """A request digest that is claimed by both an authenticated receipt
        and a terminal-scope disqualification is an overlapping, never-
        exactly-one disposition -- `_run_batch` must refuse it as a fatal
        orchestration defect, never silently prefer the receipt or the
        disqualification."""
        import scripts.run_validation as run_validation_module
        from tradebot.backtest.validation_runner import ValidationRunError

        request = _direct_batch_request(tmp_path, name_suffix="new", fold_sha256="c" * 64)
        same_scope_other_fold = _direct_batch_request(
            tmp_path, name_suffix="same-scope-other-fold", fold_sha256="9" * 64
        )
        ineligibility = _build_ineligibility_for_run_key(same_scope_other_fold.run_key)
        receipt = ValidationRunReceipt(
            run_key=request.run_key,
            run_dir=Path("runs") / request.run_key.digest,
            result_hash="f" * 64,
        )

        class _StubRunner:
            def run(self, requests):
                from tradebot.backtest.validation_models import ValidationRunBatchResult

                return ValidationRunBatchResult(
                    receipts=(receipt,), ineligibilities=(ineligibility,)
                )

        with pytest.raises(ValidationRunError, match="both an authenticated receipt"):
            run_validation_module._run_batch(_StubRunner(), tmp_path / "out", (request,))


# ---------------------------------------------------------------------------
# Final-holdout pre-execution marker: immediately before the first final-
# holdout child/subprocess can touch its first holdout bar, a canonical
# immutable marker must be atomically published under the existing holdout
# registry namespace, bound to dataset canonical identity, seal SHA-256,
# exact run_key_digest, engine_version, strategy, cost multiplier, fold/
# window, and a UTC timestamp. An identical-immutable-field resubmission is
# an idempotent resume; a conflicting marker refuses before any runner call.
# ---------------------------------------------------------------------------


def _direct_final_holdout_request(tmp_path: Path, *, name_suffix: str, **overrides):
    overrides.setdefault("run_stage", "final_holdout")
    overrides.setdefault("score_start", _ANCHOR + timedelta(hours=1))
    overrides.setdefault("score_end", _ANCHOR + timedelta(days=1))
    return _direct_batch_request(tmp_path, name_suffix=name_suffix, **overrides)


class TestFinalHoldoutPreExecutionMarker:
    def test_marker_path_is_deterministic_and_nested_under_manifest_and_seal(self) -> None:
        import scripts.run_validation as run_validation_module

        path_a = run_validation_module._holdout_pre_execution_marker_path(
            "a" * 64, "b" * 64, "c" * 64
        )
        path_b = run_validation_module._holdout_pre_execution_marker_path(
            "a" * 64, "b" * 64, "c" * 64
        )
        assert path_a == path_b
        assert path_a.name == "c" * 64 + ".json"
        assert path_a.parent.name == "b" * 64
        assert path_a.parent.parent.name == "a" * 64 + ".pre-execution"

    def test_first_publish_writes_a_marker_with_every_required_immutable_field(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="holdout")
        seal_sha256 = "e" * 64
        run_validation_module._publish_holdout_pre_execution_marker(
            manifest_sha256=request.run_key.dataset_manifest_sha256,
            seal_sha256=seal_sha256,
            run_key=request.run_key,
        )
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            request.run_key.dataset_manifest_sha256, seal_sha256, request.run_key.digest
        )
        payload = json.loads(marker_path.read_text(encoding="utf-8"))
        assert payload["dataset_manifest_sha256"] == request.run_key.dataset_manifest_sha256
        assert payload["seal_sha256"] == seal_sha256
        assert payload["run_key_digest"] == request.run_key.digest
        assert payload["engine_version"] == request.run_key.engine_version
        assert payload["strategy_name"] == request.run_key.strategy_name
        assert payload["cost_multiplier"] == request.run_key.cost_multiplier
        assert payload["fold_sha256"] == request.run_key.fold_sha256
        assert payload["score_start"] == request.run_key.score_start.isoformat()
        assert payload["score_end"] == request.run_key.score_end.isoformat()
        published_at = datetime.fromisoformat(payload["published_at_utc"])
        assert published_at.tzinfo is not None
        assert str(tmp_path).encode("utf-8") not in marker_path.read_bytes()

    def test_identical_resubmission_is_an_idempotent_resume(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="holdout")
        seal_sha256 = "e" * 64
        run_validation_module._publish_holdout_pre_execution_marker(
            manifest_sha256=request.run_key.dataset_manifest_sha256,
            seal_sha256=seal_sha256,
            run_key=request.run_key,
        )
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            request.run_key.dataset_manifest_sha256, seal_sha256, request.run_key.digest
        )
        first_bytes = marker_path.read_bytes()

        run_validation_module._publish_holdout_pre_execution_marker(
            manifest_sha256=request.run_key.dataset_manifest_sha256,
            seal_sha256=seal_sha256,
            run_key=request.run_key,
        )
        assert marker_path.read_bytes() == first_bytes

    def test_conflicting_existing_marker_refuses_before_any_runner_call(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="holdout")
        manifest_sha256 = request.run_key.dataset_manifest_sha256
        seal_sha256 = "e" * 64
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        # Plant a tampered marker at the exact same registry slot -- agreeing
        # on every field except engine_version -- simulating a corrupted or
        # otherwise-conflicting pre-existing marker at this exact digest slot.
        tampered = run_validation_module._holdout_pre_execution_marker_identity(
            manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
        )
        tampered["engine_version"] = "9" * 64
        tampered["published_at_utc"] = "2021-01-01T00:00:00+00:00"
        checked_path = run_validation_module._checked_registry_file_path(
            marker_path, create_parents=True
        )
        run_validation_module._atomic_create_once(
            checked_path, run_validation_module._canonical_json_bytes(tampered)
        )

        with pytest.raises(RunValidationInputError, match="conflicting"):
            run_validation_module._publish_holdout_pre_execution_marker(
                manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
            )

    def test_injected_failure_before_atomic_marker_publish_leaves_no_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="holdout")
        manifest_sha256 = request.run_key.dataset_manifest_sha256
        seal_sha256 = "e" * 64
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        real_link = run_validation_module.os.link

        def _failing_link(*_args, **_kwargs):
            raise OSError("injected crash before atomic marker publish")

        monkeypatch.setattr(run_validation_module.os, "link", _failing_link)
        with pytest.raises(OSError, match="injected crash"):
            run_validation_module._publish_holdout_pre_execution_marker(
                manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
            )
        assert not marker_path.exists()
        assert list(marker_path.parent.glob("*.tmp")) == []

        monkeypatch.setattr(run_validation_module.os, "link", real_link)
        run_validation_module._publish_holdout_pre_execution_marker(
            manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
        )
        assert marker_path.is_file()

    def test_marker_is_published_before_run_batch_is_ever_called(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The exact "immediately before the first final-holdout child/
        subprocess can touch its first holdout bar" proof: by the moment
        `_run_batch` (the only call site that ever hands a request to
        `ValidationRunner`/a real subprocess) is invoked, every pending
        request's own marker must already be durably on disk."""
        import scripts.run_validation as run_validation_module

        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="holdout")
        manifest_sha256 = request.run_key.dataset_manifest_sha256
        seal_sha256 = "e" * 64
        calls: list[str] = []

        real_publish = run_validation_module._publish_holdout_pre_execution_marker

        def _recording_publish(**kwargs):
            calls.append("marker")
            return real_publish(**kwargs)

        def _recording_run_batch(runner, output_dir, requests):
            calls.append("run_batch")
            marker_path = run_validation_module._holdout_pre_execution_marker_path(
                manifest_sha256, seal_sha256, request.run_key.digest
            )
            assert marker_path.is_file()
            return (), {}, ()

        monkeypatch.setattr(
            run_validation_module, "_publish_holdout_pre_execution_marker", _recording_publish
        )
        monkeypatch.setattr(run_validation_module, "_run_batch", _recording_run_batch)

        class _StubRunner:
            def run(self, requests):
                raise AssertionError("real runner.run must never be called by this stub path")

        run_validation_module._run_or_resume_holdout(
            _StubRunner(),
            tmp_path / "out",
            (request,),
            manifest_sha256=manifest_sha256,
            seal_sha256=seal_sha256,
        )
        assert calls == ["marker", "run_batch"]

    @staticmethod
    def _plant_raw_pre_execution_marker(run_validation_module, path: Path, data: bytes) -> None:
        checked_path = run_validation_module._checked_registry_file_path(path, create_parents=True)
        run_validation_module._atomic_create_once(checked_path, data)

    def test_manifest_sha256_mismatch_refuses_before_any_filesystem_mutation(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="holdout")
        mismatched_manifest_sha256 = "f" * 64
        assert mismatched_manifest_sha256 != request.run_key.dataset_manifest_sha256

        with pytest.raises(RunValidationInputError, match="dataset_manifest_sha256"):
            run_validation_module._publish_holdout_pre_execution_marker(
                manifest_sha256=mismatched_manifest_sha256,
                seal_sha256="e" * 64,
                run_key=request.run_key,
            )
        assert list((tmp_path / "registry").iterdir()) == []

    def test_non_final_holdout_run_stage_refuses_before_any_filesystem_mutation(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_batch_request(
            tmp_path,
            name_suffix="outer-oos",
            run_stage="outer_oos",
            score_start=_ANCHOR + timedelta(hours=1),
            score_end=_ANCHOR + timedelta(days=1),
        )
        seal_sha256 = "e" * 64

        with pytest.raises(RunValidationInputError, match="final_holdout"):
            run_validation_module._publish_holdout_pre_execution_marker(
                manifest_sha256=request.run_key.dataset_manifest_sha256,
                seal_sha256=seal_sha256,
                run_key=request.run_key,
            )
        assert list((tmp_path / "registry").iterdir()) == []

    def test_existing_marker_with_an_extra_key_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="holdout")
        manifest_sha256 = request.run_key.dataset_manifest_sha256
        seal_sha256 = "e" * 64
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        identity = run_validation_module._holdout_pre_execution_marker_identity(
            manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
        )
        payload = dict(identity)
        payload["published_at_utc"] = "2021-01-01T00:00:00+00:00"
        payload["unexpected_extra_field"] = "surprise"
        self._plant_raw_pre_execution_marker(
            run_validation_module,
            marker_path,
            run_validation_module._canonical_json_bytes(payload),
        )

        with pytest.raises(RunValidationInputError, match="conflicting"):
            run_validation_module._publish_holdout_pre_execution_marker(
                manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
            )

    def test_existing_marker_missing_published_at_utc_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="holdout")
        manifest_sha256 = request.run_key.dataset_manifest_sha256
        seal_sha256 = "e" * 64
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        identity = run_validation_module._holdout_pre_execution_marker_identity(
            manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
        )
        self._plant_raw_pre_execution_marker(
            run_validation_module,
            marker_path,
            run_validation_module._canonical_json_bytes(dict(identity)),
        )

        with pytest.raises(RunValidationInputError, match="conflicting"):
            run_validation_module._publish_holdout_pre_execution_marker(
                manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
            )

    def test_existing_marker_with_malformed_published_at_utc_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="holdout")
        manifest_sha256 = request.run_key.dataset_manifest_sha256
        seal_sha256 = "e" * 64
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        identity = run_validation_module._holdout_pre_execution_marker_identity(
            manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
        )
        payload = dict(identity)
        payload["published_at_utc"] = "not-a-timestamp"
        self._plant_raw_pre_execution_marker(
            run_validation_module,
            marker_path,
            run_validation_module._canonical_json_bytes(payload),
        )

        with pytest.raises(RunValidationInputError, match="conflicting"):
            run_validation_module._publish_holdout_pre_execution_marker(
                manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
            )

    def test_existing_marker_with_non_utc_published_at_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="holdout")
        manifest_sha256 = request.run_key.dataset_manifest_sha256
        seal_sha256 = "e" * 64
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        identity = run_validation_module._holdout_pre_execution_marker_identity(
            manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
        )
        payload = dict(identity)
        payload["published_at_utc"] = "2021-01-01T00:00:00+05:00"
        self._plant_raw_pre_execution_marker(
            run_validation_module,
            marker_path,
            run_validation_module._canonical_json_bytes(payload),
        )

        with pytest.raises(RunValidationInputError, match="conflicting"):
            run_validation_module._publish_holdout_pre_execution_marker(
                manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
            )

    def test_existing_marker_with_noncanonical_bytes_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="holdout")
        manifest_sha256 = request.run_key.dataset_manifest_sha256
        seal_sha256 = "e" * 64
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        identity = run_validation_module._holdout_pre_execution_marker_identity(
            manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
        )
        payload = dict(identity)
        payload["published_at_utc"] = "2021-01-01T00:00:00+00:00"
        noncanonical_bytes = (json.dumps(payload, indent=2, sort_keys=False) + "\n").encode("utf-8")
        assert noncanonical_bytes != run_validation_module._canonical_json_bytes(payload)
        self._plant_raw_pre_execution_marker(run_validation_module, marker_path, noncanonical_bytes)

        with pytest.raises(RunValidationInputError, match="conflicting"):
            run_validation_module._publish_holdout_pre_execution_marker(
                manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
            )


# ---------------------------------------------------------------------------
# Codex finding remediation: `_run_or_resume_holdout_locked` must never
# accept an existing completion -- and must never materialize its frozen
# artifacts into the caller's output tree -- without an already-existing,
# exact-identity, valid-UTC canonical pre-execution marker. A missing,
# malformed, non-canonical, non-UTC, or identity-conflicting marker always
# refuses before `_materialize_frozen_holdout_artifacts` is ever called, and
# this validation is strictly read-only: it never creates or backfills a
# missing marker for an already-completed run.
# ---------------------------------------------------------------------------


class TestFinalHoldoutCompletionRequiresPreExecutionMarker:
    @staticmethod
    def _plant_raw_completion(run_validation_module, path: Path) -> None:
        checked_path = run_validation_module._checked_registry_file_path(path, create_parents=True)
        run_validation_module._atomic_create_once(checked_path, b'{"stub": "completion"}')

    def _setup(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="holdout")
        manifest_sha256 = request.run_key.dataset_manifest_sha256
        seal_sha256 = "e" * 64
        completion_path = run_validation_module._holdout_completion_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        self._plant_raw_completion(run_validation_module, completion_path)

        receipt = ValidationRunReceipt(
            run_key=request.run_key,
            run_dir=Path("runs") / request.run_key.digest,
            result_hash="f" * 64,
        )
        summary = {"net_profit": "0"}
        artifact_files = {"manifest.json": b"{}"}

        def _fake_load_holdout_completion(_path, *, request, seal_sha256):
            return receipt, summary, artifact_files

        monkeypatch.setattr(
            run_validation_module, "_load_holdout_completion", _fake_load_holdout_completion
        )
        materialize_calls: list[Path] = []

        def _fake_materialize(output_dir, *, receipt, artifact_files):
            materialize_calls.append(output_dir)

        monkeypatch.setattr(
            run_validation_module, "_materialize_frozen_holdout_artifacts", _fake_materialize
        )

        class _StubRunner:
            def run(self, requests):
                raise AssertionError(
                    "resume of an already-completed request must never call the real runner"
                )

        return (
            run_validation_module,
            request,
            manifest_sha256,
            seal_sha256,
            materialize_calls,
            _StubRunner(),
        )

    def test_completed_resume_with_missing_marker_refuses_before_materialization(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        run_validation_module, request, manifest_sha256, seal_sha256, materialize_calls, runner = (
            self._setup(tmp_path, monkeypatch)
        )

        with pytest.raises(RunValidationInputError, match="pre-execution marker"):
            run_validation_module._run_or_resume_holdout_locked(
                runner,
                tmp_path / "out",
                (request,),
                manifest_sha256=manifest_sha256,
                seal_sha256=seal_sha256,
            )
        assert materialize_calls == []

    def test_completed_resume_with_malformed_marker_refuses_before_materialization(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        run_validation_module, request, manifest_sha256, seal_sha256, materialize_calls, runner = (
            self._setup(tmp_path, monkeypatch)
        )
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        checked_marker_path = run_validation_module._checked_registry_file_path(
            marker_path, create_parents=True
        )
        run_validation_module._atomic_create_once(checked_marker_path, b"not-json-at-all")

        with pytest.raises(RunValidationInputError, match="pre-execution marker"):
            run_validation_module._run_or_resume_holdout_locked(
                runner,
                tmp_path / "out",
                (request,),
                manifest_sha256=manifest_sha256,
                seal_sha256=seal_sha256,
            )
        assert materialize_calls == []

    def test_completed_resume_with_noncanonical_marker_refuses_before_materialization(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        run_validation_module, request, manifest_sha256, seal_sha256, materialize_calls, runner = (
            self._setup(tmp_path, monkeypatch)
        )
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        identity = run_validation_module._holdout_pre_execution_marker_identity(
            manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
        )
        payload = dict(identity)
        payload["published_at_utc"] = "2021-01-01T00:00:00+00:00"
        noncanonical_bytes = (json.dumps(payload, indent=2, sort_keys=False) + "\n").encode("utf-8")
        assert noncanonical_bytes != run_validation_module._canonical_json_bytes(payload)
        checked_marker_path = run_validation_module._checked_registry_file_path(
            marker_path, create_parents=True
        )
        run_validation_module._atomic_create_once(checked_marker_path, noncanonical_bytes)

        with pytest.raises(RunValidationInputError, match="conflicting"):
            run_validation_module._run_or_resume_holdout_locked(
                runner,
                tmp_path / "out",
                (request,),
                manifest_sha256=manifest_sha256,
                seal_sha256=seal_sha256,
            )
        assert materialize_calls == []

    def test_completed_resume_with_non_utc_marker_refuses_before_materialization(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        run_validation_module, request, manifest_sha256, seal_sha256, materialize_calls, runner = (
            self._setup(tmp_path, monkeypatch)
        )
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        identity = run_validation_module._holdout_pre_execution_marker_identity(
            manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
        )
        payload = dict(identity)
        payload["published_at_utc"] = "2021-01-01T00:00:00+05:00"
        checked_marker_path = run_validation_module._checked_registry_file_path(
            marker_path, create_parents=True
        )
        run_validation_module._atomic_create_once(
            checked_marker_path, run_validation_module._canonical_json_bytes(payload)
        )

        with pytest.raises(RunValidationInputError, match="conflicting"):
            run_validation_module._run_or_resume_holdout_locked(
                runner,
                tmp_path / "out",
                (request,),
                manifest_sha256=manifest_sha256,
                seal_sha256=seal_sha256,
            )
        assert materialize_calls == []

    def test_completed_resume_with_conflicting_marker_refuses_before_materialization(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        run_validation_module, request, manifest_sha256, seal_sha256, materialize_calls, runner = (
            self._setup(tmp_path, monkeypatch)
        )
        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        identity = run_validation_module._holdout_pre_execution_marker_identity(
            manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
        )
        payload = dict(identity)
        payload["engine_version"] = "9" * 64
        payload["published_at_utc"] = "2021-01-01T00:00:00+00:00"
        checked_marker_path = run_validation_module._checked_registry_file_path(
            marker_path, create_parents=True
        )
        run_validation_module._atomic_create_once(
            checked_marker_path, run_validation_module._canonical_json_bytes(payload)
        )

        with pytest.raises(RunValidationInputError, match="conflicting"):
            run_validation_module._run_or_resume_holdout_locked(
                runner,
                tmp_path / "out",
                (request,),
                manifest_sha256=manifest_sha256,
                seal_sha256=seal_sha256,
            )
        assert materialize_calls == []

    def test_completed_resume_with_manifest_sha256_argument_mismatch_refuses_before_materialization(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """`_require_existing_holdout_pre_execution_marker` is shared by the
        marker publisher (which already refuses a `manifest_sha256` argument
        that disagrees with `run_key.dataset_manifest_sha256`, before any
        filesystem mutation) and by completed-run resume inside
        `_run_or_resume_holdout_locked`. A caller that resumes with a
        `manifest_sha256` argument disagreeing with the completed run's own
        `run_key.dataset_manifest_sha256` must be refused too -- before
        `_load_holdout_completion` or `_materialize_frozen_holdout_artifacts`
        ever runs -- even when a canonical, well-formed marker happens to
        exist under that wrong manifest namespace."""
        import scripts.run_validation as run_validation_module

        (tmp_path / "registry").mkdir(parents=True)
        monkeypatch.setattr(
            run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", tmp_path / "registry"
        )
        request = _direct_final_holdout_request(tmp_path, name_suffix="manifest-mismatch")
        wrong_manifest_sha256 = "9" * 64
        assert wrong_manifest_sha256 != request.run_key.dataset_manifest_sha256
        seal_sha256 = "e" * 64

        completion_path = run_validation_module._holdout_completion_path(
            wrong_manifest_sha256, seal_sha256, request.run_key.digest
        )
        self._plant_raw_completion(run_validation_module, completion_path)

        marker_path = run_validation_module._holdout_pre_execution_marker_path(
            wrong_manifest_sha256, seal_sha256, request.run_key.digest
        )
        identity = run_validation_module._holdout_pre_execution_marker_identity(
            manifest_sha256=wrong_manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
        )
        payload = dict(identity)
        payload["published_at_utc"] = "2021-01-01T00:00:00+00:00"
        checked_marker_path = run_validation_module._checked_registry_file_path(
            marker_path, create_parents=True
        )
        run_validation_module._atomic_create_once(
            checked_marker_path, run_validation_module._canonical_json_bytes(payload)
        )

        load_calls: list[Path] = []

        def _fake_load_holdout_completion(path, *, request, seal_sha256):
            load_calls.append(path)
            raise AssertionError("must never load a completion behind a mismatched manifest")

        monkeypatch.setattr(
            run_validation_module, "_load_holdout_completion", _fake_load_holdout_completion
        )
        materialize_calls: list[Path] = []

        def _fake_materialize(output_dir, *, receipt, artifact_files):
            materialize_calls.append(output_dir)

        monkeypatch.setattr(
            run_validation_module, "_materialize_frozen_holdout_artifacts", _fake_materialize
        )

        class _StubRunner:
            def run(self, requests):
                raise AssertionError(
                    "resume of an already-completed request must never call the real runner"
                )

        with pytest.raises(RunValidationInputError, match="dataset_manifest_sha256"):
            run_validation_module._run_or_resume_holdout_locked(
                _StubRunner(),
                tmp_path / "out",
                (request,),
                manifest_sha256=wrong_manifest_sha256,
                seal_sha256=seal_sha256,
            )
        assert load_calls == []
        assert materialize_calls == []

    def test_completed_resume_with_valid_marker_and_completion_is_accepted(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        run_validation_module, request, manifest_sha256, seal_sha256, materialize_calls, runner = (
            self._setup(tmp_path, monkeypatch)
        )
        run_validation_module._publish_holdout_pre_execution_marker(
            manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=request.run_key
        )

        receipts, summaries, ineligibilities = run_validation_module._run_or_resume_holdout_locked(
            runner,
            tmp_path / "out",
            (request,),
            manifest_sha256=manifest_sha256,
            seal_sha256=seal_sha256,
        )

        assert [receipt.run_key.digest for receipt in receipts] == [request.run_key.digest]
        assert summaries[request.run_key.digest] == {"net_profit": "0"}
        assert ineligibilities == ()
        assert materialize_calls == [tmp_path / "out"]
