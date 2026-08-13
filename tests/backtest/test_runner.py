"""Tests for tradebot.backtest.runner (Task 8): `run_backtest(config_path,
data_paths, output_dir)` and the `scripts/run_backtest.py` CLI wrapper over
it.

Deliberately avoids importing `tradebot.data.feed`/`tradebot.backtest.feed`/
`tradebot.strategies.base.build_strategies_from_config`'s own transitive
`tradebot.core.calendar` chain wherever a direct `Bar`/`Timeframe`
construction will do -- this repository's current Windows/Python 3.14 test
environment is missing `tzdata` (see `runner.py`'s own module docstring and
`tests/test_engine.py`'s identical documented reason).

Every scenario under `config/strategies/*.yaml` is committed `enabled:
false` (pending Gate A) -- these tests never flip that (a real
production-relevant config change, forbidden here); the "one matched
strategy" / "more than one matched strategy" scenarios instead monkeypatch
`tradebot.backtest.runner.build_strategies_from_config` with locally-defined
fake `Strategy` instances, never the real committed registry. Those fake
strategies never emit a Signal, so they never exercise the real
`AdmissionStore`-backed strategy resolver (Task 9) -- that is proven
separately by `tests/test_admission_store.py`'s own
`resolve_strategy_id_for_client_order_id` tests and
`tests/backtest/test_all_strategies_e2e.py`.
"""

from __future__ import annotations

import json
import shutil
import tempfile
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml
from pydantic import BaseModel

import tradebot.backtest.runner as runner_module
from scripts.run_backtest import main as cli_main
from tradebot.backtest.artifacts import BacktestRunProvenance, build_run_id
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.costs import CommissionSchedule, CompositeCostModel
from tradebot.backtest.execution import SimulatedExecutionHandler
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.backtest.runner import (
    RunBacktestInputError,
    _build_strategy_resolver,
    _copy_exact_bytes,
    _ReplayClock,
    _snapshot_data_paths,
    _snapshot_runtime_config_dir,
    run_backtest,
)
from tradebot.core.atr_evidence import ATR_EVIDENCE_SCHEMA_VERSION, AtrEvidence
from tradebot.core.config import (
    DEFAULT_CONFIG_DIR,
    load_risk_config,
    load_settings,
    load_strategy_configs,
)
from tradebot.core.identity import build_atr_evidence_identity, build_atr_evidence_stable_identity
from tradebot.core.models import Bar, Signal, SignalAction
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission.phase7d_capital_control_store import Phase7DCapitalControlStore
from tradebot.execution.admission.risk_context_service import RiskContextService
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.admission_gateway import AdmissionExecutionGateway
from tradebot.strategies.base import Strategy

NOW = datetime(2026, 1, 2, 14, 30, tzinfo=UTC)
_TF = Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)

EXPECTED_ARTIFACT_NAMES = frozenset(
    {
        "config.json",
        "equity_curve.jsonl",
        "execution_results.jsonl",
        "metrics.json",
        "provenance.json",
        "round_trip_trades.jsonl",
        "strategy_comparison.json",
        "manifest.json",
    }
)


@pytest.fixture(autouse=True)
def _reset_risk_context_service():
    """RiskContextService is a deliberate process-wide singleton (see
    runner.py's own module docstring) -- every test that calls
    `run_backtest`/the CLI must reset it afterward, mirroring
    tests/test_engine.py's identical autouse fixture, or the next test in
    this file (or this process) would see a stale bootstrap."""
    yield
    RiskContextService._reset_for_testing()


# ---------------------------------------------------------------------------
# Fixture builders
# ---------------------------------------------------------------------------


class _NoopParameters(BaseModel):
    pass


class _AtrParameters(BaseModel):
    atr_period: int = 2


class _CountingStrategy(Strategy):
    """A minimal concrete Strategy that never emits a Signal, but records
    how many times `on_bar` was genuinely invoked -- proves run_backtest
    actually wired a matched strategy into the engine, without depending on
    a real admitted entry (Task 8's own documented scope boundary; a real
    admitted entry is Task 9's scope)."""

    def __init__(self, strategy_id: str, symbol: str) -> None:
        super().__init__(strategy_id, symbol, _TF, _NoopParameters())
        self.calls = 0

    def on_bar(self, bar: Bar) -> list[Signal]:
        if self._advance(bar):
            self.calls += 1
        return []


class _RecordingStrategy(Strategy):
    """A minimal concrete Strategy that never emits a Signal, but records
    the exact `bar.close` of every bar genuinely dispatched to it -- used
    by the Task 9 TOCTOU snapshot-integrity tests below to prove the
    engine actually processed the pre-mutation bar content, never a value
    written to the original data file after this run's own snapshot
    already captured it."""

    def __init__(self, strategy_id: str, symbol: str) -> None:
        super().__init__(strategy_id, symbol, _TF, _NoopParameters())
        self.seen_closes: list[float] = []

    def on_bar(self, bar: Bar) -> list[Signal]:
        if self._advance(bar):
            self.seen_closes.append(bar.close)
        return []


class _AtrNoopStrategy(Strategy):
    def __init__(self, strategy_id: str, symbol: str, timeframe: Timeframe) -> None:
        super().__init__(strategy_id, symbol, timeframe, _AtrParameters())

    def on_bar(self, bar: Bar) -> list[Signal]:
        self._advance(bar)
        return []


def _bar_payload(
    symbol: str,
    index: int,
    *,
    timeframe: Timeframe = _TF,
    open_: float = 100.0,
    high: float = 101.0,
    low: float = 99.0,
    close: float = 100.5,
    volume: float = 1000.0,
) -> dict:
    start = NOW + timedelta(minutes=index)
    return {
        "symbol": symbol,
        "timeframe": timeframe.model_dump(mode="json"),
        "start": start.isoformat(),
        "end": (start + timedelta(minutes=1)).isoformat(),
        "open": open_,
        "high": high,
        "low": low,
        "close": close,
        "volume": volume,
    }


def _write_config(tmp_path: Path, filename: str = "config.yaml", **fields: object) -> Path:
    path = tmp_path / filename
    path.write_text(yaml.safe_dump(fields) if fields else "{}\n", encoding="utf-8")
    return path


def _write_bars(tmp_path: Path, filename: str, payloads: list[dict]) -> Path:
    path = tmp_path / filename
    path.write_text("\n".join(json.dumps(p) for p in payloads) + "\n", encoding="utf-8")
    return path


def _write_runtime_config_dir(
    tmp_path: Path,
    *,
    settings_text: str | None = None,
    risk_text: str | None = None,
) -> Path:
    """A local `runtime_config_dir` copying the real committed
    `settings.yaml`/`risk.yaml` verbatim unless overridden, with an empty
    `strategies/` subdirectory (`load_strategy_configs` tolerates zero
    files) -- for Task 9 exact-review remediation (Important 3)'s malformed
    runtime-config error-boundary tests."""
    config_dir = tmp_path / "runtime-config"
    (config_dir / "strategies").mkdir(parents=True)
    if settings_text is None:
        settings_text = (DEFAULT_CONFIG_DIR / "settings.yaml").read_text(encoding="utf-8")
    if risk_text is None:
        risk_text = (DEFAULT_CONFIG_DIR / "risk.yaml").read_text(encoding="utf-8")
    (config_dir / "settings.yaml").write_text(settings_text, encoding="utf-8")
    (config_dir / "risk.yaml").write_text(risk_text, encoding="utf-8")
    return config_dir


def _default_provenance() -> BacktestRunProvenance:
    """A real `BacktestRunProvenance` loaded from the real committed
    `config/` directory -- matches `run_backtest`'s own default
    `runtime_config_dir` for every test in this file that doesn't
    override it."""
    return BacktestRunProvenance(
        settings=load_settings(DEFAULT_CONFIG_DIR),
        risk_config=load_risk_config(DEFAULT_CONFIG_DIR),
        strategy_configs=tuple(
            sorted(load_strategy_configs(DEFAULT_CONFIG_DIR), key=lambda config: config.name)
        ),
    )


def _expected_run_id(config_path: Path, data_paths: tuple[Path, ...]) -> str:
    config = BacktestConfig.model_validate(yaml.safe_load(config_path.read_text(encoding="utf-8")))
    return build_run_id(config=config, data_paths=data_paths, provenance=_default_provenance())


# ---------------------------------------------------------------------------
# run_backtest: happy path (zero matched strategies -- the real committed
# config/strategies/*.yaml state)
# ---------------------------------------------------------------------------


class TestRunBacktestHappyPath:
    def test_zero_matched_strategies_writes_canonical_artifact_set(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path, **{"starting_cash": "10000.00"})
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", i) for i in range(3)])
        output_dir = tmp_path / "out"

        result_dir = run_backtest(str(config_path), [str(data_path)], str(output_dir))

        assert result_dir.is_dir()
        names_on_disk = {p.name for p in result_dir.iterdir()}
        assert names_on_disk == EXPECTED_ARTIFACT_NAMES

    def test_result_dir_name_equals_the_content_derived_run_id(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        output_dir = tmp_path / "out"

        result_dir = run_backtest(str(config_path), [str(data_path)], str(output_dir))

        assert result_dir.name == _expected_run_id(config_path, (data_path,))

    def test_accepts_path_objects_not_only_str(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        output_dir = tmp_path / "out"

        result_dir = run_backtest(config_path, [data_path], output_dir)

        assert result_dir.is_dir()

    def test_identical_inputs_produce_byte_identical_artifacts_in_two_output_dirs(
        self, tmp_path: Path
    ) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", i) for i in range(2)])

        dir_a = tmp_path / "out_a"
        result_a = run_backtest(str(config_path), [str(data_path)], str(dir_a))
        RiskContextService._reset_for_testing()

        dir_b = tmp_path / "somewhere" / "else" / "out_b"
        result_b = run_backtest(str(config_path), [str(data_path)], str(dir_b))

        assert result_a.name == result_b.name
        for name in EXPECTED_ARTIFACT_NAMES:
            assert (result_a / name).read_bytes() == (result_b / name).read_bytes()


# ---------------------------------------------------------------------------
# run_backtest: explicit-local-input validation (no URL, no missing file)
# ---------------------------------------------------------------------------


class TestRunBacktestInputValidation:
    def test_rejects_url_config_path(self, tmp_path: Path) -> None:
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        with pytest.raises(RunBacktestInputError, match="URL"):
            run_backtest("https://example.com/config.yaml", [str(data_path)], str(tmp_path / "out"))

    def test_rejects_url_data_path(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        with pytest.raises(RunBacktestInputError, match="URL"):
            run_backtest(str(config_path), ["s3://bucket/spy.jsonl"], str(tmp_path / "out"))

    @pytest.mark.parametrize(
        "output_dir",
        ("https://example.com/out", Path("https://example.com/out")),
        ids=("str", "path"),
    )
    def test_rejects_url_output_dir_before_snapshot_or_output(
        self, tmp_path: Path, output_dir: str | Path
    ) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        existing_names = {path.name for path in tmp_path.iterdir()}

        with patch(
            "tradebot.backtest.runner._snapshot_runtime_config_dir",
            side_effect=AssertionError("input snapshot must not start"),
        ):
            with pytest.raises(RunBacktestInputError, match="output_dir.*URL"):
                run_backtest(config_path, [data_path], output_dir)

        assert {path.name for path in tmp_path.iterdir()} == existing_names

    def test_rejects_missing_config_file(self, tmp_path: Path) -> None:
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        with pytest.raises(RunBacktestInputError):
            run_backtest(
                str(tmp_path / "does-not-exist.yaml"), [str(data_path)], str(tmp_path / "out")
            )

    def test_rejects_missing_data_file(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        with pytest.raises(RunBacktestInputError):
            run_backtest(
                str(config_path), [str(tmp_path / "does-not-exist.jsonl")], str(tmp_path / "out")
            )

    @pytest.mark.parametrize("reverse", (False, True))
    def test_rejects_cross_file_duplicate_bar_identity_before_output(
        self, tmp_path: Path, reverse: bool
    ) -> None:
        config_path = _write_config(tmp_path)
        first = _write_bars(
            tmp_path,
            "first.jsonl",
            [_bar_payload("SPY", 0, close=100, high=101, low=99)],
        )
        second = _write_bars(
            tmp_path,
            "second.jsonl",
            [_bar_payload("SPY", 0, close=110, high=111, low=99)],
        )
        data_paths = [first, second]
        if reverse:
            data_paths.reverse()
        output_dir = tmp_path / "out"

        with pytest.raises(RunBacktestInputError, match="duplicate bar identity"):
            run_backtest(config_path, data_paths, output_dir)

        assert not output_dir.exists()

    def test_rejects_empty_data_paths(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        with pytest.raises(RunBacktestInputError):
            run_backtest(str(config_path), [], str(tmp_path / "out"))

    def test_rejects_malformed_yaml_config(self, tmp_path: Path) -> None:
        config_path = tmp_path / "config.yaml"
        config_path.write_text("starting_cash: [unterminated\n", encoding="utf-8")
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        with pytest.raises(RunBacktestInputError):
            run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

    def test_rejects_non_mapping_yaml_config(self, tmp_path: Path) -> None:
        config_path = tmp_path / "config.yaml"
        config_path.write_text("- one\n- two\n", encoding="utf-8")
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        with pytest.raises(RunBacktestInputError, match="mapping"):
            run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

    def test_rejects_config_with_invalid_field_value(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path, **{"starting_cash": "-5.00"})
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        with pytest.raises(RunBacktestInputError):
            run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

    def test_rejects_malformed_json_line_in_data_file_naming_file_and_line(
        self, tmp_path: Path
    ) -> None:
        config_path = _write_config(tmp_path)
        data_path = tmp_path / "spy.jsonl"
        good = json.dumps(_bar_payload("SPY", 0))
        data_path.write_text(f"{good}\nnot-json\n", encoding="utf-8")
        with pytest.raises(RunBacktestInputError, match=r"spy\.jsonl:2"):
            run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

    def test_rejects_invalid_bar_record(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        payload = _bar_payload("SPY", 0)
        del payload["close"]
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text(json.dumps(payload) + "\n", encoding="utf-8")
        with pytest.raises(RunBacktestInputError, match="invalid Bar record"):
            run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

    # -----------------------------------------------------------------
    # Task 9 exact-review remediation (Important 3): `runtime_config_dir`'s
    # own settings/risk/strategy YAML previously had no error boundary --
    # a malformed file raised a raw `yaml.YAMLError`/pydantic
    # `ValidationError` straight out of `run_backtest`, never the typed
    # `RunBacktestInputError` every other ordinary local-input defect in
    # this class already raises.
    # -----------------------------------------------------------------

    def test_rejects_malformed_risk_yaml(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        runtime_config_dir = _write_runtime_config_dir(
            tmp_path, risk_text="risk_per_trade_pct: [unterminated\n"
        )
        with pytest.raises(RunBacktestInputError):
            run_backtest(
                str(config_path),
                [str(data_path)],
                str(tmp_path / "out"),
                runtime_config_dir=str(runtime_config_dir),
            )

    def test_rejects_malformed_settings_yaml(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        runtime_config_dir = _write_runtime_config_dir(
            tmp_path, settings_text="symbols: [unterminated\n"
        )
        with pytest.raises(RunBacktestInputError):
            run_backtest(
                str(config_path),
                [str(data_path)],
                str(tmp_path / "out"),
                runtime_config_dir=str(runtime_config_dir),
            )

    def test_rejects_risk_yaml_with_invalid_field_value(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        risk_payload = yaml.safe_load(
            (DEFAULT_CONFIG_DIR / "risk.yaml").read_text(encoding="utf-8")
        )
        risk_payload["risk_per_trade_pct"] = "not-a-number"
        runtime_config_dir = _write_runtime_config_dir(
            tmp_path, risk_text=yaml.safe_dump(risk_payload)
        )
        with pytest.raises(RunBacktestInputError):
            run_backtest(
                str(config_path),
                [str(data_path)],
                str(tmp_path / "out"),
                runtime_config_dir=str(runtime_config_dir),
            )

    def test_rejects_malformed_strategy_yaml(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        runtime_config_dir = _write_runtime_config_dir(tmp_path)
        (runtime_config_dir / "strategies" / "bad.yaml").write_text(
            "name: [unterminated\n", encoding="utf-8"
        )
        with pytest.raises(RunBacktestInputError):
            run_backtest(
                str(config_path),
                [str(data_path)],
                str(tmp_path / "out"),
                runtime_config_dir=str(runtime_config_dir),
            )


# ---------------------------------------------------------------------------
# run_backtest: strategy composition (monkeypatched, never the real
# committed enabled:false registry)
# ---------------------------------------------------------------------------


class TestRunBacktestStrategyComposition:
    def test_more_than_one_matched_strategy_is_now_supported(self, tmp_path: Path) -> None:
        """Task 9 removes the prior `RunBacktestUnsupportedError` ceiling:
        both fake strategies must be dispatched every bar their own symbol
        matches -- proven structurally here (neither ever emits a Signal,
        so this never exercises the real strategy resolver; that is proven
        separately, see this module's own docstring)."""
        config_path = _write_config(tmp_path)
        data_path = _write_bars(
            tmp_path,
            "multi.jsonl",
            [_bar_payload("SPY", 0), _bar_payload("QQQ", 0)],
        )
        fake_strategies = (
            _CountingStrategy("fake-spy", "SPY"),
            _CountingStrategy("fake-qqq", "QQQ"),
        )
        with patch(
            "tradebot.backtest.runner.build_strategies_from_config",
            return_value=fake_strategies,
        ):
            result_dir = run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

        assert fake_strategies[0].calls == 1
        assert fake_strategies[1].calls == 1
        assert result_dir.is_dir()

    def test_exactly_one_matched_strategy_is_invoked(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", i) for i in range(2)])
        fake_strategy = _CountingStrategy("fake-spy", "SPY")
        with patch(
            "tradebot.backtest.runner.build_strategies_from_config",
            return_value=(fake_strategy,),
        ):
            result_dir = run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

        assert fake_strategy.calls == 2
        assert result_dir.is_dir()

    def test_real_capital_anchors_are_seeded_before_the_engine_runs(self, tmp_path: Path) -> None:
        """Task 9 closes the documented Task 8 scope gap: a real
        `Phase7DCapitalControlStore.initialize_or_roll_daily_baseline`/
        `advance_high_water_mark` call must happen, seeded from this run's
        own `starting_cash`, before the engine runs -- captured via the
        real store's own bound methods (never a DB file read, since
        `run_backtest`'s own ephemeral working directory, including its
        SQLite journal, is already removed by the time it returns)."""
        config_path = _write_config(tmp_path, **{"starting_cash": "25000.00"})
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        fake_strategy = _CountingStrategy("fake-spy", "SPY")
        baseline_calls: list[dict] = []
        hwm_calls: list[dict] = []
        real_baseline = Phase7DCapitalControlStore.initialize_or_roll_daily_baseline
        real_hwm = Phase7DCapitalControlStore.advance_high_water_mark

        def _capture_baseline(self, **kwargs):
            baseline_calls.append(kwargs)
            return real_baseline(self, **kwargs)

        def _capture_hwm(self, **kwargs):
            hwm_calls.append(kwargs)
            return real_hwm(self, **kwargs)

        with (
            patch(
                "tradebot.backtest.runner.build_strategies_from_config",
                return_value=(fake_strategy,),
            ),
            patch.object(
                Phase7DCapitalControlStore,
                "initialize_or_roll_daily_baseline",
                _capture_baseline,
            ),
            patch.object(Phase7DCapitalControlStore, "advance_high_water_mark", _capture_hwm),
        ):
            run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

        assert len(baseline_calls) == 1
        assert len(hwm_calls) == 1
        assert baseline_calls[0]["account_equity"] == Decimal("25000.00")
        assert hwm_calls[0]["account_equity"] == Decimal("25000.00")

    def test_unmatched_strategy_symbol_is_never_invoked(self, tmp_path: Path) -> None:
        """A strategy the real registry would build for a symbol absent
        from the supplied local data must never be composed into the
        run -- proves the `symbol in symbols_present` filter, not merely
        that the engine itself would skip it."""
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        unmatched = _CountingStrategy("fake-qqq", "QQQ")
        with patch(
            "tradebot.backtest.runner.build_strategies_from_config",
            return_value=(unmatched,),
        ):
            run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

        assert unmatched.calls == 0


# ---------------------------------------------------------------------------
# One handler/ledger broker-evidence state path (Task 9 Important
# remediation): `SimulatedExecutionHandler` is passed directly as
# `RiskContextService`'s own `broker` -- no second, delegating broker
# double. `RiskContextService`'s own exposure/account-exclusivity checks
# must see the real handler's current positions/open orders/equity.
# ---------------------------------------------------------------------------


def _zero_cost_model() -> CompositeCostModel:
    return CompositeCostModel(
        cost_models=(),
        commission_schedule=CommissionSchedule(
            per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("0")
        ),
    )


_OVERLAP_EVALUATED_AT = datetime.now(UTC) - timedelta(days=2)
"""Mirrors tests/test_engine.py's own identical pinning rationale: safely
before real "now" so entry_reservations.claimed_at (still stamped from the
real wall clock) always satisfies ProtectiveExitHandoffStore's own chronology
bound, regardless of when this test actually runs."""


class _FixedAtrProvider:
    """Fixed ATR evidence, `acquired_at` pinned to the requested
    `decision_time` -- trivially satisfies `require_atr_evidence_authoritative`
    (mirrors `tests/backtest/test_all_strategies_e2e.py`'s own identical
    double, and this file's own `runner._LocalAtrEvidenceSource` production
    fix, Task 9 Critical remediation).

    `atr_value=2.50` is deliberately chosen (not `3.00`, an otherwise
    equally arbitrary value) so this scenario's own real ATR-based risk
    sizing (`risk_amount / (atr_value * stop_atr_multiple)`, spy_mean_
    reversion's committed `stop_atr_multiple: 2.0`, `config/risk.yaml`'s
    committed `risk_per_trade_pct: 1.0`, `starting_cash=500000`) divides
    evenly -- `5000.00 / 5.00 = 1000.0` shares, never a repeating quotient
    like `833.33333333`. A repeating-decimal quantity is mathematically
    legitimate (real ATR sizing routinely produces one) but this specific
    test's own quantity, once genuinely held as a broker position and
    multiplied by a fill price to build `SymbolExposure.position_notional`
    (`risk.exposure_ledger._exact_product`), can then carry more than
    `risk.position_limits`'s own `_MAX_EXACT_MONEY_FRACTIONAL_SCALE` (8)
    fractional digits -- a separate, pre-existing latent defect this
    remediation's own scope does not cover (it requires its own dedicated
    review of `risk.exposure_ledger`'s money-field precision contract, per
    CLAUDE.md's risk/-module testing rule) -- flagged in this session's own
    final report rather than fixed here. Choosing a sizing input that
    divides evenly keeps this regression's own real broker-evidence proof
    unblocked by that unrelated issue."""

    def get_atr_evidence(self, *, symbol, timeframe, decision_time, bar_identity, atr_period):
        atr_value = Decimal("2.50")
        identity = build_atr_evidence_identity(
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=atr_value,
            atr_scale=2,
            source_identity="test-runner-overlap-atr",
            source_version="v1",
            acquired_at=decision_time,
        )
        return AtrEvidence(
            schema_version=ATR_EVIDENCE_SCHEMA_VERSION,
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=atr_value,
            atr_scale=2,
            source_identity="test-runner-overlap-atr",
            source_version="v1",
            acquired_at=decision_time,
            evidence_identity=identity,
            stable_identity=build_atr_evidence_stable_identity(
                symbol=symbol,
                timeframe=timeframe,
                decision_time=decision_time,
                bar_identity=bar_identity,
                atr_period=atr_period,
                atr_value=atr_value,
                atr_scale=2,
                source_identity="test-runner-overlap-atr",
                source_version="v1",
            ),
        )


def _strategy_and_timeframe(symbol: str):
    configs = {config.symbol: config for config in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    strategy_config = configs[symbol]
    market_types = {
        item.symbol: item.market_type for item in load_settings(DEFAULT_CONFIG_DIR).symbols
    }
    timeframe = Timeframe.from_config(strategy_config.timeframe, market_types[symbol])
    return strategy_config, timeframe


class TestHandlerAsBrokerOverlappingAdmission:
    """Task 9 Important remediation: an overlapping two-strategy admission
    regression through the real `SimulatedExecutionHandler`/
    `AdmissionExecutionGateway` composition `run_backtest` itself uses --
    `handler` passed directly as `RiskContextService`'s own `broker`, no
    second delegating broker double -- driven directly (mirroring `tests/
    test_engine.py`'s own real-fixture convention), never through
    `tests.backtest.fixtures`/`EventDrivenEngine`, so this stays
    collectible in the documented tzdata-less environment (see module
    docstring)."""

    def test_second_strategys_entry_is_admitted_while_the_first_remains_open(
        self, tmp_path: Path
    ) -> None:
        """Before Task 9's own broker-evidence fix, a delegating broker
        double always reported zero positions/open orders regardless of
        what the handler's own ledger held. `RiskContextService`'s own
        account-exclusivity guard (`risk.account_exclusivity`) compares
        broker-observed positions against the locally reconstructed ones
        (from durable admission-layer orders, which a real fill genuinely
        populates) -- a broker that never agrees would see a
        `LOCAL_ONLY_POSITION` finding for SPY's own still-open position and
        reject GLD's own entry (`tests/backtest/test_all_strategies_e2e.py`'s
        own documented account-exclusivity rationale describes this exact
        failure mode). SPY is admitted and filled first; its own protective
        stop is never touched, so its position stays genuinely open. GLD's
        own entry (a second, unrelated equity symbol -- never SPY/QQQ,
        which carry their own additional, dedicated correlation guard out
        of this remediation's scope) is then evaluated while SPY remains
        open -- proving the handler's own real evidence, passed directly as
        the broker, not a fabricated flat snapshot, is what
        `RiskContextService` actually consults."""
        db_path = tmp_path / "risk_context.sqlite3"
        RiskContextService._reset_for_testing()
        config = BacktestConfig(starting_cash=Decimal("500000.00"))
        atr_provider = _FixedAtrProvider()
        replay_clock = _ReplayClock(_OVERLAP_EVALUATED_AT)

        # One state path only: the real handler is constructed first and
        # passed directly as RiskContextService's own broker (Task 9).
        admission_store = AdmissionStore(db_path=db_path, clock=lambda: _OVERLAP_EVALUATED_AT)
        strategy_resolver = _build_strategy_resolver(admission_store)
        ledger = PortfolioLedger(config)
        handler = SimulatedExecutionHandler(
            ledger,
            _zero_cost_model(),
            strategy_resolver,
            {"SPY": 8, "GLD": 8},
            {"SPY": 2, "GLD": 2},
        )
        service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=handler,
            atr_provider=atr_provider,
            clock=replay_clock,
        )
        # Task 9 exact-review remediation: this test drives
        # `gateway.route(...)` directly, never `gateway.advance(bar)` (which
        # would otherwise self-initialize both anchors on a real bar) --
        # `roll_daily_baseline_for_new_trading_day`/`synchronize_high_
        # water_mark` are the two real public seams that do the identical
        # thing, now called explicitly since this test's own admission
        # calls never go through `advance()`.
        service.roll_daily_baseline_for_new_trading_day(observed_at=_OVERLAP_EVALUATED_AT)
        service.synchronize_high_water_mark(observed_at=_OVERLAP_EVALUATED_AT)
        gateway = AdmissionExecutionGateway(risk_context_service=service, handler=handler)

        try:
            spy_config, spy_timeframe = _strategy_and_timeframe("SPY")
            gld_config, gld_timeframe = _strategy_and_timeframe("GLD")

            spy_entry_bar = Bar(
                symbol="SPY",
                timeframe=spy_timeframe,
                start=_OVERLAP_EVALUATED_AT - spy_timeframe.nominal_duration,
                end=_OVERLAP_EVALUATED_AT,
                open=100.0,
                high=101.0,
                low=99.0,
                close=100.5,
                volume=10_000.0,
            )
            gateway.advance(spy_entry_bar)
            spy_signal = Signal(
                strategy_id=spy_config.name,
                symbol="SPY",
                timeframe=spy_timeframe,
                action=SignalAction.ENTER_LONG,
                decision_time=_OVERLAP_EVALUATED_AT,
                reason="overlap test",
            )
            spy_receipt = gateway.route(
                signal=spy_signal,
                source_bar=spy_entry_bar,
                evaluated_at=_OVERLAP_EVALUATED_AT,
                ownership_token="spy-owner",
            )
            assert spy_receipt.outcome == "ADMITTED", spy_receipt

            spy_parent = handler.get_order(spy_receipt.parent_client_order_id)
            spy_fill_start = datetime.now(UTC) + timedelta(days=2)
            spy_fill_end = spy_fill_start + spy_timeframe.nominal_duration
            spy_fill_bar = Bar(
                symbol="SPY",
                timeframe=spy_timeframe,
                start=spy_fill_start,
                end=spy_fill_end,
                open=spy_parent.limit_price,
                high=spy_parent.limit_price + 1.0,
                low=spy_parent.limit_price - 1.0,
                close=spy_parent.limit_price,
                volume=10_000.0,
            )
            replay_clock.advance(spy_fill_bar.end)
            spy_fill_advance = gateway.advance(spy_fill_bar)
            assert spy_fill_advance.lifecycle_receipt is not None
            assert handler.get_order(spy_receipt.parent_client_order_id).status.value == "filled"

            # SPY's own position is genuinely open -- both broker-observed
            # (now the real handler evidence) and locally reconstructed
            # (durable admission-layer orders) agree on it.
            assert any(p.symbol == "SPY" and p.quantity > 0 for p in handler.get_positions())
            assert handler.get_account().cash < float(config.starting_cash)

            gld_entry_bar = Bar(
                symbol="GLD",
                timeframe=gld_timeframe,
                start=spy_fill_end,
                end=spy_fill_end + gld_timeframe.nominal_duration,
                open=100.0,
                high=101.0,
                low=99.0,
                close=100.5,
                volume=10_000.0,
            )
            replay_clock.advance(gld_entry_bar.end)
            gateway.advance(gld_entry_bar)
            gld_signal = Signal(
                strategy_id=gld_config.name,
                symbol="GLD",
                timeframe=gld_timeframe,
                action=SignalAction.ENTER_LONG,
                decision_time=gld_entry_bar.end,
                reason="overlap test",
            )

            gld_receipt = gateway.route(
                signal=gld_signal,
                source_bar=gld_entry_bar,
                evaluated_at=gld_entry_bar.end,
                ownership_token="gld-owner",
            )

            assert gld_receipt.outcome == "ADMITTED", gld_receipt
            # SPY's own position was never touched by GLD's admission.
            assert any(p.symbol == "SPY" and p.quantity > 0 for p in handler.get_positions())
        finally:
            RiskContextService._reset_for_testing()


# ---------------------------------------------------------------------------
# Real historical ATR evidence timing (Task 9 Critical remediation): a real
# BTC fixture whose bars are months in the past must still be admissible.
# ---------------------------------------------------------------------------


class TestLocalAtrTimeframeIsolation:
    def test_provider_ignores_same_symbol_bars_from_other_timeframes(self) -> None:
        target = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)
        other = Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)
        provider = runner_module._LocalAtrEvidenceSource(
            atr_periods_by_stream={("SPY", target): frozenset({2})}
        )
        target_bars = (
            Bar.model_validate(
                _bar_payload("SPY", 0, timeframe=target, high=101, low=99, close=100)
            ),
            Bar.model_validate(
                _bar_payload("SPY", 2, timeframe=target, high=101, low=99, close=100)
            ),
        )

        provider.observe_bar(target_bars[0])
        provider.observe_bar(
            Bar.model_validate(_bar_payload("SPY", 1, timeframe=other, high=150, low=50, close=100))
        )
        provider.observe_bar(target_bars[1])

        evidence = provider.get_atr_evidence(
            symbol="SPY",
            timeframe=target,
            decision_time=target_bars[1].end,
            bar_identity="target-bar",
            atr_period=2,
        )
        assert evidence.atr_value == Decimal("2")

    def test_run_backtest_keeps_same_symbol_timeframes_in_separate_atr_trackers(
        self, tmp_path: Path
    ) -> None:
        target = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)
        other = Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)
        config_path = _write_config(tmp_path)
        data_path = _write_bars(
            tmp_path,
            "mixed.jsonl",
            [
                _bar_payload("SPY", 0, timeframe=target, high=101, low=99, close=100),
                _bar_payload("SPY", 1, timeframe=other, high=150, low=50, close=100),
                _bar_payload("SPY", 2, timeframe=target, high=101, low=99, close=100),
            ],
        )
        strategy = _AtrNoopStrategy("spy_mean_reversion", "SPY", target)
        captured: list[runner_module._LocalAtrEvidenceSource] = []
        real_source = runner_module._LocalAtrEvidenceSource

        class RecordingSource(real_source):
            def __init__(self, **kwargs) -> None:
                super().__init__(**kwargs)
                captured.append(self)

        with (
            patch("tradebot.backtest.runner.build_strategies_from_config", return_value=[strategy]),
            patch("tradebot.backtest.runner._LocalAtrEvidenceSource", RecordingSource),
        ):
            run_backtest(config_path, [data_path], tmp_path / "out")

        assert len(captured) == 1
        evidence = captured[0].get_atr_evidence(
            symbol="SPY",
            timeframe=target,
            decision_time=NOW + timedelta(minutes=3),
            bar_identity="target-bar",
            atr_period=2,
        )
        assert evidence.atr_value == Decimal("2")


class TestRunBacktestHistoricalAtrEvidence:
    def test_a_real_historical_btc_entry_is_admitted(self, tmp_path: Path) -> None:
        """Before this fix, `_LocalAtrEvidenceSource` stamped every ATR
        evidence acquisition with a single fixed `run_started_at` (real
        wall-clock 'yesterday'). `tests/backtest/fixtures.py`'s own BTC
        momentum-breakout corpus starts 2026-03-02 -- for any real 'now'
        this test could run at, that is months before `run_started_at`, so
        `risk.atr_evidence_authority.require_atr_evidence_authoritative`
        would reject every real admission attempt as "evidence from the
        future" (`AtrEvidenceAuthorityViolationError`), through the real
        `run_backtest` composition end to end -- not a hand-built engine
        double, like `tests/backtest/test_all_strategies_e2e.py`'s own
        lane uses. The real committed BTC strategy class/config is used
        directly (mirroring `tests/backtest/fixtures.py`'s own convention),
        composed in via the same `build_strategies_from_config` monkeypatch
        seam this file's other strategy-composition tests already use --
        never editing the committed `enabled: false` YAML (Gate A has not
        passed). `tests.backtest.fixtures` is imported locally, inside this
        one test, never at module scope: its own top-level `tradebot.
        backtest.feed` import transitively reaches `tradebot.core.calendar`
        (this module's own docstring's documented tzdata/zoneinfo
        environment gap) -- deferring it here keeps every other test in
        this file collectible even in that environment; only this one test
        (like `tests/backtest/test_all_strategies_e2e.py`'s own identical
        dependency) is affected."""
        from tests.backtest import fixtures as fx

        stream = fx.btc_momentum_breakout_stream()
        config_path = _write_config(tmp_path, **{"starting_cash": "100000.00"})
        data_path = tmp_path / "btc.jsonl"
        data_path.write_text(
            "\n".join(json.dumps(bar.model_dump(mode="json")) for bar in stream.bars) + "\n",
            encoding="utf-8",
        )
        real_strategy = stream.new_strategy()

        with patch(
            "tradebot.backtest.runner.build_strategies_from_config",
            return_value=[real_strategy],
        ):
            result_dir = run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

        execution_results_path = result_dir / "execution_results.jsonl"
        records = [
            json.loads(line)
            for line in execution_results_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        assert any(
            record["fill"]["symbol"] == "BTC/USD" and record["fill"]["side"] == "buy"
            for record in records
        ), f"expected a real admitted/filled BTC entry, got {records!r}"


# ---------------------------------------------------------------------------
# Robust immutable input capture (Task 9 TOCTOU remediation): every required
# runtime config file/directory and each explicit data file must be read
# exactly once, into a runner-owned snapshot, before any of this module's
# other consumers (provenance, build_run_id, strategy composition,
# RiskContextService/AdmissionStore, bar loading) ever read it -- a
# mutation to the *original* caller-supplied path made after that single
# snapshot read must never be observable anywhere downstream.
# ---------------------------------------------------------------------------


def _strategy_yaml_payload(**overrides: object) -> dict:
    payload = {
        "name": "spy_mean_reversion",
        "symbol": "SPY",
        "strategy_type": "mean_reversion",
        "timeframe": "15min",
        "enabled": False,
        "parameters": {
            "moving_average_period": 20,
            "entry_threshold_sigma": 1.5,
            "exit_target": "mean",
            "stop_atr_multiple": 2.0,
            "stop_atr_period": 14,
        },
    }
    payload.update(overrides)
    return payload


class TestCopyExactBytes:
    def test_copies_exact_bytes_to_a_fresh_destination(self, tmp_path: Path) -> None:
        source = tmp_path / "source.yaml"
        source.write_bytes(b"exact: bytes\n")
        destination = tmp_path / "nested" / "destination.yaml"

        _copy_exact_bytes(source, destination, "test file")

        assert destination.read_bytes() == b"exact: bytes\n"

    def test_wraps_a_source_read_failure_as_run_backtest_input_error(self, tmp_path: Path) -> None:
        missing = tmp_path / "does-not-exist.yaml"
        destination = tmp_path / "destination.yaml"

        with pytest.raises(RunBacktestInputError):
            _copy_exact_bytes(missing, destination, "test file")

    def test_wraps_a_destination_write_failure_as_run_backtest_input_error(
        self, tmp_path: Path
    ) -> None:
        source = tmp_path / "source.yaml"
        source.write_bytes(b"a: 1\n")
        destination_is_a_dir = tmp_path / "destination-is-a-dir"
        destination_is_a_dir.mkdir()

        with pytest.raises(RunBacktestInputError):
            _copy_exact_bytes(source, destination_is_a_dir, "test file")

    def test_a_mutation_to_source_after_the_copy_returns_never_changes_the_destination(
        self, tmp_path: Path
    ) -> None:
        source = tmp_path / "source.yaml"
        source.write_bytes(b"original\n")
        destination = tmp_path / "destination.yaml"

        _copy_exact_bytes(source, destination, "test file")
        source.write_bytes(b"mutated\n")

        assert destination.read_bytes() == b"original\n"


class TestSnapshotDataPaths:
    def test_snapshots_preserve_order_and_exact_content(self, tmp_path: Path) -> None:
        path_a = _write_bars(tmp_path, "a.jsonl", [_bar_payload("SPY", 0)])
        path_b = _write_bars(tmp_path, "b.jsonl", [_bar_payload("QQQ", 0)])

        snapshots = _snapshot_data_paths((path_a, path_b), tmp_path / "snapshot")

        assert len(snapshots) == 2
        assert snapshots[0].read_bytes() == path_a.read_bytes()
        assert snapshots[1].read_bytes() == path_b.read_bytes()

    def test_duplicate_basenames_from_different_directories_never_collide(
        self, tmp_path: Path
    ) -> None:
        dir_a = tmp_path / "a"
        dir_b = tmp_path / "b"
        dir_a.mkdir()
        dir_b.mkdir()
        path_a = _write_bars(dir_a, "bars.jsonl", [_bar_payload("SPY", 0, close=100.0)])
        path_b = _write_bars(dir_b, "bars.jsonl", [_bar_payload("QQQ", 0, close=200.0)])

        snapshots = _snapshot_data_paths((path_a, path_b), tmp_path / "snapshot")

        assert snapshots[0] != snapshots[1]
        assert json.loads(snapshots[0].read_text(encoding="utf-8"))["close"] == 100.0
        assert json.loads(snapshots[1].read_text(encoding="utf-8"))["close"] == 200.0

    def test_the_same_source_path_supplied_twice_snapshots_independently(
        self, tmp_path: Path
    ) -> None:
        path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])

        snapshots = _snapshot_data_paths((path, path), tmp_path / "snapshot")

        assert snapshots[0] != snapshots[1]
        assert snapshots[0].read_bytes() == snapshots[1].read_bytes() == path.read_bytes()

    def test_mutating_a_source_file_after_snapshotting_never_changes_the_snapshot(
        self, tmp_path: Path
    ) -> None:
        path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0, close=100.0)])

        (snapshot,) = _snapshot_data_paths((path,), tmp_path / "snapshot")
        path.write_text(json.dumps(_bar_payload("SPY", 0, close=200.0)) + "\n", encoding="utf-8")

        assert json.loads(snapshot.read_text(encoding="utf-8"))["close"] == 100.0


class TestSnapshotRuntimeConfigDir:
    def test_snapshots_settings_risk_and_every_strategy_file(self, tmp_path: Path) -> None:
        source = _write_runtime_config_dir(tmp_path)
        (source / "strategies" / "one.yaml").write_text(
            yaml.safe_dump(_strategy_yaml_payload(name="one")), encoding="utf-8"
        )
        (source / "strategies" / "two.yaml").write_text(
            yaml.safe_dump(_strategy_yaml_payload(name="two", symbol="QQQ")), encoding="utf-8"
        )

        destination = _snapshot_runtime_config_dir(source, tmp_path / "snapshot")

        assert (destination / "settings.yaml").read_bytes() == (
            source / "settings.yaml"
        ).read_bytes()
        assert (destination / "risk.yaml").read_bytes() == (source / "risk.yaml").read_bytes()
        assert (destination / "strategies" / "one.yaml").read_bytes() == (
            source / "strategies" / "one.yaml"
        ).read_bytes()
        assert (destination / "strategies" / "two.yaml").read_bytes() == (
            source / "strategies" / "two.yaml"
        ).read_bytes()

    def test_mutating_a_source_strategy_file_after_snapshotting_never_changes_the_snapshot(
        self, tmp_path: Path
    ) -> None:
        source = _write_runtime_config_dir(tmp_path)
        strategy_path = source / "strategies" / "spy_mean_reversion.yaml"
        base_parameters = {
            "entry_threshold_sigma": 1.5,
            "exit_target": "mean",
            "stop_atr_multiple": 2.0,
            "stop_atr_period": 14,
        }
        strategy_path.write_text(
            yaml.safe_dump(
                _strategy_yaml_payload(parameters={**base_parameters, "moving_average_period": 20})
            ),
            encoding="utf-8",
        )

        destination = _snapshot_runtime_config_dir(source, tmp_path / "snapshot")
        strategy_path.write_text(
            yaml.safe_dump(
                _strategy_yaml_payload(parameters={**base_parameters, "moving_average_period": 7})
            ),
            encoding="utf-8",
        )

        snapshot_configs = load_strategy_configs(destination)
        assert len(snapshot_configs) == 1
        assert snapshot_configs[0].parameters.moving_average_period == 20


class TestRunBacktestInputSnapshotIntegrity:
    """End-to-end regressions driving the real `run_backtest` composition
    root: a wrapper around the real snapshot function mutates the
    *original* caller-supplied input immediately after the snapshot call
    returns, simulating a concurrent writer racing this run. Before this
    remediation, `run_backtest` independently re-read the same original
    path at several later points (`_load_run_provenance`,
    `build_strategies_from_config`, `RiskContextService.bootstrap`,
    `AdmissionStore`, `_load_local_bars`) -- each of those would have
    observed the post-mutation content instead of what `build_run_id`
    already hashed, silently mismatching the written run ID/provenance
    against what was actually executed."""

    def test_mutating_the_source_strategy_yaml_after_snapshot_never_changes_provenance_or_run_id(
        self, tmp_path: Path
    ) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        runtime_config_dir = _write_runtime_config_dir(tmp_path)
        strategy_path = runtime_config_dir / "strategies" / "spy_mean_reversion.yaml"
        original_parameters = {
            "moving_average_period": 20,
            "entry_threshold_sigma": 1.5,
            "exit_target": "mean",
            "stop_atr_multiple": 2.0,
            "stop_atr_period": 14,
        }
        strategy_path.write_text(
            yaml.safe_dump(_strategy_yaml_payload(parameters=original_parameters)),
            encoding="utf-8",
        )
        # A pristine, never-mutated twin of the runtime_config_dir -- used
        # only to compute this test's own expected provenance/run ID from
        # the true pre-mutation content, independent of run_backtest's own
        # internals.
        reference_runtime_config_dir = tmp_path / "reference-runtime-config"
        shutil.copytree(runtime_config_dir, reference_runtime_config_dir)

        real_snapshot_runtime_config_dir = runner_module._snapshot_runtime_config_dir

        def _mutating_snapshot_runtime_config_dir(source, destination):
            result = real_snapshot_runtime_config_dir(source, destination)
            strategy_path.write_text(
                yaml.safe_dump(
                    _strategy_yaml_payload(
                        parameters={**original_parameters, "moving_average_period": 7}
                    )
                ),
                encoding="utf-8",
            )
            return result

        with patch.object(
            runner_module,
            "_snapshot_runtime_config_dir",
            side_effect=_mutating_snapshot_runtime_config_dir,
        ):
            result_dir = run_backtest(
                str(config_path),
                [str(data_path)],
                str(tmp_path / "out"),
                runtime_config_dir=str(runtime_config_dir),
            )

        provenance_path = result_dir / "provenance.json"
        provenance_payload = json.loads(provenance_path.read_text(encoding="utf-8"))
        strategy_entry = next(
            entry
            for entry in provenance_payload["strategy_configs"]
            if entry["name"] == "spy_mean_reversion"
        )
        assert strategy_entry["parameters"]["moving_average_period"] == 20

        expected_provenance = BacktestRunProvenance(
            settings=load_settings(reference_runtime_config_dir),
            risk_config=load_risk_config(reference_runtime_config_dir),
            strategy_configs=tuple(
                sorted(
                    load_strategy_configs(reference_runtime_config_dir),
                    key=lambda config: config.name,
                )
            ),
        )
        expected_run_id = build_run_id(
            config=BacktestConfig.model_validate(
                yaml.safe_load(config_path.read_text(encoding="utf-8"))
            ),
            data_paths=(data_path,),
            provenance=expected_provenance,
        )
        assert result_dir.name == expected_run_id

    def test_mutating_the_source_data_file_after_snapshot_never_changes_executed_bars_or_run_id(
        self, tmp_path: Path
    ) -> None:
        config_path = _write_config(tmp_path)
        original_payload = _bar_payload("SPY", 0, close=100.0)
        data_path = _write_bars(tmp_path, "spy.jsonl", [original_payload])
        # A pristine, never-mutated twin -- used only to compute this
        # test's own expected run ID from the true pre-mutation bytes.
        reference_data_path = _write_bars(tmp_path, "reference-spy.jsonl", [original_payload])

        real_snapshot_data_paths = runner_module._snapshot_data_paths

        def _mutating_snapshot_data_paths(sources, destination_root):
            result = real_snapshot_data_paths(sources, destination_root)
            data_path.write_text(
                json.dumps(_bar_payload("SPY", 0, close=200.0)) + "\n", encoding="utf-8"
            )
            return result

        fake_strategy = _RecordingStrategy("fake-spy", "SPY")
        with (
            patch.object(
                runner_module, "_snapshot_data_paths", side_effect=_mutating_snapshot_data_paths
            ),
            patch(
                "tradebot.backtest.runner.build_strategies_from_config",
                return_value=(fake_strategy,),
            ),
        ):
            result_dir = run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

        assert fake_strategy.seen_closes == [100.0]

        expected_run_id = _expected_run_id(config_path, (reference_data_path,))
        assert result_dir.name == expected_run_id

    def test_data_paths_with_duplicate_basenames_from_different_directories_are_both_used(
        self, tmp_path: Path
    ) -> None:
        config_path = _write_config(tmp_path)
        dir_a = tmp_path / "a"
        dir_b = tmp_path / "b"
        dir_a.mkdir()
        dir_b.mkdir()
        path_a = _write_bars(dir_a, "bars.jsonl", [_bar_payload("SPY", 0)])
        path_b = _write_bars(dir_b, "bars.jsonl", [_bar_payload("QQQ", 0)])
        fake_spy = _CountingStrategy("fake-spy", "SPY")
        fake_qqq = _CountingStrategy("fake-qqq", "QQQ")

        with patch(
            "tradebot.backtest.runner.build_strategies_from_config",
            return_value=(fake_spy, fake_qqq),
        ):
            result_dir = run_backtest(
                str(config_path), [str(path_a), str(path_b)], str(tmp_path / "out")
            )

        assert fake_spy.calls == 1
        assert fake_qqq.calls == 1
        assert result_dir.is_dir()

    def test_the_same_data_path_supplied_twice_never_crashes_the_snapshot(
        self, tmp_path: Path
    ) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])

        result_dir = run_backtest(
            str(config_path), [str(data_path), str(data_path)], str(tmp_path / "out")
        )

        assert result_dir.is_dir()

    def test_input_snapshot_directory_is_removed_after_a_successful_run(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        created_dirs: list[str] = []
        real_mkdtemp = tempfile.mkdtemp

        def _recording_mkdtemp(*args, **kwargs):
            created = real_mkdtemp(*args, **kwargs)
            created_dirs.append(created)
            return created

        monkeypatch.setattr(runner_module.tempfile, "mkdtemp", _recording_mkdtemp)

        run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

        snapshot_dirs = [d for d in created_dirs if "input-snapshot" in d]
        assert snapshot_dirs
        for snapshot_dir in snapshot_dirs:
            assert not Path(snapshot_dir).exists()

    def test_input_snapshot_directory_is_removed_even_when_the_run_fails(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        config_path = _write_config(tmp_path)
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("not-json\n", encoding="utf-8")
        created_dirs: list[str] = []
        real_mkdtemp = tempfile.mkdtemp

        def _recording_mkdtemp(*args, **kwargs):
            created = real_mkdtemp(*args, **kwargs)
            created_dirs.append(created)
            return created

        monkeypatch.setattr(runner_module.tempfile, "mkdtemp", _recording_mkdtemp)

        with pytest.raises(RunBacktestInputError):
            run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

        snapshot_dirs = [d for d in created_dirs if "input-snapshot" in d]
        assert snapshot_dirs
        for snapshot_dir in snapshot_dirs:
            assert not Path(snapshot_dir).exists()


# ---------------------------------------------------------------------------
# No environment / no Alpaca import (module-docstring claims, proven)
# ---------------------------------------------------------------------------


def _code_lines(source: str) -> list[str]:
    """Strips ``\"\"\"``-delimited module/class/function docstrings and
    ``#`` line comments before a source-boundary substring check -- this
    module's own docstrings *discuss* ``os.environ``/``os.getenv``/Alpaca
    by name (to document their absence), which a naive whole-file substring
    check would misreport as a violation. A real usage (``os.environ[...]``,
    ``os.getenv(...)``, ``import alpaca``) always survives this strip since
    it is genuine code, never docstring/comment prose."""
    in_docstring = False
    kept: list[str] = []
    for line in source.splitlines():
        stripped = line.strip()
        if in_docstring:
            if '"""' in stripped:
                in_docstring = False
            continue
        if stripped.startswith('"""'):
            if stripped.count('"""') >= 2 and len(stripped) > 3:
                continue  # single-line docstring
            in_docstring = True
            continue
        if stripped.startswith("#"):
            continue
        kept.append(line)
    return kept


class TestRunnerSourceBoundaries:
    def test_runner_module_never_consults_the_environment(self) -> None:
        import tradebot.backtest.runner as runner_module

        code = "\n".join(_code_lines(Path(runner_module.__file__).read_text(encoding="utf-8")))
        assert "os.environ" not in code
        assert "os.getenv" not in code

    def test_runner_module_never_imports_alpaca(self) -> None:
        import tradebot.backtest.runner as runner_module

        code = "\n".join(
            _code_lines(Path(runner_module.__file__).read_text(encoding="utf-8"))
        ).lower()
        assert "alpaca" not in code


# ---------------------------------------------------------------------------
# CLI: scripts/run_backtest.py
# ---------------------------------------------------------------------------


class TestCli:
    def test_explicit_local_inputs_print_the_exact_output_path_and_exit_zero(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        output_dir = tmp_path / "out"

        exit_code = cli_main(
            ["--config", str(config_path), "--data", str(data_path), "--output", str(output_dir)]
        )

        assert exit_code == 0
        expected = output_dir / _expected_run_id(config_path, (data_path,))
        captured = capsys.readouterr()
        assert captured.out.strip() == str(expected)
        assert captured.err == ""

    def test_accepts_multiple_data_flags(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        config_path = _write_config(tmp_path)
        spy_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        qqq_path = _write_bars(tmp_path, "qqq.jsonl", [_bar_payload("QQQ", 0)])
        output_dir = tmp_path / "out"

        exit_code = cli_main(
            [
                "--config",
                str(config_path),
                "--data",
                str(spy_path),
                str(qqq_path),
                "--output",
                str(output_dir),
            ]
        )

        assert exit_code == 0

    def test_missing_required_arguments_exits_nonzero(self) -> None:
        with pytest.raises(SystemExit) as exc_info:
            cli_main([])
        assert exc_info.value.code == 2

    def test_url_config_is_refused_cleanly_without_a_traceback(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])

        exit_code = cli_main(
            [
                "--config",
                "https://example.com/config.yaml",
                "--data",
                str(data_path),
                "--output",
                str(tmp_path / "out"),
            ]
        )

        assert exit_code == 1
        captured = capsys.readouterr()
        assert "run_backtest refused" in captured.err
        assert "Traceback" not in captured.err

    def test_missing_file_is_refused_cleanly_without_a_traceback(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        config_path = _write_config(tmp_path)

        exit_code = cli_main(
            [
                "--config",
                str(config_path),
                "--data",
                str(tmp_path / "does-not-exist.jsonl"),
                "--output",
                str(tmp_path / "out"),
            ]
        )

        assert exit_code == 1
        captured = capsys.readouterr()
        assert "run_backtest refused" in captured.err

    def test_malformed_runtime_risk_yaml_is_refused_cleanly_without_a_traceback(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Task 9 exact-review remediation (Important 3): a malformed
        `runtime_config_dir/risk.yaml` previously escaped as a raw
        `yaml.parser.ParserError`, printing a traceback -- it must now
        refuse cleanly exactly like every other ordinary local-input
        defect."""
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        runtime_config_dir = _write_runtime_config_dir(
            tmp_path, risk_text="risk_per_trade_pct: [unterminated\n"
        )

        exit_code = cli_main(
            [
                "--config",
                str(config_path),
                "--data",
                str(data_path),
                "--output",
                str(tmp_path / "out"),
                "--runtime-config-dir",
                str(runtime_config_dir),
            ]
        )

        assert exit_code == 1
        captured = capsys.readouterr()
        assert "run_backtest refused" in captured.err
        assert "Traceback" not in captured.err

    def test_never_consults_the_environment_even_when_plausible_vars_are_set(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        output_dir = tmp_path / "out"

        monkeypatch.setenv("CONFIG", "/nonexistent/config.yaml")
        monkeypatch.setenv("BACKTEST_CONFIG", "/nonexistent/config.yaml")
        monkeypatch.setenv("DATA", "/nonexistent/spy.jsonl")
        monkeypatch.setenv("OUTPUT", "/nonexistent/out")

        exit_code = cli_main(
            ["--config", str(config_path), "--data", str(data_path), "--output", str(output_dir)]
        )

        assert exit_code == 0
        expected = output_dir / _expected_run_id(config_path, (data_path,))
        assert capsys.readouterr().out.strip() == str(expected)

    def test_cli_script_never_consults_the_environment(self) -> None:
        import scripts.run_backtest as cli_module

        code = "\n".join(_code_lines(Path(cli_module.__file__).read_text(encoding="utf-8")))
        assert "os.environ" not in code
        assert "os.getenv" not in code

    def test_cli_script_never_imports_alpaca(self) -> None:
        import scripts.run_backtest as cli_module

        code = "\n".join(_code_lines(Path(cli_module.__file__).read_text(encoding="utf-8"))).lower()
        assert "alpaca" not in code
