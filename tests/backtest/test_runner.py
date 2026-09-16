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

import hashlib
import json
import os
import shutil
import sqlite3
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
from tradebot.backtest.metrics import ControlActivationRecord
from tradebot.backtest.models import BacktestResult, EquityPoint, RoundTripTrade
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.backtest.runner import (
    RunBacktestControlEvidenceIntegrityError,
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
from tradebot.core.models import AccountInfo, Bar, OrderSide, Signal, SignalAction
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
        "activity.json",
        "config.json",
        "control_activations.jsonl",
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


def test_a5_successful_inactive_run_has_evidenced_zero_activity(tmp_path):
    config_path = _write_config(tmp_path)
    data_path = _write_bars(tmp_path, "a5.jsonl", [_bar_payload("SPY", i) for i in range(3)])
    run_dir = run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))
    assert (run_dir / "activity.json").is_file()
    activity = json.loads((run_dir / "activity.json").read_bytes())
    assert activity["availability"] == "complete"
    assert activity["inventory_boundary"] == "replay_end"
    whole = next(
        c for c in activity["counters"] if c["scope"] == "whole_replay" and c["symbol"] is None
    )
    assert whole["emitted_signals"] == whole["admitted_entries"] == whole["fills"] == 0
    assert activity["open_positions"] == activity["completed_round_trips"] == 0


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


# ---------------------------------------------------------------------------
# Phase 9 Packet B focused Critical remediation, blocker (A): protected
# outer-OOS/final-holdout requests replay from the canonical anchor through
# the fold end while a separate score_start/score_end scores only that
# fold's own half-open interval (design doc, "Walk-forward scoring").
# ---------------------------------------------------------------------------


def _scoring_equity_point(at: datetime, equity) -> EquityPoint:
    return EquityPoint(at=at, cash=Decimal(str(equity)), equity=Decimal(str(equity)))


def _scoring_round_trip(*, entry_time: datetime, exit_time: datetime) -> RoundTripTrade:
    return RoundTripTrade(
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        entry_time=entry_time,
        entry_price=100.0,
        entry_commission=Decimal("0"),
        exit_time=exit_time,
        exit_price=110.0,
        exit_commission=Decimal("0"),
        realized_pnl=Decimal("100"),
    )


def _scoring_result(
    *,
    equity_curve: tuple[EquityPoint, ...] = (),
    round_trip_trades: tuple[RoundTripTrade, ...] = (),
) -> BacktestResult:
    return BacktestResult(
        config=BacktestConfig(),
        equity_curve=equity_curve,
        execution_results=(),
        round_trip_trades=round_trip_trades,
    )


class TestScopeResultToScoringWindow:
    """Pure unit tests of `_scope_result_to_scoring_window` -- the exact
    new filtering logic protected outer-OOS/final-holdout requests depend
    on."""

    def test_equity_curve_starts_at_the_first_boundary_mark(self) -> None:
        """ "Equity scoring starts from the first scoring-boundary mark"
        (design doc) -- the surviving first point is the real engine's own
        mark at (or immediately after) score_start, never reset to
        starting_cash, and a mark exactly at score_end is excluded
        (half-open)."""
        score_start = NOW
        score_end = NOW + timedelta(hours=3)
        curve = (
            _scoring_equity_point(NOW - timedelta(hours=1), 100500),  # warmup mark, excluded
            _scoring_equity_point(NOW, 101000),  # exactly at score_start -- included
            _scoring_equity_point(NOW + timedelta(hours=1), 102000),
            _scoring_equity_point(NOW + timedelta(hours=3), 103000),  # at score_end -- excluded
        )
        result = _scoring_result(equity_curve=curve)

        scoped = runner_module._scope_result_to_scoring_window(result, score_start, score_end)

        assert scoped.equity_curve == curve[1:3]
        assert scoped.equity_curve[0].equity == Decimal("101000")

    def test_excludes_round_trips_that_cross_a_scoring_boundary(self) -> None:
        """Only complete round trips whose entry and exit are *both*
        inside the scoring interval count (design doc) -- a trade entered
        during warmup but exited inside the window, and a trade entered
        inside the window but exited after it, are both excluded."""
        score_start = NOW
        score_end = NOW + timedelta(hours=2)
        entered_before_window = _scoring_round_trip(
            entry_time=NOW - timedelta(hours=1), exit_time=NOW + timedelta(hours=1)
        )
        fully_inside = _scoring_round_trip(
            entry_time=NOW + timedelta(minutes=10), exit_time=NOW + timedelta(hours=1)
        )
        exited_after_window = _scoring_round_trip(
            entry_time=NOW + timedelta(minutes=30), exit_time=NOW + timedelta(hours=3)
        )
        result = _scoring_result(
            round_trip_trades=(entered_before_window, fully_inside, exited_after_window)
        )

        scoped = runner_module._scope_result_to_scoring_window(result, score_start, score_end)

        assert scoped.round_trip_trades == (fully_inside,)

    def test_execution_results_are_never_filtered(self) -> None:
        result = _scoring_result().model_copy(
            update={
                "execution_results": (
                    _execution_result(
                        instruction_id="i1",
                        fill=_fill(
                            client_order_id="c1", fill_id="f1", filled_at=NOW - timedelta(hours=1)
                        ),
                    ),
                )
            }
        )
        scoped = runner_module._scope_result_to_scoring_window(
            result, NOW, NOW + timedelta(hours=1)
        )
        assert scoped.execution_results == result.execution_results


def _fill(*, client_order_id: str, fill_id: str, filled_at: datetime):
    from tradebot.core.models import Fill

    return Fill(
        client_order_id=client_order_id,
        fill_id=fill_id,
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        price=100.0,
        filled_at=filled_at,
    )


def _execution_result(*, instruction_id: str, fill):
    from tradebot.backtest.models import ExecutionResult

    return ExecutionResult(instruction_id=instruction_id, fill=fill, commission=Decimal("0"))


class TestRunBacktestScoreWindowValidation:
    def test_score_start_and_score_end_must_be_both_or_neither(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        with pytest.raises(RunBacktestInputError, match="score_start"):
            run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"), score_start=NOW)

    def test_rejects_naive_score_start(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        with pytest.raises(RunBacktestInputError, match="UTC"):
            run_backtest(
                str(config_path),
                [str(data_path)],
                str(tmp_path / "out"),
                score_start=datetime(2026, 1, 2, 14, 30),
                score_end=NOW + timedelta(minutes=5),
            )

    def test_rejects_score_end_at_or_before_score_start(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        with pytest.raises(RunBacktestInputError, match="score_end"):
            run_backtest(
                str(config_path),
                [str(data_path)],
                str(tmp_path / "out"),
                score_start=NOW,
                score_end=NOW,
            )


class TestRunBacktestScoreWindowIntegration:
    def test_every_bar_before_score_start_still_warms_up_the_engine(self, tmp_path: Path) -> None:
        """Every supplied bar -- including every bar strictly before
        score_start -- still passes through the real engine/strategy
        dispatch path (design doc: "only ever excluded from the scored
        equity curve/round trips, never skipped by the replay itself")."""
        config_path = _write_config(tmp_path)
        bars = [_bar_payload("SPY", i) for i in range(5)]
        data_path = _write_bars(tmp_path, "spy.jsonl", bars)
        fake_strategy = _CountingStrategy("fake-spy", "SPY")
        score_start = NOW + timedelta(minutes=3)
        score_end = NOW + timedelta(minutes=10)

        with patch(
            "tradebot.backtest.runner.build_strategies_from_config",
            return_value=(fake_strategy,),
        ):
            run_backtest(
                str(config_path),
                [str(data_path)],
                str(tmp_path / "out"),
                score_start=score_start,
                score_end=score_end,
            )

        assert fake_strategy.calls == 5

    def test_equity_curve_is_scoped_in_the_written_artifact(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        bars = [_bar_payload("SPY", i) for i in range(5)]
        data_path = _write_bars(tmp_path, "spy.jsonl", bars)
        unscoped_dir_out = tmp_path / "out-unscoped"
        scoped_dir_out = tmp_path / "out-scoped"
        score_start = NOW + timedelta(minutes=2)
        score_end = NOW + timedelta(minutes=4)

        with patch(
            "tradebot.backtest.runner.build_strategies_from_config",
            return_value=(_CountingStrategy("fake-spy", "SPY"),),
        ):
            unscoped_dir = run_backtest(str(config_path), [str(data_path)], str(unscoped_dir_out))
        RiskContextService._reset_for_testing()
        with patch(
            "tradebot.backtest.runner.build_strategies_from_config",
            return_value=(_CountingStrategy("fake-spy", "SPY"),),
        ):
            scoped_dir = run_backtest(
                str(config_path),
                [str(data_path)],
                str(scoped_dir_out),
                score_start=score_start,
                score_end=score_end,
            )

        def _equity_ats(run_dir: Path) -> list[datetime]:
            lines = (run_dir / "equity_curve.jsonl").read_text(encoding="utf-8").splitlines()
            return [
                datetime.fromisoformat(json.loads(line)["at"]) for line in lines if line.strip()
            ]

        unscoped_ats = _equity_ats(unscoped_dir)
        scoped_ats = _equity_ats(scoped_dir)

        assert len(unscoped_ats) == 5
        assert 0 < len(scoped_ats) < len(unscoped_ats)
        for at in scoped_ats:
            assert score_start <= at < score_end


# ---------------------------------------------------------------------------
# Phase 9 Packet B focused Critical remediation, blocker (B): genuine
# RiskContextService-observed daily-loss/drawdown control-epoch activations
# are read back and threaded into metrics.control_activations -- never an
# equity-curve-derived proxy.
# ---------------------------------------------------------------------------


class _ControlBreachBroker:
    """A minimal `BrokerEvidenceSource`-shaped (structural Protocol, see
    `tradebot.execution.broker_evidence_adapter`) fake broker reporting one
    fixed equity figure -- never subclasses `tradebot.brokers.base.
    BrokerInterface` (an out-of-scope forbidden path for this packet)."""

    def __init__(self, equity: float) -> None:
        self._equity = equity

    def get_account(self) -> AccountInfo:
        return AccountInfo(
            account_id="acct-1",
            is_active=True,
            is_trading_blocked=False,
            currency="USD",
            cash=self._equity,
            equity=self._equity,
            buying_power=self._equity,
        )

    def get_positions(self) -> list:
        return []

    def list_open_orders(self) -> list:
        return []


class _NeverCalledAtrProvider:
    def get_atr_evidence(self, **kwargs):
        raise AssertionError(
            "ATR evidence must never be acquired -- daily_loss_guard rejects before it"
        )


def _seed_low_daily_baseline_and_seed_control_epoch(
    db_path: Path, *, high_equity: float, low_equity: float, evaluated_at: datetime
):
    """Seeds a real daily-loss baseline/high-water mark from a real
    high-equity `RiskContextService` bootstrap (production
    `roll_daily_baseline_for_new_trading_day`/`synchronize_high_water_mark`
    seams -- the exact same ones `run_backtest`'s own `AdmissionExecution
    Gateway.advance` calls every bar), then re-bootstraps against the same
    `db_path` with a genuinely lower-equity broker and evaluates one real
    `ENTER_LONG` signal -- a genuine `daily_loss_breach` control epoch is
    minted by the real `Phase7DCapitalControlStore` production mint path,
    never a hand-rolled row insert."""
    seed_broker = _ControlBreachBroker(high_equity)
    seed_service = RiskContextService.bootstrap(
        db_path=db_path, broker=seed_broker, atr_provider=_NeverCalledAtrProvider()
    )
    seed_service.roll_daily_baseline_for_new_trading_day(observed_at=evaluated_at)
    seed_service.synchronize_high_water_mark(observed_at=evaluated_at)
    RiskContextService._reset_for_testing()

    breach_broker = _ControlBreachBroker(low_equity)
    breach_service = RiskContextService.bootstrap(
        db_path=db_path, broker=breach_broker, atr_provider=_NeverCalledAtrProvider()
    )
    entry_bar = Bar(
        symbol="SPY",
        timeframe=_TF,
        start=evaluated_at - timedelta(minutes=1),
        end=evaluated_at,
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1000.0,
    )
    signal = Signal(
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        timeframe=_TF,
        action=SignalAction.ENTER_LONG,
        decision_time=evaluated_at,
        reason="control activation test",
    )
    verdict = breach_service.evaluate_and_admit_entry(
        signal=signal,
        source_bar=entry_bar,
        economic_expiry_at=evaluated_at + timedelta(days=365),
        entry_reservation_expires_at=evaluated_at + timedelta(hours=1),
        evaluated_at=evaluated_at,
        ownership_token="owner-1",
    )
    RiskContextService._reset_for_testing()
    return verdict


class TestReadControlActivations:
    def test_reads_back_a_genuine_daily_loss_breach_epoch(self, tmp_path: Path) -> None:
        db_path = tmp_path / "risk_context.sqlite3"
        evaluated_at = datetime.now(UTC)
        verdict = _seed_low_daily_baseline_and_seed_control_epoch(
            db_path, high_equity=200000.0, low_equity=100000.0, evaluated_at=evaluated_at
        )

        assert verdict.outcome == "REJECTED"
        assert verdict.control_epoch_id is not None

        activations = runner_module._read_control_activations(db_path)

        assert len(activations) == 1
        assert activations[0].control_epoch_id == verdict.control_epoch_id
        assert activations[0].control_type == "daily_loss_breach"

    def test_no_breach_means_no_activations(self, tmp_path: Path) -> None:
        db_path = tmp_path / "risk_context.sqlite3"
        RiskContextService._reset_for_testing()
        service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_ControlBreachBroker(100000.0),
            atr_provider=_NeverCalledAtrProvider(),
        )
        now = datetime.now(UTC) - timedelta(days=2)
        service.roll_daily_baseline_for_new_trading_day(observed_at=now)
        service.synchronize_high_water_mark(observed_at=now)
        RiskContextService._reset_for_testing()

        activations = runner_module._read_control_activations(db_path)

        assert activations == ()

    def test_false_positive_multi_session_drawdown_without_a_real_breach_call_is_empty(
        self, tmp_path: Path
    ) -> None:
        """A large aggregate equity decline that is never actually
        evaluated through `evaluate_and_admit_entry` (no genuine control
        decision was ever made) must never fabricate an activation --
        `_read_control_activations` only ever reflects real
        `Phase7DCapitalControlStore` mint-path rows."""
        db_path = tmp_path / "risk_context.sqlite3"
        RiskContextService._reset_for_testing()
        # Seeded high, then genuinely lowered -- but no evaluate_and_admit_
        # entry call is ever made against the lowered broker, so no
        # RiskContextService decision -- hence no real control epoch --
        # ever exists, regardless of how large the decline is.
        service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_ControlBreachBroker(200000.0),
            atr_provider=_NeverCalledAtrProvider(),
        )
        now = datetime.now(UTC) - timedelta(days=2)
        service.roll_daily_baseline_for_new_trading_day(observed_at=now)
        service.synchronize_high_water_mark(observed_at=now)
        RiskContextService._reset_for_testing()

        activations = runner_module._read_control_activations(db_path)

        assert activations == ()


def _causation_row(db_path: Path, control_epoch_id: str) -> sqlite3.Row:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT control_epoch_id, cause_type, evidence_json, evidence_hash, recorded_at "
            "FROM control_epoch_causation_evidence WHERE control_epoch_id = ?",
            (control_epoch_id,),
        ).fetchone()
    finally:
        conn.close()
    assert row is not None
    return row


def _drop_causation_immutability_triggers(conn: sqlite3.Connection) -> None:
    """Real production `control_epoch_causation_evidence` rows are
    immutable (append-only, enforced by `trg_control_epoch_causation_
    evidence_immutable_update`/`_delete`) -- the same `DROP TRIGGER`
    technique `tests/test_phase7d_schema.py` already uses to construct a
    deliberately-tampered row for its own preflight-integrity-scan proofs."""
    for trigger in (
        "trg_control_epoch_causation_evidence_immutable_update",
        "trg_control_epoch_causation_evidence_immutable_delete",
    ):
        conn.execute(f"DROP TRIGGER IF EXISTS {trigger}")


def _overwrite_causation_row(db_path: Path, control_epoch_id: str, **overrides: object) -> None:
    conn = sqlite3.connect(db_path)
    try:
        _drop_causation_immutability_triggers(conn)
        existing = _causation_row(db_path, control_epoch_id)
        merged = {
            "cause_type": existing["cause_type"],
            "evidence_json": existing["evidence_json"],
            "evidence_hash": existing["evidence_hash"],
            "recorded_at": existing["recorded_at"],
        }
        merged.update(overrides)
        conn.execute(
            "UPDATE control_epoch_causation_evidence SET cause_type = ?, evidence_json = ?, "
            "evidence_hash = ?, recorded_at = ? WHERE control_epoch_id = ?",
            (
                merged["cause_type"],
                merged["evidence_json"],
                merged["evidence_hash"],
                merged["recorded_at"],
                control_epoch_id,
            ),
        )
        conn.commit()
    finally:
        conn.close()


def _delete_causation_row(db_path: Path, control_epoch_id: str) -> None:
    conn = sqlite3.connect(db_path)
    try:
        _drop_causation_immutability_triggers(conn)
        conn.execute(
            "DELETE FROM control_epoch_causation_evidence WHERE control_epoch_id = ?",
            (control_epoch_id,),
        )
        conn.commit()
    finally:
        conn.close()


class TestReadControlActivationsCausationEvidenceAuthentication:
    """Phase 9 Packet B v6c remediation: `_read_control_activations` must
    authenticate a genuine `control_epochs` row's own `control_epoch_
    causation_evidence` row -- missing causation, non-canonical/duplicate-
    key evidence JSON, a hash mismatch, a cause/type mismatch, storage/
    timestamp drift, or a `control_epoch_id` that disagrees with
    `build_control_epoch_id(control_type, activated_at)` -- before any
    `BacktestResult` evidence is ever constructed. Every seeded epoch below
    is a genuine `Phase7DCapitalControlStore` mint-path row (never a
    hand-rolled insert); only the already-immutable `control_epoch_
    causation_evidence` row is deliberately tampered with afterward."""

    def _seed(self, tmp_path: Path) -> tuple[Path, str]:
        db_path = tmp_path / "risk_context.sqlite3"
        evaluated_at = datetime.now(UTC)
        verdict = _seed_low_daily_baseline_and_seed_control_epoch(
            db_path, high_equity=200000.0, low_equity=100000.0, evaluated_at=evaluated_at
        )
        assert verdict.control_epoch_id is not None
        return db_path, verdict.control_epoch_id

    def test_missing_causation_row_is_rejected(self, tmp_path: Path) -> None:
        db_path, control_epoch_id = self._seed(tmp_path)
        _delete_causation_row(db_path, control_epoch_id)

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_hash_mismatch_is_rejected(self, tmp_path: Path) -> None:
        db_path, control_epoch_id = self._seed(tmp_path)
        _overwrite_causation_row(db_path, control_epoch_id, evidence_hash="0" * 64)

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_duplicate_key_evidence_json_is_rejected(self, tmp_path: Path) -> None:
        db_path, control_epoch_id = self._seed(tmp_path)
        row = _causation_row(db_path, control_epoch_id)
        dup_key_json = row["evidence_json"][:-1] + ',"cause_type":"forged"}'
        recomputed_hash = hashlib.sha256(dup_key_json.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path,
            control_epoch_id,
            evidence_json=dup_key_json,
            evidence_hash=recomputed_hash,
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_noncanonical_evidence_json_bytes_are_rejected(self, tmp_path: Path) -> None:
        db_path, control_epoch_id = self._seed(tmp_path)
        row = _causation_row(db_path, control_epoch_id)
        whitespace_tampered = row["evidence_json"].replace(":", ": ")
        recomputed_hash = hashlib.sha256(whitespace_tampered.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path,
            control_epoch_id,
            evidence_json=whitespace_tampered,
            evidence_hash=recomputed_hash,
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_cause_type_column_disagreeing_with_control_type_is_rejected(
        self, tmp_path: Path
    ) -> None:
        db_path, control_epoch_id = self._seed(tmp_path)
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        parsed["cause_type"] = "drawdown_breach"
        forged_json = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
        recomputed_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path,
            control_epoch_id,
            cause_type="drawdown_breach",
            evidence_json=forged_json,
            evidence_hash=recomputed_hash,
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_embedded_cause_type_disagreeing_with_column_is_rejected(self, tmp_path: Path) -> None:
        db_path, control_epoch_id = self._seed(tmp_path)
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        parsed["cause_type"] = "drawdown_breach"
        forged_json = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
        recomputed_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path,
            control_epoch_id,
            evidence_json=forged_json,
            evidence_hash=recomputed_hash,
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_noncanonical_recorded_at_is_rejected(self, tmp_path: Path) -> None:
        db_path, control_epoch_id = self._seed(tmp_path)
        _overwrite_causation_row(db_path, control_epoch_id, recorded_at="2024-01-01T00:00:00Z")

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_control_epoch_id_not_matching_build_control_epoch_id_is_rejected(
        self, tmp_path: Path
    ) -> None:
        db_path, control_epoch_id = self._seed(tmp_path)
        conn = sqlite3.connect(db_path)
        try:
            conn.execute("DROP TRIGGER IF EXISTS trg_control_epochs_immutable_identity")
            conn.execute(
                "UPDATE control_epochs SET activated_at = ? WHERE control_epoch_id = ?",
                ("2024-01-01T00:00:00+00:00", control_epoch_id),
            )
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_noncanonical_activated_at_is_rejected(self, tmp_path: Path) -> None:
        db_path, control_epoch_id = self._seed(tmp_path)
        existing_recorded_at = _causation_row(db_path, control_epoch_id)["recorded_at"]
        noncanonical_activated_at = existing_recorded_at.replace("+00:00", "Z")
        conn = sqlite3.connect(db_path)
        try:
            conn.execute("DROP TRIGGER IF EXISTS trg_control_epochs_immutable_identity")
            conn.execute(
                "UPDATE control_epochs SET activated_at = ? WHERE control_epoch_id = ?",
                (noncanonical_activated_at, control_epoch_id),
            )
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_noncanonical_deactivated_at_is_rejected(self, tmp_path: Path) -> None:
        db_path, control_epoch_id = self._seed(tmp_path)
        conn = sqlite3.connect(db_path)
        try:
            # Real deactivation writes are trigger-enforced canonical --
            # dropping these (the same technique used elsewhere in this
            # class for control_epoch_id's own identity trigger) is what
            # lets this test construct the otherwise-unreachable corrupted
            # row this remediation's own read-path defense must still
            # reject on its own.
            conn.execute("DROP TRIGGER IF EXISTS trg_control_epochs_deactivation_authorized")
            conn.execute("DROP TRIGGER IF EXISTS trg_control_epochs_deactivation_one_way")
            conn.execute("DROP TRIGGER IF EXISTS trg_control_epochs_deactivation_calendar_valid")
            conn.execute(
                "UPDATE control_epochs SET deactivated_at = ? WHERE control_epoch_id = ?",
                ("2999-01-01T00:00:00Z", control_epoch_id),
            )
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_duplicate_causation_row_under_a_hostile_schema_without_pk_is_rejected(
        self, tmp_path: Path
    ) -> None:
        """`_authenticate_causation_evidence` must reject a duplicate
        `control_epoch_causation_evidence` row itself (`fetchall` +
        require-exactly-one), never merely rely on the production schema's
        own `PRIMARY KEY` constraint to guarantee uniqueness -- proven by
        recreating the table without that constraint (a hostile/corrupted
        schema) and inserting a genuine second row for the same
        `control_epoch_id`."""
        db_path, control_epoch_id = self._seed(tmp_path)
        existing = _causation_row(db_path, control_epoch_id)
        conn = sqlite3.connect(db_path)
        try:
            _drop_causation_immutability_triggers(conn)
            conn.execute(
                "ALTER TABLE control_epoch_causation_evidence "
                "RENAME TO control_epoch_causation_evidence_old"
            )
            conn.execute(
                "CREATE TABLE control_epoch_causation_evidence ("
                "control_epoch_id TEXT NOT NULL, cause_type TEXT NOT NULL, "
                "evidence_json TEXT NOT NULL, evidence_hash TEXT NOT NULL, "
                "recorded_at TEXT NOT NULL)"
            )
            conn.execute(
                "INSERT INTO control_epoch_causation_evidence "
                "SELECT * FROM control_epoch_causation_evidence_old"
            )
            conn.execute("DROP TABLE control_epoch_causation_evidence_old")
            conn.execute(
                "INSERT INTO control_epoch_causation_evidence "
                "(control_epoch_id, cause_type, evidence_json, evidence_hash, recorded_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    control_epoch_id,
                    existing["cause_type"],
                    existing["evidence_json"],
                    existing["evidence_hash"],
                    existing["recorded_at"],
                ),
            )
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_missing_embedded_cause_type_is_rejected(self, tmp_path: Path) -> None:
        db_path, control_epoch_id = self._seed(tmp_path)
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        del parsed["cause_type"]
        forged_json = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
        recomputed_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path,
            control_epoch_id,
            evidence_json=forged_json,
            evidence_hash=recomputed_hash,
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_missing_embedded_evaluated_at_is_rejected(self, tmp_path: Path) -> None:
        db_path, control_epoch_id = self._seed(tmp_path)
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        del parsed["evaluated_at"]
        forged_json = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
        recomputed_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path,
            control_epoch_id,
            evidence_json=forged_json,
            evidence_hash=recomputed_hash,
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_evaluated_at_disagreeing_with_activated_at_is_rejected(self, tmp_path: Path) -> None:
        """`evidence_json.evaluated_at` must exactly equal `control_epochs.
        activated_at`/`control_epoch_causation_evidence.recorded_at` -- a
        same-cause-type, hash-consistent, individually-canonical but
        causally-unrelated `evaluated_at` must still be rejected."""
        db_path, control_epoch_id = self._seed(tmp_path)
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        parsed["evaluated_at"] = "2024-01-01T00:00:00+00:00"
        forged_json = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
        recomputed_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path,
            control_epoch_id,
            evidence_json=forged_json,
            evidence_hash=recomputed_hash,
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)


def _seed_drawdown_only_control_epoch(
    db_path: Path, *, high_water_mark_equity: float, breach_equity: float, evaluated_at: datetime
):
    """Phase 9 Packet B v6a remediation, invariant (F): seeds a real,
    high-water-mark-only `RiskContextService` breach -- never daily loss.
    First advances the durable high-water mark from a genuinely higher
    equity (`synchronize_high_water_mark`, the same production seam
    `AdmissionExecutionGateway.advance` calls every bar), then rolls
    *that same, lower* `breach_equity` in as today's own daily-loss
    baseline (`roll_daily_baseline_for_new_trading_day`) -- so evaluating
    an entry at that identical `breach_equity` measures exactly 0% daily
    loss (safe) while still measuring a genuine drawdown from the earlier,
    higher high-water mark. The real `Phase7DCapitalControlStore.
    mint_drawdown_breach_epoch_using_connection` production mint path mints
    the epoch; nothing here hand-rolls a row."""
    hwm_broker = _ControlBreachBroker(high_water_mark_equity)
    hwm_service = RiskContextService.bootstrap(
        db_path=db_path, broker=hwm_broker, atr_provider=_NeverCalledAtrProvider()
    )
    hwm_service.synchronize_high_water_mark(observed_at=evaluated_at)
    RiskContextService._reset_for_testing()

    baseline_broker = _ControlBreachBroker(breach_equity)
    baseline_service = RiskContextService.bootstrap(
        db_path=db_path, broker=baseline_broker, atr_provider=_NeverCalledAtrProvider()
    )
    baseline_service.roll_daily_baseline_for_new_trading_day(observed_at=evaluated_at)
    RiskContextService._reset_for_testing()

    breach_service = RiskContextService.bootstrap(
        db_path=db_path, broker=baseline_broker, atr_provider=_NeverCalledAtrProvider()
    )
    entry_bar = Bar(
        symbol="SPY",
        timeframe=_TF,
        start=evaluated_at - timedelta(minutes=1),
        end=evaluated_at,
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1000.0,
    )
    signal = Signal(
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        timeframe=_TF,
        action=SignalAction.ENTER_LONG,
        decision_time=evaluated_at,
        reason="drawdown-only control activation test",
    )
    verdict = breach_service.evaluate_and_admit_entry(
        signal=signal,
        source_bar=entry_bar,
        economic_expiry_at=evaluated_at + timedelta(days=365),
        entry_reservation_expires_at=evaluated_at + timedelta(hours=1),
        evaluated_at=evaluated_at,
        ownership_token="owner-1",
    )
    RiskContextService._reset_for_testing()
    return verdict


class TestDrawdownOnlyControlActivationProductionMintReadArtifact:
    """Phase 9 Packet B v6a remediation, invariant (F): a genuine
    `RiskContextService` drawdown-only breach -- with daily loss safe (0%
    loss against today's own baseline) -- is minted through the real
    production path, read back by `_read_control_activations`, and reaches
    the real `run_backtest` artifact set."""

    def test_genuine_drawdown_breach_with_daily_loss_safe_is_minted_and_read(
        self, tmp_path: Path
    ) -> None:
        db_path = tmp_path / "risk_context.sqlite3"
        evaluated_at = datetime.now(UTC)
        verdict = _seed_drawdown_only_control_epoch(
            db_path,
            high_water_mark_equity=200000.0,
            breach_equity=170000.0,
            evaluated_at=evaluated_at,
        )

        assert verdict.outcome == "REJECTED"
        assert verdict.control_epoch_id is not None

        activations = runner_module._read_control_activations(db_path)

        assert len(activations) == 1
        assert activations[0].control_epoch_id == verdict.control_epoch_id
        assert activations[0].control_type == "drawdown_breach"
        # Daily loss safe: no daily_loss_breach activation was ever minted
        # alongside the genuine drawdown_breach.
        assert all(a.control_type != "daily_loss_breach" for a in activations)

    def test_genuine_drawdown_breach_reaches_the_run_backtest_artifact(
        self, tmp_path: Path
    ) -> None:
        """The exact genuine tuple `_read_control_activations` returns
        against the real, production-minted db above is fed through the
        real `run_backtest` -> `BacktestArtifactWriter` path (only
        `_read_control_activations` itself is patched, to the *already
        genuine* evidence -- never a hand-built canned value), proving it
        reaches both `metrics.json` and the independent `control_
        activations.jsonl` artifact."""
        db_path = tmp_path / "risk_context.sqlite3"
        evaluated_at = datetime.now(UTC)
        _seed_drawdown_only_control_epoch(
            db_path,
            high_water_mark_equity=200000.0,
            breach_equity=170000.0,
            evaluated_at=evaluated_at,
        )
        genuine_activations = runner_module._read_control_activations(db_path)
        assert genuine_activations

        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        with patch.object(
            runner_module, "_read_control_activations", return_value=genuine_activations
        ):
            result_dir = run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

        metrics_payload = json.loads((result_dir / "metrics.json").read_text(encoding="utf-8"))
        assert metrics_payload["control_activations"] == [
            {
                "control_epoch_id": genuine_activations[0].control_epoch_id,
                "control_type": "drawdown_breach",
                "activated_at": genuine_activations[0]
                .activated_at.isoformat()
                .replace("+00:00", "Z"),
                "deactivated_at": None,
            }
        ]
        jsonl_lines = (
            (result_dir / "control_activations.jsonl").read_text(encoding="utf-8").splitlines()
        )
        assert len(jsonl_lines) == 1
        assert json.loads(jsonl_lines[0])["control_type"] == "drawdown_breach"


def _seed_causation_row_for_cause_type(tmp_path: Path, cause_type: str) -> tuple[Path, str]:
    """Seeds one genuine `Phase7DCapitalControlStore` mint-path control
    epoch for `cause_type` (Phase 9 Packet B remediation, Important finding
    2) -- `daily_loss_breach` via `_seed_low_daily_baseline_and_seed_
    control_epoch`, `drawdown_breach` via `_seed_drawdown_only_control_
    epoch`; never a hand-rolled row."""
    db_path = tmp_path / "risk_context.sqlite3"
    evaluated_at = datetime.now(UTC)
    if cause_type == "daily_loss_breach":
        verdict = _seed_low_daily_baseline_and_seed_control_epoch(
            db_path, high_equity=200000.0, low_equity=100000.0, evaluated_at=evaluated_at
        )
    elif cause_type == "drawdown_breach":
        verdict = _seed_drawdown_only_control_epoch(
            db_path,
            high_water_mark_equity=200000.0,
            breach_equity=170000.0,
            evaluated_at=evaluated_at,
        )
    else:  # pragma: no cover - defensive, parametrize list is closed
        raise AssertionError(f"unsupported cause_type {cause_type!r}")
    assert verdict.control_epoch_id is not None
    return db_path, verdict.control_epoch_id


@pytest.mark.parametrize("cause_type", ["daily_loss_breach", "drawdown_breach"])
class TestControlCausationEvidenceV2SchemaAuthentication:
    """Phase 9 Packet B remediation, Important finding 2: `_authenticate_
    causation_evidence` must require exact `schema_version == 2` and the
    complete mandatory cause-specific v2 field set/types/invariants both
    genuine `Phase7DCapitalControlStore._prepare_daily_loss_breach_
    evidence`/`_prepare_drawdown_breach_evidence` mint paths actually embed
    -- never merely `cause_type`/`evaluated_at` alone. Every seeded epoch
    below is a genuine production mint (`_seed_causation_row_for_cause_
    type`); only the already-immutable `evidence_json` is tampered with
    afterward, cause-parameterized across both real cause types."""

    def test_genuine_evidence_is_accepted(self, tmp_path: Path, cause_type: str) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)

        activations = runner_module._read_control_activations(db_path)

        assert len(activations) == 1
        assert activations[0].control_epoch_id == control_epoch_id

    def test_missing_schema_version_is_rejected(self, tmp_path: Path, cause_type: str) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        del parsed["schema_version"]
        forged_json = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
        recomputed_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path, control_epoch_id, evidence_json=forged_json, evidence_hash=recomputed_hash
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="schema_version"):
            runner_module._read_control_activations(db_path)

    def test_unknown_schema_version_is_rejected(self, tmp_path: Path, cause_type: str) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        parsed["schema_version"] = 999
        forged_json = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
        recomputed_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path, control_epoch_id, evidence_json=forged_json, evidence_hash=recomputed_hash
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="schema_version"):
            runner_module._read_control_activations(db_path)

    def test_underspecified_two_field_payload_is_rejected(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        forged = {"cause_type": parsed["cause_type"], "evaluated_at": parsed["evaluated_at"]}
        forged_json = json.dumps(forged, sort_keys=True, separators=(",", ":"))
        recomputed_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path, control_epoch_id, evidence_json=forged_json, evidence_hash=recomputed_hash
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_missing_cause_specific_field_is_rejected(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        del parsed["policy_hash"]
        forged_json = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
        recomputed_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path, control_epoch_id, evidence_json=forged_json, evidence_hash=recomputed_hash
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="policy_hash"):
            runner_module._read_control_activations(db_path)

    def test_wrong_type_field_is_rejected(self, tmp_path: Path, cause_type: str) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        parsed["is_breached"] = "true"
        forged_json = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
        recomputed_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path, control_epoch_id, evidence_json=forged_json, evidence_hash=recomputed_hash
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="is_breached"):
            runner_module._read_control_activations(db_path)

    def test_inappropriate_cause_specific_shape_is_rejected(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        """The anchor-equity field embedded must match this cause_type's own
        production field name (`daily_baseline_equity` for
        daily_loss_breach, `high_water_mark_equity` for drawdown_breach) --
        swapping in the other cause's own anchor field name is an
        inappropriate cause-specific shape and must still be rejected."""
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        own_field = (
            "daily_baseline_equity"
            if cause_type == "daily_loss_breach"
            else "high_water_mark_equity"
        )
        other_field = (
            "high_water_mark_equity"
            if cause_type == "daily_loss_breach"
            else "daily_baseline_equity"
        )
        parsed[other_field] = parsed.pop(own_field)
        forged_json = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
        recomputed_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()
        _overwrite_causation_row(
            db_path, control_epoch_id, evidence_json=forged_json, evidence_hash=recomputed_hash
        )

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)


_CAUSATION_EVIDENCE_OTHER_EVALUATOR_VERSION = {
    "daily_loss_breach": "drawdown_guard_v1",
    "drawdown_breach": "daily_loss_guard_v1",
}
_CAUSATION_EVIDENCE_ANCHOR_FIELD_BY_CAUSE = {
    "daily_loss_breach": "daily_baseline_equity",
    "drawdown_breach": "high_water_mark_equity",
}


def _forge_causation_field(db_path: Path, control_epoch_id: str, **field_overrides: object) -> None:
    """Tampers one or more fields of an already-immutable genuine
    `control_epoch_causation_evidence` row's `evidence_json`, re-serializing
    canonically and recomputing `evidence_hash` so `_authenticate_
    causation_evidence`'s own hash/canonical-serialization checks still
    pass -- isolating each regression to exactly the semantic check under
    test."""
    row = _causation_row(db_path, control_epoch_id)
    parsed = json.loads(row["evidence_json"])
    parsed.update(field_overrides)
    forged_json = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
    recomputed_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()
    _overwrite_causation_row(
        db_path, control_epoch_id, evidence_json=forged_json, evidence_hash=recomputed_hash
    )


@pytest.mark.parametrize("cause_type", ["daily_loss_breach", "drawdown_breach"])
class TestControlCausationEvidenceV2SemanticAuthentication:
    """Phase 9 Packet B causation remediation follow-up: `_authenticate_
    causation_evidence_v2_shape`/`_authenticate_causation_evidence_anchor_
    row` must authenticate the actual cause-specific v2 *semantic* contract
    -- never merely a nonempty/Decimal-parseable string -- exact cause-to-
    evaluator-version mapping, canonical account/exposure snapshot identity
    formats, finite Decimal strings within the exact production bounds
    (positive account/anchor equities, the [0, 100] percent limit domain,
    no NaN/Infinity/negative zero), cause-appropriate deterministic anchor
    identity shape, and -- this database always persists the referenced
    anchor authority alongside `control_epoch_causation_evidence` -- that
    the referenced anchor row actually exists and its own equity/timestamp
    agree. Every seeded epoch below is a genuine `Phase7DCapitalControlStore`
    mint-path row; only the already-immutable `evidence_json` is tampered
    with afterward."""

    def test_cross_cause_evaluator_version_is_rejected(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        wrong_version = _CAUSATION_EVIDENCE_OTHER_EVALUATOR_VERSION[cause_type]
        _forge_causation_field(db_path, control_epoch_id, evaluator_version=wrong_version)

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="evaluator_version"):
            runner_module._read_control_activations(db_path)

    def test_malformed_anchor_event_id_is_rejected(self, tmp_path: Path, cause_type: str) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        _forge_causation_field(db_path, control_epoch_id, anchor_event_id="unrelated-anchor")

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="anchor_event_id"):
            runner_module._read_control_activations(db_path)

    def test_other_cause_shaped_anchor_event_id_is_rejected(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        """A syntactically hash-shaped anchor_event_id stolen from the
        *other* cause type's own identity namespace (e.g. a real
        `high_water_mark_events`-shaped id substituted into a
        `daily_loss_breach` row) must still be rejected -- anchor identity
        shape is cause-specific, not merely 'looks like a hash'."""
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        other_shape = "hwe-" + "0" * 16 if cause_type == "daily_loss_breach" else "dbe-" + "0" * 32
        _forge_causation_field(db_path, control_epoch_id, anchor_event_id=other_shape)

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="anchor_event_id"):
            runner_module._read_control_activations(db_path)

    def test_well_formed_but_unlinked_anchor_event_id_is_rejected(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        """A correctly cause-shaped anchor_event_id that does not
        correspond to any persisted anchor row (a wrong/unlinked anchor)
        must be rejected -- format alone is never sufficient when this same
        database persists the actual anchor authority."""
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        unlinked = "dbe-" + "0" * 32 if cause_type == "daily_loss_breach" else "hwe-" + "0" * 16
        _forge_causation_field(db_path, control_epoch_id, anchor_event_id=unlinked)

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="anchor_event_id"):
            runner_module._read_control_activations(db_path)

    def test_malformed_exposure_ledger_snapshot_identity_is_rejected(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        _forge_causation_field(
            db_path,
            control_epoch_id,
            exposure_ledger_snapshot_identity="not-a-snapshot-identity",
        )

        with pytest.raises(
            RunBacktestControlEvidenceIntegrityError, match="exposure_ledger_snapshot_identity"
        ):
            runner_module._read_control_activations(db_path)

    def test_nan_limit_pct_is_rejected(self, tmp_path: Path, cause_type: str) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        _forge_causation_field(db_path, control_epoch_id, limit_pct="NaN")

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="limit_pct"):
            runner_module._read_control_activations(db_path)

    def test_infinite_limit_pct_is_rejected(self, tmp_path: Path, cause_type: str) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        _forge_causation_field(db_path, control_epoch_id, limit_pct="Infinity")

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="limit_pct"):
            runner_module._read_control_activations(db_path)

    def test_out_of_domain_limit_pct_is_rejected(self, tmp_path: Path, cause_type: str) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        _forge_causation_field(db_path, control_epoch_id, limit_pct="150")

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="limit_pct"):
            runner_module._read_control_activations(db_path)

    def test_negative_zero_limit_pct_is_normalized_and_genuine_breach_accepted(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        """`limit_pct='-0.0'` is a value a genuine `RiskConfig` percent
        field can legitimately serialize as (`PercentagePolicyField`'s own
        `ge=0` float validation admits `-0.0`, and `repr(-0.0) ==
        '-0.0'`) -- production's own evaluators never choke on it because
        `risk.position_limits._canonical_unsigned_percent` collapses it to
        unsigned `Decimal(0)` before ever multiplying by it. This row's own
        genuine `account_equity` is already below its anchor (a real
        decline), so at an effective 0% limit it is still a genuine
        breach and must be accepted -- never rejected, and never leak a
        raw (untyped) `ValueError` from the exact-arithmetic predicate."""
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        anchor_field = _CAUSATION_EVIDENCE_ANCHOR_FIELD_BY_CAUSE[cause_type]
        assert Decimal(parsed["account_equity"]) <= Decimal(parsed[anchor_field])
        _forge_causation_field(db_path, control_epoch_id, limit_pct="-0.0")

        activations = runner_module._read_control_activations(db_path)

        assert len(activations) == 1
        assert activations[0].control_epoch_id == control_epoch_id

    def test_negative_account_equity_is_rejected(self, tmp_path: Path, cause_type: str) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        _forge_causation_field(db_path, control_epoch_id, account_equity="-1")

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="account_equity"):
            runner_module._read_control_activations(db_path)

    def test_negative_zero_account_equity_is_rejected(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        _forge_causation_field(db_path, control_epoch_id, account_equity="-0")

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="account_equity"):
            runner_module._read_control_activations(db_path)

    def test_infinite_account_equity_is_rejected(self, tmp_path: Path, cause_type: str) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        _forge_causation_field(db_path, control_epoch_id, account_equity="Infinity")

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match="account_equity"):
            runner_module._read_control_activations(db_path)

    def test_negative_anchor_equity_is_rejected(self, tmp_path: Path, cause_type: str) -> None:
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        anchor_field = _CAUSATION_EVIDENCE_ANCHOR_FIELD_BY_CAUSE[cause_type]
        _forge_causation_field(db_path, control_epoch_id, **{anchor_field: "-1"})

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match=anchor_field):
            runner_module._read_control_activations(db_path)

    def test_negative_zero_anchor_equity_is_rejected(self, tmp_path: Path, cause_type: str) -> None:
        """Unlike `limit_pct`, the anchor-equity field must be strictly
        positive -- negative zero must remain rejected, never normalized
        to an accepted zero (a genuine anchor can never be $0)."""
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        anchor_field = _CAUSATION_EVIDENCE_ANCHOR_FIELD_BY_CAUSE[cause_type]
        _forge_causation_field(db_path, control_epoch_id, **{anchor_field: "-0"})

        with pytest.raises(RunBacktestControlEvidenceIntegrityError, match=anchor_field):
            runner_module._read_control_activations(db_path)

    def test_anchor_row_equity_mismatch_is_rejected(self, tmp_path: Path, cause_type: str) -> None:
        """A syntactically valid, positive, finite anchor-equity value that
        simply disagrees with what this same database's own persisted
        anchor row actually recorded must be rejected -- evidence can never
        self-authorize an anchor value the persisted authority disagrees
        with."""
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        anchor_field = _CAUSATION_EVIDENCE_ANCHOR_FIELD_BY_CAUSE[cause_type]
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        genuine_value = Decimal(parsed[anchor_field])
        forged_value = str(genuine_value + 1)
        _forge_causation_field(db_path, control_epoch_id, **{anchor_field: forged_value})

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_above_anchor_account_equity_cannot_breach_is_rejected(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        """`account_equity` strictly *above* the persisted anchor equity can
        never constitute a breach against a nonnegative limit_pct -- even
        with the real anchor id/equity, a valid evaluator/snapshot identity/
        canonical timestamps, and `is_breached=true`, `evidence_json.
        is_breached` alone must never be trusted; the row must be rejected
        because the persisted numbers themselves do not satisfy the
        production breach predicate."""
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        anchor_field = _CAUSATION_EVIDENCE_ANCHOR_FIELD_BY_CAUSE[cause_type]
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        anchor_equity = Decimal(parsed[anchor_field])
        above_anchor_equity = str(anchor_equity + 1)
        _forge_causation_field(db_path, control_epoch_id, account_equity=above_anchor_equity)

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_positive_sub_threshold_decline_is_rejected(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        """A genuine decline from the anchor that is nevertheless too small
        to cross this row's own real `limit_pct` threshold must be
        rejected -- a real, but insufficient, loss can never mint a
        genuine breach."""
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        anchor_field = _CAUSATION_EVIDENCE_ANCHOR_FIELD_BY_CAUSE[cause_type]
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        anchor_equity = Decimal(parsed[anchor_field])
        limit_pct = Decimal(parsed["limit_pct"])
        boundary_equity = anchor_equity - (anchor_equity * limit_pct) / Decimal(100)
        sub_threshold_equity = boundary_equity + 1
        assert sub_threshold_equity < anchor_equity
        _forge_causation_field(db_path, control_epoch_id, account_equity=str(sub_threshold_equity))

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_100_percent_limit_with_positive_equity_is_impossible_and_rejected(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        """At `limit_pct=100`, the production predicate `100 * anchor >=
        100 * equity + anchor * limit_pct` reduces to `equity <= 0` -- no
        strictly positive `account_equity` can ever breach it, regardless
        of how large the real decline from anchor was. Only `limit_pct` is
        forged; `account_equity` is left at this row's own genuine
        (already-breaching-under-the-real-limit) value."""
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        _forge_causation_field(db_path, control_epoch_id, limit_pct="100")

        with pytest.raises(RunBacktestControlEvidenceIntegrityError):
            runner_module._read_control_activations(db_path)

    def test_exact_threshold_boundary_equity_is_accepted(
        self, tmp_path: Path, cause_type: str
    ) -> None:
        """Boundary equality must remain breached exactly as `risk.
        daily_loss_guard`/`risk.drawdown_guard` themselves define (`100 *
        anchor >= 100 * equity + anchor * limit_pct` uses `>=`, not `>`) --
        an `account_equity` landing exactly on the threshold is a genuine
        breach and must still be accepted, not rejected by an
        over-strict recomputation."""
        db_path, control_epoch_id = _seed_causation_row_for_cause_type(tmp_path, cause_type)
        anchor_field = _CAUSATION_EVIDENCE_ANCHOR_FIELD_BY_CAUSE[cause_type]
        row = _causation_row(db_path, control_epoch_id)
        parsed = json.loads(row["evidence_json"])
        anchor_equity = Decimal(parsed[anchor_field])
        limit_pct = Decimal(parsed["limit_pct"])
        boundary_equity = anchor_equity - (anchor_equity * limit_pct) / Decimal(100)
        _forge_causation_field(db_path, control_epoch_id, account_equity=str(boundary_equity))

        activations = runner_module._read_control_activations(db_path)

        assert len(activations) == 1
        assert activations[0].control_epoch_id == control_epoch_id


class TestRunBacktestControlActivationWiring:
    def test_normal_run_writes_empty_control_activations(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])

        result_dir = run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

        payload = json.loads((result_dir / "metrics.json").read_text(encoding="utf-8"))
        assert payload["control_activations"] == []

    def test_genuine_activation_is_read_before_the_ephemeral_db_is_removed(
        self, tmp_path: Path
    ) -> None:
        """Proves `run_backtest` itself wires `_read_control_activations`
        into `metrics.control_activations` before the ephemeral
        `risk_context.sqlite3` working state is removed (see
        `run_backtest`'s own `finally` cleanup) -- monkeypatched to a
        canned, `ControlActivationRecord`-shaped return so this test does
        not need to also fight the full engine/strategy admission path;
        the read side against a real database is separately proven by
        `TestReadControlActivations` above."""
        config_path = _write_config(tmp_path)
        data_path = _write_bars(tmp_path, "spy.jsonl", [_bar_payload("SPY", 0)])
        canned = (
            ControlActivationRecord(
                control_epoch_id="epoch-1",
                control_type="drawdown_breach",
                activated_at=NOW,
                deactivated_at=None,
            ),
        )
        with patch.object(runner_module, "_read_control_activations", return_value=canned):
            result_dir = run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

        payload = json.loads((result_dir / "metrics.json").read_text(encoding="utf-8"))
        assert payload["control_activations"] == [
            {
                "control_epoch_id": "epoch-1",
                "control_type": "drawdown_breach",
                "activated_at": NOW.isoformat().replace("+00:00", "Z"),
                "deactivated_at": None,
            }
        ]

    def test_activations_outside_the_scoring_window_are_excluded(self, tmp_path: Path) -> None:
        config_path = _write_config(tmp_path)
        bars = [_bar_payload("SPY", i) for i in range(3)]
        data_path = _write_bars(tmp_path, "spy.jsonl", bars)
        # `outside` both began and (genuinely) ended strictly before
        # score_start -- its real active interval never overlaps the
        # scoring window at all.
        outside = ControlActivationRecord(
            control_epoch_id="epoch-outside",
            control_type="daily_loss_breach",
            activated_at=NOW - timedelta(hours=1),
            deactivated_at=NOW - timedelta(minutes=30),
        )
        inside = ControlActivationRecord(
            control_epoch_id="epoch-inside",
            control_type="daily_loss_breach",
            activated_at=NOW + timedelta(minutes=1),
            deactivated_at=None,
        )
        with patch.object(
            runner_module, "_read_control_activations", return_value=(outside, inside)
        ):
            result_dir = run_backtest(
                str(config_path),
                [str(data_path)],
                str(tmp_path / "out"),
                score_start=NOW,
                score_end=NOW + timedelta(minutes=2),
            )

        payload = json.loads((result_dir / "metrics.json").read_text(encoding="utf-8"))
        epoch_ids = [row["control_epoch_id"] for row in payload["control_activations"]]
        assert epoch_ids == ["epoch-inside"]

    def test_warmup_activation_still_active_at_the_boundary_is_retained(
        self, tmp_path: Path
    ) -> None:
        """Phase 9 Packet B v6a remediation, invariant (D): a control
        activation that began *before* score_start during warmup replay and
        is still active (never deactivated) when scoring begins must be
        retained -- it genuinely overlaps the scoring window even though it
        never literally activated inside it."""
        config_path = _write_config(tmp_path)
        bars = [_bar_payload("SPY", i) for i in range(3)]
        data_path = _write_bars(tmp_path, "spy.jsonl", bars)
        warmup_still_active = ControlActivationRecord(
            control_epoch_id="epoch-warmup",
            control_type="drawdown_breach",
            activated_at=NOW - timedelta(hours=1),
            deactivated_at=None,
        )
        deactivated_during_window = ControlActivationRecord(
            control_epoch_id="epoch-during",
            control_type="daily_loss_breach",
            activated_at=NOW - timedelta(minutes=30),
            deactivated_at=NOW + timedelta(minutes=1),
        )
        deactivated_exactly_at_score_start = ControlActivationRecord(
            control_epoch_id="epoch-boundary",
            control_type="daily_loss_breach",
            activated_at=NOW - timedelta(minutes=45),
            deactivated_at=NOW,
        )
        with patch.object(
            runner_module,
            "_read_control_activations",
            return_value=(
                warmup_still_active,
                deactivated_exactly_at_score_start,
                deactivated_during_window,
            ),
        ):
            result_dir = run_backtest(
                str(config_path),
                [str(data_path)],
                str(tmp_path / "out"),
                score_start=NOW,
                score_end=NOW + timedelta(minutes=2),
            )

        payload = json.loads((result_dir / "metrics.json").read_text(encoding="utf-8"))
        epoch_ids = {row["control_epoch_id"] for row in payload["control_activations"]}
        assert epoch_ids == {"epoch-warmup", "epoch-during"}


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


# ---------------------------------------------------------------------------
# CLI: scripts/run_backtest.py capital-safety-ineligible sidecar transport
# ---------------------------------------------------------------------------


def _build_capital_safety_evidence(**overrides: object):
    entry_decision_time = datetime(2026, 1, 2, tzinfo=UTC)
    fields = (
        dict(
            reason_code="partial_fill_entry_no_episode_protective_exit_relationship_mismatch",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            timeframe="15minute:session_open",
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
        | overrides
    )
    digest = runner_module._capital_safety_evidence_digest(
        runner_module.CapitalSafetyIneligibilityEvidence.model_construct(
            evidence_digest="0" * 64, **fields
        )
    )
    return runner_module.CapitalSafetyIneligibilityEvidence(evidence_digest=digest, **fields)


def _raise_capital_safety_ineligible(*_args: object, **_kwargs: object):
    raise runner_module.RunBacktestCapitalSafetyIneligibleError(
        _build_capital_safety_evidence(), run_id="run-cli-test-0001"
    )


class TestCliCapitalSafetyIneligibleSidecar:
    """Focused CLI-transport tests: `run_backtest` is monkeypatched to raise
    a controlled `RunBacktestCapitalSafetyIneligibleError` directly -- the
    underlying real SQLite classification graph is already covered end-to-
    end by tests/backtest/test_runner_capital_safety.py. This class only
    proves scripts/run_backtest.py's own sidecar-write/exit-code transport
    (module docstring, "Capital-safety-ineligible transport")."""

    def test_writes_versioned_sidecar_and_exits_dedicated_code(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        import scripts.run_backtest as cli_module

        monkeypatch.setattr(cli_module, "run_backtest", _raise_capital_safety_ineligible)
        output_dir = tmp_path / "out"

        exit_code = cli_module.main(
            [
                "--config",
                str(tmp_path / "unused-config.yaml"),
                "--data",
                str(tmp_path / "unused-data.jsonl"),
                "--output",
                str(output_dir),
            ]
        )

        assert exit_code == cli_module.CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE
        sidecar_path = output_dir / cli_module.CAPITAL_SAFETY_SIDECAR_FILENAME
        assert sidecar_path.is_file()
        payload = json.loads(sidecar_path.read_text(encoding="utf-8"))
        assert payload["schema_version"] == cli_module.CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION
        assert payload["run_id"] == "run-cli-test-0001"
        # Phase 9 sidecar-substitution remediation: a bare standalone
        # invocation (neither internal flag given) always emits an explicit
        # null binding -- never omits the fields, never invents a value.
        assert payload["validation_run_key_digest"] is None
        assert payload["validation_candidate_hash"] is None
        assert payload["evidence"]["reason_code"] == (
            "partial_fill_entry_no_episode_protective_exit_relationship_mismatch"
        )
        content_hash = payload.pop("content_hash")
        recomputed = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        assert content_hash == recomputed
        captured = capsys.readouterr()
        assert "Traceback" not in captured.err
        assert captured.out == ""

    def test_writes_versioned_sidecar_with_validation_binding_when_both_flags_given(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Phase 9 sidecar-substitution remediation: when
        `--validation-run-key-digest`/`--validation-candidate-hash` are both
        given (the shape `tradebot.backtest.validation_runner` always uses),
        the sidecar carries them exactly, and they participate in
        `content_hash` -- a substitution of either after the fact is caught
        by `content_hash` alone."""
        import scripts.run_backtest as cli_module

        monkeypatch.setattr(cli_module, "run_backtest", _raise_capital_safety_ineligible)
        output_dir = tmp_path / "out"
        run_key_digest = "a" * 64
        candidate_hash = "b" * 64

        exit_code = cli_module.main(
            [
                "--config",
                str(tmp_path / "unused-config.yaml"),
                "--data",
                str(tmp_path / "unused-data.jsonl"),
                "--output",
                str(output_dir),
                "--validation-run-key-digest",
                run_key_digest,
                "--validation-candidate-hash",
                candidate_hash,
            ]
        )

        assert exit_code == cli_module.CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE
        sidecar_path = output_dir / cli_module.CAPITAL_SAFETY_SIDECAR_FILENAME
        payload = json.loads(sidecar_path.read_text(encoding="utf-8"))
        assert payload["validation_run_key_digest"] == run_key_digest
        assert payload["validation_candidate_hash"] == candidate_hash
        content_hash = payload.pop("content_hash")
        recomputed = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        assert content_hash == recomputed
        captured = capsys.readouterr()
        assert "Traceback" not in captured.err

    def test_one_validation_binding_flag_without_the_other_is_ordinary_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """`--validation-run-key-digest`/`--validation-candidate-hash` are a
        both-or-neither internal pair -- exactly one given is an ordinary
        refusal (exit 1), never the dedicated capital-safety exit code, and
        `run_backtest` is never even called."""
        import scripts.run_backtest as cli_module

        called = False

        def _fail_if_called(*_args: object, **_kwargs: object):
            nonlocal called
            called = True
            raise AssertionError("run_backtest must not be called")

        monkeypatch.setattr(cli_module, "run_backtest", _fail_if_called)
        output_dir = tmp_path / "out"

        exit_code = cli_module.main(
            [
                "--config",
                str(tmp_path / "unused-config.yaml"),
                "--data",
                str(tmp_path / "unused-data.jsonl"),
                "--output",
                str(output_dir),
                "--validation-run-key-digest",
                "a" * 64,
            ]
        )

        assert exit_code == 1
        assert called is False
        captured = capsys.readouterr()
        assert "run_backtest refused" in captured.err
        assert "must be supplied together" in captured.err
        assert "Traceback" not in captured.err

    def test_malformed_validation_binding_flag_is_ordinary_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A well-formed-both-or-neither but non-SHA-256 value is still an
        ordinary refusal, never silently accepted into the sidecar."""
        import scripts.run_backtest as cli_module

        monkeypatch.setattr(cli_module, "run_backtest", _raise_capital_safety_ineligible)
        output_dir = tmp_path / "out"

        exit_code = cli_module.main(
            [
                "--config",
                str(tmp_path / "unused-config.yaml"),
                "--data",
                str(tmp_path / "unused-data.jsonl"),
                "--output",
                str(output_dir),
                "--validation-run-key-digest",
                "not-a-sha256",
                "--validation-candidate-hash",
                "b" * 64,
            ]
        )

        assert exit_code == 1
        assert not (output_dir / cli_module.CAPITAL_SAFETY_SIDECAR_FILENAME).exists()
        captured = capsys.readouterr()
        assert "run_backtest refused" in captured.err
        assert "Traceback" not in captured.err

    def test_preexisting_sidecar_is_ordinary_fatal_and_left_untouched(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        import scripts.run_backtest as cli_module

        monkeypatch.setattr(cli_module, "run_backtest", _raise_capital_safety_ineligible)
        output_dir = tmp_path / "out"
        output_dir.mkdir()
        sidecar_path = output_dir / cli_module.CAPITAL_SAFETY_SIDECAR_FILENAME
        sidecar_path.write_text("pre-existing-content", encoding="utf-8")

        exit_code = cli_module.main(
            [
                "--config",
                str(tmp_path / "unused-config.yaml"),
                "--data",
                str(tmp_path / "unused-data.jsonl"),
                "--output",
                str(output_dir),
            ]
        )

        assert exit_code == 1
        assert sidecar_path.read_text(encoding="utf-8") == "pre-existing-content"
        captured = capsys.readouterr()
        assert "run_backtest refused" in captured.err
        assert "Traceback" not in captured.err

    def test_write_failure_is_ordinary_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        import scripts.run_backtest as cli_module

        monkeypatch.setattr(cli_module, "run_backtest", _raise_capital_safety_ineligible)
        # `--output` names a path already occupied by a plain file, so
        # `_write_capital_safety_sidecar`'s own `path.parent.mkdir(...)`
        # fails closed with a real OSError -- never a silently swallowed
        # write.
        output_dir = tmp_path / "out-is-a-file"
        output_dir.write_text("occupied", encoding="utf-8")

        exit_code = cli_module.main(
            [
                "--config",
                str(tmp_path / "unused-config.yaml"),
                "--data",
                str(tmp_path / "unused-data.jsonl"),
                "--output",
                str(output_dir),
            ]
        )

        assert exit_code == 1
        captured = capsys.readouterr()
        assert "run_backtest refused" in captured.err
        assert "Traceback" not in captured.err

    def test_sidecar_missing_after_write_is_ordinary_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        import scripts.run_backtest as cli_module

        monkeypatch.setattr(cli_module, "run_backtest", _raise_capital_safety_ineligible)
        # A publish that never actually lands the file at its final path
        # must still be treated as ordinary fatal, never the dedicated
        # capital-safety exit code.
        monkeypatch.setattr("scripts.run_backtest.os.link", lambda *_a, **_k: None)
        output_dir = tmp_path / "out"

        exit_code = cli_module.main(
            [
                "--config",
                str(tmp_path / "unused-config.yaml"),
                "--data",
                str(tmp_path / "unused-data.jsonl"),
                "--output",
                str(output_dir),
            ]
        )

        assert exit_code == 1
        sidecar_path = output_dir / cli_module.CAPITAL_SAFETY_SIDECAR_FILENAME
        assert not sidecar_path.exists()
        captured = capsys.readouterr()
        assert "run_backtest refused" in captured.err
        assert not list(output_dir.glob(".*.tmp"))

    def test_concurrent_destination_creation_is_never_overwritten(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Simulates a concurrent writer that creates the destination file
        in the exact window between this process fsyncing its own temp
        file and calling `os.link` -- the closed exists()-then-`os.replace`
        race. The real `os.link` must then fail atomically with
        `FileExistsError`, leaving the concurrent writer's content wholly
        untouched."""
        import scripts.run_backtest as cli_module

        monkeypatch.setattr(cli_module, "run_backtest", _raise_capital_safety_ineligible)
        output_dir = tmp_path / "out"
        output_dir.mkdir()
        sidecar_path = output_dir / cli_module.CAPITAL_SAFETY_SIDECAR_FILENAME
        real_link = os.link

        def _link_after_concurrent_writer_wins(src: object, dst: object) -> None:
            Path(dst).write_text("concurrent-writer-content", encoding="utf-8")
            real_link(src, dst)

        monkeypatch.setattr(cli_module.os, "link", _link_after_concurrent_writer_wins)

        exit_code = cli_module.main(
            [
                "--config",
                str(tmp_path / "unused-config.yaml"),
                "--data",
                str(tmp_path / "unused-data.jsonl"),
                "--output",
                str(output_dir),
            ]
        )

        assert exit_code == 1
        assert sidecar_path.read_text(encoding="utf-8") == "concurrent-writer-content"
        captured = capsys.readouterr()
        assert "run_backtest refused" in captured.err
        assert "Traceback" not in captured.err
        assert not list(output_dir.glob(".*.tmp"))

    def test_post_write_tamper_before_verify_is_ordinary_fatal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Simulates something rewriting the sidecar's bytes in the window
        between this process publishing it and this process re-reading it
        back for verification -- the published content must never be
        trusted merely because a file exists at the expected path."""
        import scripts.run_backtest as cli_module

        monkeypatch.setattr(cli_module, "run_backtest", _raise_capital_safety_ineligible)
        output_dir = tmp_path / "out"
        real_link = os.link

        def _link_then_tamper(src: object, dst: object) -> None:
            real_link(src, dst)
            Path(dst).write_bytes(b'{"tampered": true}')

        monkeypatch.setattr(cli_module.os, "link", _link_then_tamper)

        exit_code = cli_module.main(
            [
                "--config",
                str(tmp_path / "unused-config.yaml"),
                "--data",
                str(tmp_path / "unused-data.jsonl"),
                "--output",
                str(output_dir),
            ]
        )

        assert exit_code == 1
        sidecar_path = output_dir / cli_module.CAPITAL_SAFETY_SIDECAR_FILENAME
        assert sidecar_path.read_bytes() == b'{"tampered": true}'
        captured = capsys.readouterr()
        assert "run_backtest refused" in captured.err
        assert "Traceback" not in captured.err

    def test_verify_published_sidecar_detects_hash_mismatch_without_byte_mismatch(
        self, tmp_path: Path
    ) -> None:
        import scripts.run_backtest as cli_module

        path = tmp_path / "sidecar.json"
        fields = {"schema_version": 1, "content_hash": "0" * 64}
        data = (json.dumps(fields, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
        path.write_bytes(data)

        with pytest.raises(ValueError, match="content_hash mismatch"):
            cli_module._verify_published_sidecar(path, data)

    def test_sidecar_payload_includes_every_evidence_field(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        import scripts.run_backtest as cli_module

        monkeypatch.setattr(cli_module, "run_backtest", _raise_capital_safety_ineligible)
        output_dir = tmp_path / "out"

        exit_code = cli_module.main(
            [
                "--config",
                str(tmp_path / "unused-config.yaml"),
                "--data",
                str(tmp_path / "unused-data.jsonl"),
                "--output",
                str(output_dir),
            ]
        )

        assert exit_code == cli_module.CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE
        sidecar_path = output_dir / cli_module.CAPITAL_SAFETY_SIDECAR_FILENAME
        payload = json.loads(sidecar_path.read_text(encoding="utf-8"))
        expected_fields = set(runner_module.CapitalSafetyIneligibilityEvidence.model_fields)
        assert set(payload["evidence"]) == expected_fields
        capsys.readouterr()

    def test_write_failure_cleans_up_temp_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        import scripts.run_backtest as cli_module

        monkeypatch.setattr(cli_module, "run_backtest", _raise_capital_safety_ineligible)
        monkeypatch.setattr(
            cli_module.os,
            "fsync",
            lambda *_a, **_k: (_ for _ in ()).throw(OSError("simulated fsync failure")),
        )
        output_dir = tmp_path / "out"

        exit_code = cli_module.main(
            [
                "--config",
                str(tmp_path / "unused-config.yaml"),
                "--data",
                str(tmp_path / "unused-data.jsonl"),
                "--output",
                str(output_dir),
            ]
        )

        assert exit_code == 1
        assert not (output_dir / cli_module.CAPITAL_SAFETY_SIDECAR_FILENAME).exists()
        assert output_dir.is_dir()
        assert not list(output_dir.glob(".*.tmp"))
        captured = capsys.readouterr()
        assert "run_backtest refused" in captured.err
        assert "Traceback" not in captured.err

    def test_arbitrary_exception_from_run_backtest_still_propagates(self) -> None:
        import scripts.run_backtest as cli_module

        class _Boom(RuntimeError):
            pass

        with patch.object(cli_module, "run_backtest", side_effect=_Boom("unrelated crash")):
            with pytest.raises(_Boom):
                cli_module.main(["--config", "c.yaml", "--data", "d.jsonl", "--output", "out"])
