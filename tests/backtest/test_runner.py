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
fake `Strategy` instances, never the real committed registry.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml
from pydantic import BaseModel

from scripts.run_backtest import main as cli_main
from tradebot.backtest.artifacts import build_run_id
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.runner import (
    RunBacktestInputError,
    RunBacktestUnsupportedError,
    run_backtest,
)
from tradebot.core.models import Bar, Signal
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission.risk_context_service import RiskContextService
from tradebot.strategies.base import Strategy

NOW = datetime(2026, 1, 2, 14, 30, tzinfo=UTC)
_TF = Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)

EXPECTED_ARTIFACT_NAMES = frozenset(
    {
        "config.json",
        "equity_curve.jsonl",
        "execution_results.jsonl",
        "metrics.json",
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


def _expected_run_id(config_path: Path, data_paths: tuple[Path, ...]) -> str:
    config = BacktestConfig.model_validate(yaml.safe_load(config_path.read_text(encoding="utf-8")))
    return build_run_id(config=config, data_paths=data_paths)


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


# ---------------------------------------------------------------------------
# run_backtest: strategy composition (monkeypatched, never the real
# committed enabled:false registry)
# ---------------------------------------------------------------------------


class TestRunBacktestStrategyComposition:
    def test_more_than_one_matched_strategy_is_unsupported(self, tmp_path: Path) -> None:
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
            with pytest.raises(RunBacktestUnsupportedError):
                run_backtest(str(config_path), [str(data_path)], str(tmp_path / "out"))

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
