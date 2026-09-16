"""Tests for tradebot.backtest.artifacts: canonical, deterministic, atomic
Phase 8 backtest artifact writing (BacktestArtifactWriter.write) and
content-sensitive/path-insensitive run-id derivation (build_run_id) --
Task 8.

Every test here is written to genuinely fail against a plausible bug, not
merely to exercise the happy path: sorting is proven with scrambled/reverse
input order, content-sensitivity is proven by mutating one byte of one data
file, path-insensitivity and byte-identity are proven across two distinct
temp directories, and the NaN/atomicity fail-closed guards are additionally
proven live (RED when the guard is removed, GREEN when it is restored) --
see the docstring on each such test for the exact manual RED/GREEN
procedure performed while authoring this file.
"""

from __future__ import annotations

import json
import math
import os
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import pytest

from tradebot.backtest.artifacts import (
    ARTIFACT_SCHEMA_VERSION,
    RUN_ID_SCHEMA_VERSION,
    ArtifactWriteError,
    BacktestArtifactManifest,
    BacktestArtifactWriter,
    BacktestRunProvenance,
    build_run_id,
)
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.metrics import compare_strategies, compute_metrics
from tradebot.backtest.models import BacktestResult, EquityPoint, ExecutionResult, RoundTripTrade
from tradebot.core.config import (
    DEFAULT_CONFIG_DIR,
    load_risk_config,
    load_settings,
    load_strategy_configs,
)
from tradebot.core.models import Fill, OrderSide

NOW = datetime(2026, 6, 15, 14, 30, tzinfo=UTC)

# The exact, closed Phase 8 artifact set this module promises to produce,
# hardcoded independently of artifacts.py's own _ARTIFACT_NAMES constant so
# a future accidental edit to that constant (without a matching, deliberate
# update here) is caught rather than silently rubber-stamped.
EXPECTED_ARTIFACT_NAMES = (
    "activity.json",
    "config.json",
    "control_activations.jsonl",
    "equity_curve.jsonl",
    "execution_results.jsonl",
    "metrics.json",
    "provenance.json",
    "round_trip_trades.jsonl",
    "strategy_comparison.json",
)


def test_a5_artifact_and_run_id_namespace_are_version_four():
    assert ARTIFACT_SCHEMA_VERSION == 4
    assert RUN_ID_SCHEMA_VERSION == 4


# ---------------------------------------------------------------------------
# Fixture builders
# ---------------------------------------------------------------------------


def _config(**overrides) -> BacktestConfig:
    defaults = dict(starting_cash=Decimal("100000"))
    defaults.update(overrides)
    return BacktestConfig(**defaults)


def _equity_point(at: datetime, cash, equity) -> EquityPoint:
    return EquityPoint(at=at, cash=Decimal(str(cash)), equity=Decimal(str(equity)))


def _fill(
    *,
    client_order_id: str,
    fill_id: str,
    symbol: str = "SPY",
    side: OrderSide = OrderSide.BUY,
    quantity: float = 10.0,
    price: float = 100.0,
    filled_at: datetime,
) -> Fill:
    return Fill(
        client_order_id=client_order_id,
        fill_id=fill_id,
        symbol=symbol,
        side=side,
        quantity=quantity,
        price=price,
        filled_at=filled_at,
    )


def _execution_result(
    *, instruction_id: str, fill: Fill, commission: Decimal = Decimal("1.00")
) -> ExecutionResult:
    return ExecutionResult(instruction_id=instruction_id, fill=fill, commission=commission)


def _round_trip(**overrides) -> RoundTripTrade:
    defaults = dict(
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        entry_time=NOW,
        entry_price=100.0,
        entry_commission=Decimal("1"),
        exit_time=NOW + timedelta(hours=1),
        exit_price=110.0,
        exit_commission=Decimal("1"),
        realized_pnl=Decimal("98"),
    )
    defaults.update(overrides)
    return RoundTripTrade(**defaults)


def _result(
    *,
    config: BacktestConfig | None = None,
    equity_curve: tuple[EquityPoint, ...] = (),
    execution_results: tuple[ExecutionResult, ...] = (),
    round_trip_trades: tuple[RoundTripTrade, ...] = (),
    control_activations: tuple = (),
) -> BacktestResult:
    return BacktestResult(
        config=config or _config(),
        equity_curve=equity_curve,
        execution_results=execution_results,
        round_trip_trades=round_trip_trades,
        control_activations=control_activations,
    )


def _control_activation(**overrides):
    from tradebot.backtest.metrics import ControlActivationRecord

    defaults = dict(
        control_epoch_id="epoch-1",
        control_type="daily_loss_breach",
        activated_at=NOW,
        deactivated_at=None,
    )
    defaults.update(overrides)
    return ControlActivationRecord(**defaults)


def _artifact_inputs(*, control_activations=(), **kwargs):
    """Build a (result, metrics, comparison) triple through the real Task 7
    compute_metrics/compare_strategies, never a hand-built MetricsResult/
    StrategyComparison -- proves this module's own encoding against
    genuinely produced, cross-module-consistent data. `control_activations`
    (Phase 9 Packet B v6a remediation, invariant (C)) is forwarded straight
    onto the canonical `BacktestResult` -- the one authoritative source
    `compute_metrics` reads it from -- the exact same way
    `runner.run_backtest` does."""
    result = _result(control_activations=control_activations, **kwargs)
    metrics = compute_metrics(result)
    comparison = compare_strategies(metrics)
    return result, metrics, comparison


def _provenance() -> BacktestRunProvenance:
    """A real `BacktestRunProvenance`, loaded from the real committed
    `config/` directory (`DEFAULT_CONFIG_DIR`) -- read-only, never mutated,
    never touches `enabled` flags. This module's own tests care about
    artifact-writing/run-id-derivation mechanics, not particular
    settings/risk/strategy content, so the real committed content is a
    convenient, always-valid source of one."""
    return BacktestRunProvenance(
        settings=load_settings(DEFAULT_CONFIG_DIR),
        risk_config=load_risk_config(DEFAULT_CONFIG_DIR),
        strategy_configs=tuple(
            sorted(load_strategy_configs(DEFAULT_CONFIG_DIR), key=lambda config: config.name)
        ),
    )


def _write(
    tmp_path: Path, run_id: str = "a" * 64, *, control_activations=(), **kwargs
) -> tuple[Path, BacktestArtifactManifest]:
    result, metrics, comparison = _artifact_inputs(
        control_activations=control_activations, **kwargs
    )
    writer = BacktestArtifactWriter(tmp_path)
    manifest = writer.write(
        run_id=run_id,
        result=result,
        metrics=metrics,
        comparison=comparison,
        provenance=_provenance(),
    )
    return tmp_path / run_id, manifest


def _sha256_of(path: Path) -> str:
    import hashlib

    return hashlib.sha256(path.read_bytes()).hexdigest()


# ---------------------------------------------------------------------------
# build_run_id: content-sensitive, path-insensitive
# ---------------------------------------------------------------------------


class TestBuildRunId:
    def test_is_a_64_char_lowercase_hex_digest(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        run_id = build_run_id(config=_config(), data_paths=(data_path,), provenance=_provenance())
        assert len(run_id) == 64
        assert all(c in "0123456789abcdef" for c in run_id)

    def test_run_id_schema_version_participates_in_identity(self, tmp_path: Path) -> None:
        """`RUN_ID_SCHEMA_VERSION` (Task 9's v2) is genuinely part of the
        hashed payload, not merely a decorative constant -- reconstructing
        the exact same payload with a *different* schema_version produces a
        different digest than `build_run_id`'s own real answer."""
        import hashlib
        import json

        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        config = _config()
        provenance = _provenance()
        run_id = build_run_id(config=config, data_paths=(data_path,), provenance=provenance)

        real_payload = {
            "schema_version": RUN_ID_SCHEMA_VERSION,
            "config": config.model_dump(mode="json"),
            "data_file_digests": [hashlib.sha256(data_path.read_bytes()).hexdigest()],
            "provenance": provenance.model_dump(mode="json"),
            "score_start": None,
            "score_end": None,
        }
        real_digest = hashlib.sha256(
            (json.dumps(real_payload, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
        ).hexdigest()
        assert run_id == real_digest

        tampered_payload = {**real_payload, "schema_version": RUN_ID_SCHEMA_VERSION + 1}
        tampered_digest = hashlib.sha256(
            (json.dumps(tampered_payload, sort_keys=True, separators=(",", ":")) + "\n").encode(
                "utf-8"
            )
        ).hexdigest()
        assert run_id != tampered_digest

    def test_score_window_changes_the_run_id(self, tmp_path: Path) -> None:
        """Phase 9 Packet B v6a remediation, invariant (B): an otherwise-
        identical scored run and unscored run -- and two runs scored over
        different windows -- must never collide on the same run ID."""
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        config = _config()
        provenance = _provenance()
        unscored = build_run_id(config=config, data_paths=(data_path,), provenance=provenance)
        scored_a = build_run_id(
            config=config,
            data_paths=(data_path,),
            provenance=provenance,
            score_start=NOW,
            score_end=NOW + timedelta(hours=1),
        )
        scored_b = build_run_id(
            config=config,
            data_paths=(data_path,),
            provenance=provenance,
            score_start=NOW,
            score_end=NOW + timedelta(hours=2),
        )
        assert len({unscored, scored_a, scored_b}) == 3

    def test_rejects_score_start_without_score_end(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        with pytest.raises(ArtifactWriteError):
            build_run_id(
                config=_config(),
                data_paths=(data_path,),
                provenance=_provenance(),
                score_start=NOW,
            )

    def test_rejects_naive_score_start(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        with pytest.raises(ArtifactWriteError):
            build_run_id(
                config=_config(),
                data_paths=(data_path,),
                provenance=_provenance(),
                score_start=NOW.replace(tzinfo=None),
                score_end=NOW + timedelta(hours=1),
            )

    def test_rejects_score_end_at_or_before_score_start(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        with pytest.raises(ArtifactWriteError):
            build_run_id(
                config=_config(),
                data_paths=(data_path,),
                provenance=_provenance(),
                score_start=NOW,
                score_end=NOW,
            )

    def test_path_insensitive_across_two_directories(self, tmp_path: Path) -> None:
        """Identical content at two entirely different absolute paths must
        produce the identical run_id -- proves the derivation depends on
        file *content*, never the literal path string."""
        dir_a = tmp_path / "layout_a" / "nested"
        dir_b = tmp_path / "totally" / "different" / "layout_b"
        dir_a.mkdir(parents=True)
        dir_b.mkdir(parents=True)
        content = "identical-bar-content\n"
        path_a = dir_a / "spy.jsonl"
        path_b = dir_b / "spy_renamed_differently.jsonl"
        path_a.write_text(content, encoding="utf-8")
        path_b.write_text(content, encoding="utf-8")

        run_id_a = build_run_id(config=_config(), data_paths=(path_a,), provenance=_provenance())
        run_id_b = build_run_id(config=_config(), data_paths=(path_b,), provenance=_provenance())
        assert run_id_a == run_id_b

    def test_content_sensitive_to_a_single_byte_change(self, tmp_path: Path) -> None:
        """Changing one byte of one data file must change the run_id."""
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data-A\n", encoding="utf-8")
        run_id_before = build_run_id(
            config=_config(), data_paths=(data_path,), provenance=_provenance()
        )

        data_path.write_text("bar-data-B\n", encoding="utf-8")
        run_id_after = build_run_id(
            config=_config(), data_paths=(data_path,), provenance=_provenance()
        )

        assert run_id_before != run_id_after

    def test_content_sensitive_to_config_field_change(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        run_id_a = build_run_id(
            config=_config(starting_cash=Decimal("100000")),
            data_paths=(data_path,),
            provenance=_provenance(),
        )
        run_id_b = build_run_id(
            config=_config(starting_cash=Decimal("50000")),
            data_paths=(data_path,),
            provenance=_provenance(),
        )
        assert run_id_a != run_id_b

    def test_content_sensitive_to_provenance_change(self, tmp_path: Path) -> None:
        """A real settings/risk/strategy content change must change the
        run_id -- Task 9's own new identity dimension."""
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        baseline = _provenance()
        changed = baseline.model_copy(
            update={
                "risk_config": baseline.risk_config.model_copy(
                    update={"risk_per_trade_pct": baseline.risk_config.risk_per_trade_pct + 0.5}
                )
            }
        )
        run_id_a = build_run_id(config=_config(), data_paths=(data_path,), provenance=baseline)
        run_id_b = build_run_id(config=_config(), data_paths=(data_path,), provenance=changed)
        assert run_id_a != run_id_b

    def test_provenance_path_insensitive_for_identical_content(self, tmp_path: Path) -> None:
        """Two independently loaded but content-identical
        `BacktestRunProvenance` instances (mirroring two runtime-config
        directories at different paths holding byte-identical YAML) must
        produce the identical run_id."""
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        run_id_a = build_run_id(config=_config(), data_paths=(data_path,), provenance=_provenance())
        run_id_b = build_run_id(config=_config(), data_paths=(data_path,), provenance=_provenance())
        assert run_id_a == run_id_b

    def test_data_path_order_never_matters(self, tmp_path: Path) -> None:
        """Per-file digests are sorted before hashing -- the caller's own
        data_paths ordering must never change the result."""
        path_a = tmp_path / "a.jsonl"
        path_b = tmp_path / "b.jsonl"
        path_a.write_text("alpha\n", encoding="utf-8")
        path_b.write_text("beta\n", encoding="utf-8")

        forward = build_run_id(
            config=_config(), data_paths=(path_a, path_b), provenance=_provenance()
        )
        reversed_ = build_run_id(
            config=_config(), data_paths=(path_b, path_a), provenance=_provenance()
        )
        assert forward == reversed_

    def test_rejects_non_backtestconfig(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        with pytest.raises(ArtifactWriteError):
            build_run_id(
                config={"starting_cash": "100000"},
                data_paths=(data_path,),
                provenance=_provenance(),
            )

    def test_rejects_bypassed_backtest_config_before_reading_data(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        hostile = _config().model_copy(update={"starting_cash": Decimal("-1")})

        with patch.object(Path, "read_bytes", side_effect=AssertionError("must not read data")):
            with pytest.raises(ArtifactWriteError, match="config"):
                build_run_id(
                    config=hostile,
                    data_paths=(data_path,),
                    provenance=_provenance(),
                )

    def test_rejects_list_data_paths(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        with pytest.raises(ArtifactWriteError):
            build_run_id(
                config=_config(), data_paths=[data_path], provenance=_provenance()
            )  # type: ignore[arg-type]

    def test_rejects_non_path_element(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        with pytest.raises(ArtifactWriteError):
            build_run_id(
                config=_config(), data_paths=(str(data_path),), provenance=_provenance()
            )  # type: ignore[arg-type]

    def test_rejects_empty_data_paths(self) -> None:
        with pytest.raises(ArtifactWriteError):
            build_run_id(config=_config(), data_paths=(), provenance=_provenance())

    def test_rejects_missing_data_file(self, tmp_path: Path) -> None:
        with pytest.raises(ArtifactWriteError):
            build_run_id(
                config=_config(),
                data_paths=(tmp_path / "does-not-exist.jsonl",),
                provenance=_provenance(),
            )

    def test_rejects_wrong_type_provenance(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        with pytest.raises(ArtifactWriteError):
            build_run_id(
                config=_config(), data_paths=(data_path,), provenance=object()
            )  # type: ignore[arg-type]

    # -----------------------------------------------------------------
    # Task 9 exact-review remediation (Important 6): `model_copy`/
    # `model_construct` bypass a pydantic model's own validators entirely
    # -- the exact top-level `type(x) is BacktestRunProvenance` check alone
    # cannot detect either. `build_run_id` must perform genuine bottom-up
    # canonical reconstruction (re-running every real validator) before
    # ever hashing anything derived from `provenance`.
    # -----------------------------------------------------------------

    def test_rejects_model_copy_unsorted_strategy_configs(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        baseline = _provenance()
        hostile = baseline.model_copy(
            update={"strategy_configs": tuple(reversed(baseline.strategy_configs))}
        )
        with pytest.raises(ArtifactWriteError):
            build_run_id(config=_config(), data_paths=(data_path,), provenance=hostile)

    def test_rejects_model_copy_duplicate_strategy_configs(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        baseline = _provenance()
        hostile = baseline.model_copy(
            update={"strategy_configs": (baseline.strategy_configs[0],) * 2}
        )
        with pytest.raises(ArtifactWriteError):
            build_run_id(config=_config(), data_paths=(data_path,), provenance=hostile)

    def test_rejects_model_construct_settings_bypassing_validation(self, tmp_path: Path) -> None:
        """`Settings.model_construct` reports the exact right `type()` while
        never running the real `environment: Literal["paper", "live"]`
        validator -- reconstruction must catch this a `type()` check alone
        cannot."""
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        baseline = _provenance()
        real = baseline.settings
        hostile_settings = type(real).model_construct(
            environment="hostile-not-a-real-environment",
            timezone=real.timezone,
            symbols=real.symbols,
            data=real.data,
            logging=real.logging,
            execution=real.execution,
        )
        hostile = baseline.model_copy(update={"settings": hostile_settings})
        with pytest.raises(ArtifactWriteError):
            build_run_id(config=_config(), data_paths=(data_path,), provenance=hostile)

    def test_rejects_model_construct_risk_config_out_of_bound_field(self, tmp_path: Path) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        baseline = _provenance()
        real = baseline.risk_config
        hostile_risk_config = type(real).model_construct(
            **{**real.__dict__, "risk_per_trade_pct": -999.0}
        )
        hostile = baseline.model_copy(update={"risk_config": hostile_risk_config})
        with pytest.raises(ArtifactWriteError):
            build_run_id(config=_config(), data_paths=(data_path,), provenance=hostile)

    def test_rejects_model_construct_strategy_config_unregistered_type(
        self, tmp_path: Path
    ) -> None:
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        baseline = _provenance()
        real = baseline.strategy_configs[0]
        hostile_config = type(real).model_construct(
            **{**real.__dict__, "strategy_type": "hostile-not-a-real-strategy-type"}
        )
        hostile = baseline.model_copy(
            update={"strategy_configs": (hostile_config, *baseline.strategy_configs[1:])}
        )
        with pytest.raises(ArtifactWriteError):
            build_run_id(config=_config(), data_paths=(data_path,), provenance=hostile)

    def test_rejects_top_level_model_construct_with_missing_fields(self, tmp_path: Path) -> None:
        """`BacktestRunProvenance.model_construct()` (no fields at all)
        reports the exact right top-level `type()` while leaving
        `strategy_configs`/`settings`/`risk_config` entirely unset --
        accessing any of them raises a raw `AttributeError`, not a
        `ValidationError`, from *before* the reconstruction `try` used to
        begin. This must still fail closed as `ArtifactWriteError`, never
        leak the raw `AttributeError`."""
        data_path = tmp_path / "spy.jsonl"
        data_path.write_text("bar-data\n", encoding="utf-8")
        hostile = BacktestRunProvenance.model_construct()
        with pytest.raises(ArtifactWriteError):
            build_run_id(config=_config(), data_paths=(data_path,), provenance=hostile)


# ---------------------------------------------------------------------------
# BacktestArtifactWriter construction
# ---------------------------------------------------------------------------


class TestWriterConstruction:
    def test_rejects_non_path_output_dir(self) -> None:
        with pytest.raises(ArtifactWriteError):
            BacktestArtifactWriter("not-a-path")  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# BacktestArtifactWriter.write: input validation
# ---------------------------------------------------------------------------


class TestWriteInputValidation:
    def test_rejects_empty_run_id(self, tmp_path: Path) -> None:
        result, metrics, comparison = _artifact_inputs()
        writer = BacktestArtifactWriter(tmp_path)
        with pytest.raises(ArtifactWriteError):
            writer.write(
                run_id="   ",
                result=result,
                metrics=metrics,
                comparison=comparison,
                provenance=_provenance(),
            )

    def test_rejects_non_str_run_id(self, tmp_path: Path) -> None:
        result, metrics, comparison = _artifact_inputs()
        writer = BacktestArtifactWriter(tmp_path)
        with pytest.raises(ArtifactWriteError):
            writer.write(  # type: ignore[arg-type]
                run_id=12345,
                result=result,
                metrics=metrics,
                comparison=comparison,
                provenance=_provenance(),
            )

    @pytest.mark.parametrize(
        "run_id",
        (
            "../escape",
            "a/b",
            r"a\b",
            "/absolute",
            r"C:\absolute",
            "a" * 63,
            "a" * 65,
            "A" * 64,
            "g" * 64,
            "",
            "   ",
        ),
    )
    def test_rejects_noncanonical_run_id_before_filesystem_mutation(
        self, tmp_path: Path, run_id: str
    ) -> None:
        """Only the lowercase 64-character SHA-256 representation may
        select an artifact directory; every other spelling fails before
        the writer creates even its output root."""
        output_dir = tmp_path / "artifacts"
        result, metrics, comparison = _artifact_inputs()

        with pytest.raises(ArtifactWriteError, match="run_id"):
            BacktestArtifactWriter(output_dir).write(
                run_id=run_id,
                result=result,
                metrics=metrics,
                comparison=comparison,
                provenance=_provenance(),
            )

        assert not output_dir.exists()

    def test_accepts_exact_lowercase_sha256_run_id(self, tmp_path: Path) -> None:
        run_id = "0123456789abcdef" * 4

        run_dir, manifest = _write(tmp_path, run_id=run_id)

        assert run_dir.is_dir()
        assert manifest.run_id == run_id

    def test_rejects_model_copy_unsorted_equity_curve_before_output(self, tmp_path: Path) -> None:
        output_dir = tmp_path / "artifacts"
        result, metrics, comparison = _artifact_inputs(
            equity_curve=(
                _equity_point(NOW, "100000", "100000"),
                _equity_point(NOW + timedelta(minutes=1), "100001", "100001"),
            )
        )
        hostile_result = result.model_copy(
            update={"equity_curve": tuple(reversed(result.equity_curve))}
        )

        with pytest.raises(ArtifactWriteError, match="result"):
            BacktestArtifactWriter(output_dir).write(
                run_id="4" * 64,
                result=hostile_result,
                metrics=metrics,
                comparison=comparison,
                provenance=_provenance(),
            )

        assert not output_dir.exists()

    def test_rejects_model_copy_invalid_nested_config_before_output(self, tmp_path: Path) -> None:
        output_dir = tmp_path / "artifacts"
        result, metrics, comparison = _artifact_inputs()
        hostile_config = result.config.model_copy(update={"starting_cash": Decimal("-1")})
        hostile_result = result.model_copy(update={"config": hostile_config})

        with pytest.raises(ArtifactWriteError, match="result"):
            BacktestArtifactWriter(output_dir).write(
                run_id="5" * 64,
                result=hostile_result,
                metrics=metrics,
                comparison=comparison,
                provenance=_provenance(),
            )

        assert not output_dir.exists()

    def test_rejects_model_copy_invalid_nested_metrics_before_output(self, tmp_path: Path) -> None:
        output_dir = tmp_path / "artifacts"
        result, metrics, comparison = _artifact_inputs()
        hostile_equity = metrics.equity.model_copy(update={"net_profit": math.nan})
        hostile_metrics = metrics.model_copy(update={"equity": hostile_equity})

        with pytest.raises(ArtifactWriteError, match="metrics"):
            BacktestArtifactWriter(output_dir).write(
                run_id="6" * 64,
                result=result,
                metrics=hostile_metrics,
                comparison=comparison,
                provenance=_provenance(),
            )

        assert not output_dir.exists()

    def test_rejects_metrics_not_derived_from_supplied_result_before_output(
        self, tmp_path: Path
    ) -> None:
        output_dir = tmp_path / "artifacts"
        result, _metrics, _comparison = _artifact_inputs()
        _other_result, other_metrics, other_comparison = _artifact_inputs(
            round_trip_trades=(_round_trip(),)
        )

        with pytest.raises(ArtifactWriteError, match="metrics"):
            BacktestArtifactWriter(output_dir).write(
                run_id="7" * 64,
                result=result,
                metrics=other_metrics,
                comparison=other_comparison,
                provenance=_provenance(),
            )

        assert not output_dir.exists()

    def test_rejects_comparison_not_derived_from_supplied_metrics_before_output(
        self, tmp_path: Path
    ) -> None:
        output_dir = tmp_path / "artifacts"
        result, metrics, comparison = _artifact_inputs(round_trip_trades=(_round_trip(),))
        hostile_comparison = comparison.model_copy(update={"entries": ()})

        with pytest.raises(ArtifactWriteError, match="comparison"):
            BacktestArtifactWriter(output_dir).write(
                run_id="8" * 64,
                result=result,
                metrics=metrics,
                comparison=hostile_comparison,
                provenance=_provenance(),
            )

        assert not output_dir.exists()

    def test_rejects_wrong_type_result(self, tmp_path: Path) -> None:
        _, metrics, comparison = _artifact_inputs()
        writer = BacktestArtifactWriter(tmp_path)
        with pytest.raises(ArtifactWriteError):
            writer.write(  # type: ignore[arg-type]
                run_id="x" * 64,
                result={"not": "a result"},
                metrics=metrics,
                comparison=comparison,
                provenance=_provenance(),
            )

    def test_rejects_wrong_type_metrics(self, tmp_path: Path) -> None:
        result, _, comparison = _artifact_inputs()
        writer = BacktestArtifactWriter(tmp_path)
        with pytest.raises(ArtifactWriteError):
            writer.write(  # type: ignore[arg-type]
                run_id="x" * 64,
                result=result,
                metrics=object(),
                comparison=comparison,
                provenance=_provenance(),
            )

    def test_rejects_wrong_type_comparison(self, tmp_path: Path) -> None:
        result, metrics, _ = _artifact_inputs()
        writer = BacktestArtifactWriter(tmp_path)
        with pytest.raises(ArtifactWriteError):
            writer.write(  # type: ignore[arg-type]
                run_id="x" * 64,
                result=result,
                metrics=metrics,
                comparison=object(),
                provenance=_provenance(),
            )

    # -----------------------------------------------------------------
    # Task 9 exact-review remediation (Important 6): the identical
    # `model_copy`/`model_construct` bypass proven against `build_run_id`
    # above must also be rejected at `write`'s own boundary, and must never
    # create any partial output (no `output_dir/run_id` directory at all)
    # on rejection.
    # -----------------------------------------------------------------

    def test_rejects_model_copy_unsorted_strategy_configs(self, tmp_path: Path) -> None:
        result, metrics, comparison = _artifact_inputs()
        writer = BacktestArtifactWriter(tmp_path)
        baseline = _provenance()
        hostile = baseline.model_copy(
            update={"strategy_configs": tuple(reversed(baseline.strategy_configs))}
        )
        run_id = "y" * 64
        with pytest.raises(ArtifactWriteError):
            writer.write(
                run_id=run_id,
                result=result,
                metrics=metrics,
                comparison=comparison,
                provenance=hostile,
            )
        assert not (tmp_path / run_id).exists()

    def test_rejects_model_construct_settings_with_no_partial_output(self, tmp_path: Path) -> None:
        result, metrics, comparison = _artifact_inputs()
        writer = BacktestArtifactWriter(tmp_path)
        baseline = _provenance()
        real = baseline.settings
        hostile_settings = type(real).model_construct(
            environment="hostile-not-a-real-environment",
            timezone=real.timezone,
            symbols=real.symbols,
            data=real.data,
            logging=real.logging,
            execution=real.execution,
        )
        hostile = baseline.model_copy(update={"settings": hostile_settings})
        run_id = "z" * 64
        with pytest.raises(ArtifactWriteError):
            writer.write(
                run_id=run_id,
                result=result,
                metrics=metrics,
                comparison=comparison,
                provenance=hostile,
            )
        assert not (tmp_path / run_id).exists()

    def test_rejects_top_level_model_construct_with_no_partial_output(self, tmp_path: Path) -> None:
        """Mirrors `TestBuildRunId.
        test_rejects_top_level_model_construct_with_missing_fields` at
        `write`'s own boundary: a `BacktestRunProvenance.model_construct()`
        with no fields set must fail as `ArtifactWriteError` (never a raw
        `AttributeError`) and must never create `output_dir/run_id` at
        all."""
        result, metrics, comparison = _artifact_inputs()
        writer = BacktestArtifactWriter(tmp_path)
        hostile = BacktestRunProvenance.model_construct()
        run_id = "3" * 64
        with pytest.raises(ArtifactWriteError):
            writer.write(
                run_id=run_id,
                result=result,
                metrics=metrics,
                comparison=comparison,
                provenance=hostile,
            )
        assert not (tmp_path / run_id).exists()


# ---------------------------------------------------------------------------
# BacktestArtifactWriter.write: exact artifact set / manifest truthfulness
# ---------------------------------------------------------------------------


class TestControlActivations:
    """Phase 9 Packet B v6a remediation, invariant (C): `MetricsResult.
    control_activations` (genuine RiskContextService-observed evidence,
    never an equity-curve-derived proxy) round-trips through `metrics.json`,
    is independently written to the closed, hash-bound
    `control_activations.jsonl` artifact (see `TestExactArtifactSet`
    below), and every *other* metrics field is still independently proven
    to match the supplied `result`."""

    def test_round_trips_through_control_activations_jsonl(self, tmp_path: Path) -> None:
        activation = _control_activation()
        run_dir, _manifest = _write(tmp_path, control_activations=(activation,))
        lines = (run_dir / "control_activations.jsonl").read_text(encoding="utf-8").splitlines()
        assert len(lines) == 1
        assert json.loads(lines[0]) == {
            "control_epoch_id": "epoch-1",
            "control_type": "daily_loss_breach",
            "activated_at": activation.activated_at.isoformat().replace("+00:00", "Z"),
            "deactivated_at": None,
        }

    def test_control_activations_jsonl_is_empty_by_default(self, tmp_path: Path) -> None:
        run_dir, _manifest = _write(tmp_path)
        assert (run_dir / "control_activations.jsonl").read_text(encoding="utf-8") == ""

    def test_control_activations_jsonl_hash_is_recorded_in_manifest(self, tmp_path: Path) -> None:
        import hashlib

        run_dir, manifest = _write(tmp_path, control_activations=(_control_activation(),))
        actual_digest = hashlib.sha256(
            (run_dir / "control_activations.jsonl").read_bytes()
        ).hexdigest()
        recorded = {entry.name: entry.sha256 for entry in manifest.files}
        assert recorded["control_activations.jsonl"] == actual_digest

    def test_metrics_json_control_activations_cannot_be_supplied_independently_of_result(
        self, tmp_path: Path
    ) -> None:
        """A caller cannot smuggle in `metrics.control_activations` that
        was never part of the supplied `BacktestResult` -- the writer's own
        authoritative recomputation always reads control-activation
        evidence from `result.control_activations` alone (invariant (C))."""
        output_dir = tmp_path / "artifacts"
        result, metrics, comparison = _artifact_inputs()
        hostile_metrics = metrics.model_copy(
            update={"control_activations": (_control_activation(),)}
        )
        with pytest.raises(ArtifactWriteError, match="metrics"):
            BacktestArtifactWriter(output_dir).write(
                run_id="5" * 64,
                result=result,
                metrics=hostile_metrics,
                comparison=comparison,
                provenance=_provenance(),
            )
        assert not output_dir.exists()

    def test_round_trips_through_metrics_json(self, tmp_path: Path) -> None:
        activation = _control_activation()
        run_dir, _manifest = _write(tmp_path, control_activations=(activation,))
        payload = json.loads((run_dir / "metrics.json").read_text(encoding="utf-8"))
        assert payload["control_activations"] == [
            {
                "control_epoch_id": "epoch-1",
                "control_type": "daily_loss_breach",
                "activated_at": activation.activated_at.isoformat().replace("+00:00", "Z"),
                "deactivated_at": None,
            }
        ]

    def test_empty_by_default(self, tmp_path: Path) -> None:
        run_dir, _manifest = _write(tmp_path)
        payload = json.loads((run_dir / "metrics.json").read_text(encoding="utf-8"))
        assert payload["control_activations"] == []

    def test_other_field_mismatch_is_still_caught_alongside_control_activations(
        self, tmp_path: Path
    ) -> None:
        """Supplying genuine `control_activations` must never weaken the
        writer's own authoritative-recomputation check for every *other*
        metrics field -- a tampered, non-activation field is still
        rejected."""
        output_dir = tmp_path / "artifacts"
        result, metrics, comparison = _artifact_inputs(control_activations=(_control_activation(),))
        hostile_metrics = metrics.model_copy(
            update={"trades": metrics.trades.model_copy(update={"net_profit": 999999.0})}
        )
        with pytest.raises(ArtifactWriteError, match="metrics"):
            BacktestArtifactWriter(output_dir).write(
                run_id="5" * 64,
                result=result,
                metrics=hostile_metrics,
                comparison=comparison,
                provenance=_provenance(),
            )
        assert not output_dir.exists()

    def test_byte_identical_across_two_directories(self, tmp_path: Path) -> None:
        dir_a = tmp_path / "a"
        dir_b = tmp_path / "b"
        activation = _control_activation()
        run_dir_a, _ = _write(dir_a, control_activations=(activation,))
        run_dir_b, _ = _write(dir_b, control_activations=(activation,))
        assert (run_dir_a / "metrics.json").read_bytes() == (
            run_dir_b / "metrics.json"
        ).read_bytes()


class TestExactArtifactSet:
    def test_exact_files_on_disk(self, tmp_path: Path) -> None:
        run_dir, _manifest = _write(tmp_path)
        names_on_disk = {p.name for p in run_dir.iterdir()}
        assert names_on_disk == set(EXPECTED_ARTIFACT_NAMES) | {"manifest.json"}

    def test_manifest_files_list_exact_names_and_order(self, tmp_path: Path) -> None:
        _run_dir, manifest = _write(tmp_path)
        assert tuple(entry.name for entry in manifest.files) == EXPECTED_ARTIFACT_NAMES

    def test_manifest_schema_version_and_run_id(self, tmp_path: Path) -> None:
        run_id = "b" * 64
        _run_dir, manifest = _write(tmp_path, run_id=run_id)
        assert manifest.schema_version == ARTIFACT_SCHEMA_VERSION
        assert manifest.run_id == run_id

    def test_manifest_digests_match_actual_file_bytes_on_disk(self, tmp_path: Path) -> None:
        """The manifest's own recorded sha256 for every artifact must equal
        an independently, freshly recomputed sha256 of that exact file's
        bytes on disk -- proves the manifest is truthful, not merely
        internally self-consistent with whatever the writer happened to
        compute."""
        run_dir, manifest = _write(tmp_path)
        for entry in manifest.files:
            assert entry.sha256 == _sha256_of(run_dir / entry.name)

    def test_manifest_json_on_disk_matches_returned_manifest(self, tmp_path: Path) -> None:
        run_dir, manifest = _write(tmp_path)
        on_disk = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
        assert on_disk == manifest.as_json_payload()

    def test_manifest_as_json_payload_shape(self, tmp_path: Path) -> None:
        run_id = "c" * 64
        _run_dir, manifest = _write(tmp_path, run_id=run_id)
        payload = manifest.as_json_payload()
        assert payload["schema_version"] == ARTIFACT_SCHEMA_VERSION
        assert payload["run_id"] == run_id
        assert payload["files"] == [
            {"name": name, "sha256": _sha256_of(_run_dir_for(tmp_path, run_id) / name)}
            for name in EXPECTED_ARTIFACT_NAMES
        ]


def _run_dir_for(tmp_path: Path, run_id: str) -> Path:
    return tmp_path / run_id


# ---------------------------------------------------------------------------
# Sorted records (proven with scrambled input order, not the happy path)
# ---------------------------------------------------------------------------


class TestSortedRecords:
    def test_execution_results_are_sorted_not_insertion_order(self, tmp_path: Path) -> None:
        """Feed three ExecutionResults in strictly descending filled_at
        order; the written execution_results.jsonl must come back in
        ascending order -- a writer that merely preserved insertion order
        would fail this."""
        early = _execution_result(
            instruction_id="instr-1",
            fill=_fill(client_order_id="c1", fill_id="f1", filled_at=NOW),
        )
        middle = _execution_result(
            instruction_id="instr-2",
            fill=_fill(client_order_id="c2", fill_id="f2", filled_at=NOW + timedelta(minutes=15)),
        )
        late = _execution_result(
            instruction_id="instr-3",
            fill=_fill(client_order_id="c3", fill_id="f3", filled_at=NOW + timedelta(minutes=30)),
        )
        # Deliberately scrambled/reverse input order.
        run_dir, _manifest = _write(tmp_path, execution_results=(late, early, middle))

        lines = (run_dir / "execution_results.jsonl").read_text(encoding="utf-8").splitlines()
        assert [json.loads(line)["instruction_id"] for line in lines] == [
            "instr-1",
            "instr-2",
            "instr-3",
        ]

    def test_execution_results_tiebreak_by_client_order_id_then_fill_id_then_instruction_id(
        self, tmp_path: Path
    ) -> None:
        """Same filled_at for every fill -- the writer's own documented
        tiebreak (client_order_id, fill_id, instruction_id) must decide
        order, proving the sort key is genuinely composite."""
        same_time = NOW
        first = _execution_result(
            instruction_id="instr-z",
            fill=_fill(client_order_id="a-order", fill_id="f1", filled_at=same_time),
        )
        second = _execution_result(
            instruction_id="instr-a",
            fill=_fill(client_order_id="b-order", fill_id="f1", filled_at=same_time),
        )
        run_dir, _manifest = _write(tmp_path, execution_results=(second, first))

        lines = (run_dir / "execution_results.jsonl").read_text(encoding="utf-8").splitlines()
        assert [json.loads(line)["instruction_id"] for line in lines] == ["instr-z", "instr-a"]

    def test_round_trip_trades_are_sorted_not_insertion_order(self, tmp_path: Path) -> None:
        early = _round_trip(
            symbol="AAA",
            entry_time=NOW,
            exit_time=NOW + timedelta(hours=1),
        )
        late = _round_trip(
            symbol="ZZZ",
            entry_time=NOW + timedelta(hours=5),
            exit_time=NOW + timedelta(hours=6),
        )
        # Deliberately reversed input order.
        run_dir, _manifest = _write(tmp_path, round_trip_trades=(late, early))

        lines = (run_dir / "round_trip_trades.jsonl").read_text(encoding="utf-8").splitlines()
        assert [json.loads(line)["symbol"] for line in lines] == ["AAA", "ZZZ"]

    def test_round_trip_trades_tiebreak_by_strategy_id_then_symbol(self, tmp_path: Path) -> None:
        same_entry = NOW
        same_exit = NOW + timedelta(hours=1)
        first = _round_trip(
            strategy_id="strategy_a", symbol="AAA", entry_time=same_entry, exit_time=same_exit
        )
        second = _round_trip(
            strategy_id="strategy_b", symbol="AAA", entry_time=same_entry, exit_time=same_exit
        )
        run_dir, _manifest = _write(tmp_path, round_trip_trades=(second, first))

        lines = (run_dir / "round_trip_trades.jsonl").read_text(encoding="utf-8").splitlines()
        assert [json.loads(line)["strategy_id"] for line in lines] == ["strategy_a", "strategy_b"]

    def test_empty_jsonl_artifacts_are_empty_not_a_lone_newline(self, tmp_path: Path) -> None:
        run_dir, _manifest = _write(tmp_path)
        assert (run_dir / "execution_results.jsonl").read_bytes() == b""
        assert (run_dir / "round_trip_trades.jsonl").read_bytes() == b""
        assert (run_dir / "equity_curve.jsonl").read_bytes() == b""


# ---------------------------------------------------------------------------
# Canonical JSON key sort order (proven, not assumed)
# ---------------------------------------------------------------------------


class TestCanonicalJsonKeySort:
    def test_config_json_object_keys_are_alphabetically_sorted(self, tmp_path: Path) -> None:
        """BacktestConfig's own field declaration order (starting_cash,
        currency, annualization_factor, costs) is *not* alphabetical --
        proves sort_keys=True is genuinely applied, not accidentally
        already-sorted input."""
        run_dir, _manifest = _write(tmp_path)
        text = (run_dir / "config.json").read_text(encoding="utf-8")
        parsed_in_order = json.loads(text, object_pairs_hook=lambda pairs: [k for k, _v in pairs])
        assert parsed_in_order == sorted(parsed_in_order)
        assert "annualization_factor" in parsed_in_order  # sanity: real content, not a stub

    def test_metrics_json_object_keys_are_alphabetically_sorted_at_every_level(
        self, tmp_path: Path
    ) -> None:
        run_dir, _manifest = _write(tmp_path, round_trip_trades=(_round_trip(),))
        text = (run_dir / "metrics.json").read_text(encoding="utf-8")

        def _check(obj: object) -> None:
            if isinstance(obj, dict):
                keys = list(obj.keys())
                assert keys == sorted(keys), f"unsorted object keys: {keys}"
                for value in obj.values():
                    _check(value)
            elif isinstance(obj, list):
                for item in obj:
                    _check(item)

        _check(json.loads(text))

    def test_no_pretty_print_whitespace_compact_separators(self, tmp_path: Path) -> None:
        """Canonical encoding uses (",", ":") separators -- no space after
        a comma or colon anywhere in the payload line."""
        run_dir, _manifest = _write(tmp_path)
        text = (run_dir / "config.json").read_text(encoding="utf-8").rstrip("\n")
        assert ", " not in text
        assert ": " not in text


# ---------------------------------------------------------------------------
# UTC / Decimal encoding
# ---------------------------------------------------------------------------


class TestUtcAndDecimalEncoding:
    def test_decimal_commission_is_an_exact_string_not_a_lossy_float(self, tmp_path: Path) -> None:
        precise_commission = Decimal("1234.56789012")
        fill = _fill(client_order_id="c1", fill_id="f1", filled_at=NOW)
        execution_result = _execution_result(
            instruction_id="instr-1", fill=fill, commission=precise_commission
        )
        run_dir, _manifest = _write(tmp_path, execution_results=(execution_result,))

        line = (run_dir / "execution_results.jsonl").read_text(encoding="utf-8").splitlines()[0]
        raw = json.loads(line)
        assert raw["commission"] == "1234.56789012"
        assert isinstance(raw["commission"], str)

    def test_equity_point_at_is_canonical_utc_isoformat(self, tmp_path: Path) -> None:
        point = _equity_point(NOW, "100000", "100000")
        run_dir, _manifest = _write(tmp_path, equity_curve=(point,))

        line = (run_dir / "equity_curve.jsonl").read_text(encoding="utf-8").splitlines()[0]
        raw = json.loads(line)
        # Pydantic's own JSON-mode datetime encoding uses a "Z" UTC suffix
        # (RFC 3339's canonical zero-offset spelling), not stdlib
        # datetime.isoformat()'s "+00:00" -- both denote the identical UTC
        # instant; asserting the "Z" suffix directly (rather than
        # NOW.isoformat()) proves the encoding is genuinely canonical UTC,
        # not merely an equal-but-differently-spelled offset.
        assert raw["at"] == "2026-06-15T14:30:00Z"
        assert datetime.fromisoformat(raw["at"].replace("Z", "+00:00")) == NOW

    def test_round_trip_trade_entry_exit_time_are_canonical_utc_isoformat(
        self, tmp_path: Path
    ) -> None:
        trade = _round_trip(entry_time=NOW, exit_time=NOW + timedelta(hours=2))
        run_dir, _manifest = _write(tmp_path, round_trip_trades=(trade,))

        line = (run_dir / "round_trip_trades.jsonl").read_text(encoding="utf-8").splitlines()[0]
        raw = json.loads(line)
        # See test_equity_point_at_is_canonical_utc_isoformat's own comment:
        # pydantic's JSON-mode datetime encoding uses a "Z" UTC suffix, not
        # stdlib isoformat()'s "+00:00".
        assert raw["entry_time"] == "2026-06-15T14:30:00Z"
        assert raw["exit_time"] == "2026-06-15T16:30:00Z"
        assert datetime.fromisoformat(raw["entry_time"].replace("Z", "+00:00")) == NOW
        assert datetime.fromisoformat(raw["exit_time"].replace("Z", "+00:00")) == (
            NOW + timedelta(hours=2)
        )


# ---------------------------------------------------------------------------
# No NaN / Infinity (fail-closed) -- with a live RED/GREEN guard proof
# ---------------------------------------------------------------------------


class TestNoNanOrInfinity:
    def test_nan_fill_quantity_is_rejected_not_silently_written(self, tmp_path: Path) -> None:
        """Fill's own validator only rejects quantity <= 0 -- a comparison
        against NaN is always False, so `Fill(quantity=math.nan, ...)`
        passes ordinary construction untouched (see artifacts.py module
        docstring). This module's own canonical encoding step
        (allow_nan=False) is the last line of defense; this test proves it
        actually runs.

        Manual RED/GREEN proof performed while authoring this test (per
        packet instructions): temporarily removed `allow_nan=False` from
        `_canonical_json_text` in artifacts.py (leaving plain
        `json.dumps(payload, sort_keys=True, separators=(",", ":"))`) --
        this test then FAILED (no exception was raised; a NaN literal was
        silently written to execution_results.jsonl). Restoring
        `allow_nan=False` made it pass again (GREEN). This confirms the
        test is not vacuously true.
        """
        hostile_fill = Fill(
            client_order_id="c1",
            fill_id="f1",
            symbol="SPY",
            side=OrderSide.BUY,
            quantity=math.nan,
            price=100.0,
            filled_at=NOW,
        )
        assert math.isnan(hostile_fill.quantity)  # sanity: construction really let NaN through
        execution_result = _execution_result(instruction_id="instr-1", fill=hostile_fill)
        result = _result(execution_results=(execution_result,))
        metrics = compute_metrics(result)
        comparison = compare_strategies(metrics)
        writer = BacktestArtifactWriter(tmp_path)

        with pytest.raises(ArtifactWriteError):
            writer.write(
                run_id="d" * 64,
                result=result,
                metrics=metrics,
                comparison=comparison,
                provenance=_provenance(),
            )

        # And nothing was left behind by the failed attempt.
        assert not (tmp_path / ("d" * 64)).exists() or list((tmp_path / ("d" * 64)).iterdir()) == []


# ---------------------------------------------------------------------------
# Atomic completion -- with a live RED/GREEN guard proof
# ---------------------------------------------------------------------------


class TestAtomicCompletion:
    def test_no_temp_file_left_behind_after_a_mid_write_failure(self, tmp_path: Path) -> None:
        """Inject a failure inside os.replace partway through the six-file
        write loop and prove no orphaned `.tmp` sibling remains afterward.

        Manual RED/GREEN proof performed while authoring this test: with
        `_atomic_write`'s own `except BaseException: tmp_path.exists() ...
        unlink(...)` cleanup temporarily removed, this test FAILED (an
        orphaned `.<name>.<uuid>.tmp` file was left in the run directory).
        Restoring the cleanup made it pass again (GREEN).
        """
        result, metrics, comparison = _artifact_inputs(round_trip_trades=(_round_trip(),))
        writer = BacktestArtifactWriter(tmp_path)
        run_id = "e" * 64

        real_replace = os.replace
        call_count = {"n": 0}

        def _flaky_replace(src, dst):
            call_count["n"] += 1
            if call_count["n"] == 2:
                raise OSError("injected failure for test_no_temp_file_left_behind")
            return real_replace(src, dst)

        with patch("tradebot.backtest.artifacts.os.replace", side_effect=_flaky_replace):
            with pytest.raises(OSError):
                writer.write(
                    run_id=run_id,
                    result=result,
                    metrics=metrics,
                    comparison=comparison,
                    provenance=_provenance(),
                )

        run_dir = tmp_path / run_id
        leftover_tmp_files = [p for p in run_dir.iterdir() if p.name.endswith(".tmp")]
        assert leftover_tmp_files == []

    def test_files_written_before_the_failure_point_remain_intact(self, tmp_path: Path) -> None:
        """The activity and config artifacts must remain complete when a
        later file's write failed -- each file's own atomic rename is an
        independent commit, not part of one larger transaction."""
        result, metrics, comparison = _artifact_inputs()
        writer = BacktestArtifactWriter(tmp_path)
        run_id = "f" * 64

        real_replace = os.replace

        def _fail_after_config(src, dst):
            if Path(dst).name == "control_activations.jsonl":
                raise OSError("injected failure")
            return real_replace(src, dst)

        with patch("tradebot.backtest.artifacts.os.replace", side_effect=_fail_after_config):
            with pytest.raises(OSError):
                writer.write(
                    run_id=run_id,
                    result=result,
                    metrics=metrics,
                    comparison=comparison,
                    provenance=_provenance(),
                )

        run_dir = tmp_path / run_id
        assert (run_dir / "config.json").exists()
        parsed = json.loads((run_dir / "config.json").read_text(encoding="utf-8"))
        assert parsed["currency"] == "USD"
        assert json.loads((run_dir / "activity.json").read_bytes())["availability"] == "unavailable"
        assert not (run_dir / "manifest.json").exists()

    def test_transient_permission_error_on_replace_is_retried_and_succeeds(
        self, tmp_path: Path
    ) -> None:
        """Independently reproduced on this repository's Windows
        environment: `os.replace` occasionally raises a transient
        `PermissionError` (WinError 32, "used by another process") for a
        freshly-created sibling temp file, most likely a real-time
        antivirus/indexer scan momentarily holding it open. Proves
        `_replace_with_retry` survives two such transient failures and
        still completes the write -- never surfaces the transient error to
        the caller.

        Manual RED/GREEN proof performed while authoring this test: with
        `_atomic_write` calling `os.replace` directly (no retry), this test
        FAILED (`PermissionError` propagated on the first transient
        failure). Routing through `_replace_with_retry` made it pass again
        (GREEN).
        """
        result, metrics, comparison = _artifact_inputs()
        writer = BacktestArtifactWriter(tmp_path)
        run_id = "1" * 64

        real_replace = os.replace
        call_count = {"n": 0}

        def _flaky_then_ok_replace(src, dst):
            call_count["n"] += 1
            if call_count["n"] in (1, 2):
                raise PermissionError(32, "used by another process")
            return real_replace(src, dst)

        with patch("tradebot.backtest.artifacts.os.replace", side_effect=_flaky_then_ok_replace):
            with patch("tradebot.backtest.artifacts.time.sleep"):
                manifest = writer.write(
                    run_id=run_id,
                    result=result,
                    metrics=metrics,
                    comparison=comparison,
                    provenance=_provenance(),
                )

        run_dir = tmp_path / run_id
        assert manifest.run_id == run_id
        for entry in manifest.files:
            assert entry.sha256 == _sha256_of(run_dir / entry.name)
        leftover_tmp_files = [p for p in run_dir.iterdir() if p.name.endswith(".tmp")]
        assert leftover_tmp_files == []

    def test_persistent_permission_error_on_replace_exhausts_retries_and_raises(
        self, tmp_path: Path
    ) -> None:
        """A `PermissionError` that never clears (a genuine ACL/permission
        failure, not a transient scan) must still surface to the caller
        after the bounded retry budget -- the retry never masks a real
        failure -- and no orphaned `.tmp` sibling remains."""
        result, metrics, comparison = _artifact_inputs()
        writer = BacktestArtifactWriter(tmp_path)
        run_id = "2" * 64

        def _always_fails(src, dst):
            raise PermissionError(5, "access is denied")

        with patch("tradebot.backtest.artifacts.os.replace", side_effect=_always_fails):
            with patch("tradebot.backtest.artifacts.time.sleep"):
                with pytest.raises(PermissionError):
                    writer.write(
                        run_id=run_id,
                        result=result,
                        metrics=metrics,
                        comparison=comparison,
                        provenance=_provenance(),
                    )

        run_dir = tmp_path / run_id
        leftover_tmp_files = (
            [p for p in run_dir.iterdir() if p.name.endswith(".tmp")] if run_dir.exists() else []
        )
        assert leftover_tmp_files == []

    def test_no_temp_file_ever_appears_on_a_successful_write(self, tmp_path: Path) -> None:
        run_dir, _manifest = _write(tmp_path)
        leftover_tmp_files = [p for p in run_dir.iterdir() if p.name.endswith(".tmp")]
        assert leftover_tmp_files == []


# ---------------------------------------------------------------------------
# Byte identity across directories
# ---------------------------------------------------------------------------


class TestByteIdentityAcrossDirectories:
    def test_identical_logical_inputs_produce_byte_identical_files_in_two_directories(
        self, tmp_path: Path
    ) -> None:
        result, metrics, comparison = _artifact_inputs(
            equity_curve=(_equity_point(NOW, "100000", "100500"),),
            round_trip_trades=(_round_trip(),),
            execution_results=(
                _execution_result(
                    instruction_id="instr-1",
                    fill=_fill(client_order_id="c1", fill_id="f1", filled_at=NOW),
                ),
            ),
        )
        run_id = "9" * 64

        dir_a = tmp_path / "output_layout_a"
        dir_b = tmp_path / "somewhere" / "else" / "output_layout_b"
        writer_a = BacktestArtifactWriter(dir_a)
        writer_b = BacktestArtifactWriter(dir_b)

        writer_a.write(
            run_id=run_id,
            result=result,
            metrics=metrics,
            comparison=comparison,
            provenance=_provenance(),
        )
        writer_b.write(
            run_id=run_id,
            result=result,
            metrics=metrics,
            comparison=comparison,
            provenance=_provenance(),
        )

        for name in (*EXPECTED_ARTIFACT_NAMES, "manifest.json"):
            bytes_a = (dir_a / run_id / name).read_bytes()
            bytes_b = (dir_b / run_id / name).read_bytes()
            assert bytes_a == bytes_b, f"{name} differed across output directories"

    def test_rewriting_the_same_directory_twice_is_byte_identical(self, tmp_path: Path) -> None:
        result, metrics, comparison = _artifact_inputs(round_trip_trades=(_round_trip(),))
        writer = BacktestArtifactWriter(tmp_path)
        run_id = "8" * 64

        writer.write(
            run_id=run_id,
            result=result,
            metrics=metrics,
            comparison=comparison,
            provenance=_provenance(),
        )
        first_bytes = {
            name: (tmp_path / run_id / name).read_bytes()
            for name in (*EXPECTED_ARTIFACT_NAMES, "manifest.json")
        }
        writer.write(
            run_id=run_id,
            result=result,
            metrics=metrics,
            comparison=comparison,
            provenance=_provenance(),
        )
        second_bytes = {
            name: (tmp_path / run_id / name).read_bytes()
            for name in (*EXPECTED_ARTIFACT_NAMES, "manifest.json")
        }
        assert first_bytes == second_bytes
