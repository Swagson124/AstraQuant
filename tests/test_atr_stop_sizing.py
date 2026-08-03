"""Phase 7B Slice 16: pure ATR stop-distance ownership resolution and
ATR-based candidate sizing.

Resolves who owns "which ATR multiple applies as a candidate's stop
distance" (momentum breakout/trend following reuse their own declared
`atr_trail_multiple`; mean reversion uses its own distinct
`stop_atr_multiple`, since it never trails), computes the resulting
stop distance/stop price from caller-supplied ATR evidence, and sizes a
candidate quantity/notional from account equity, `risk_per_trade_pct`,
and that stop distance using the ~1%-of-equity ATR risk-sizing formula
(PROJECT.md §6 / SPEC.md). The resulting `candidate_notional` is exactly
the input `risk.position_limits.evaluate_position_limits` already
consumes — proven directly by composing both in this file.

Out of scope, unchanged from Slice 15's carried-forward exclusions: ATR
evidence provenance/freshness, SPY/QQQ combined open risk, correlation,
daily loss, drawdown, kill switch, persistence, broker calls, and any
production orchestration path that would actually invoke this module.
"""

from __future__ import annotations

import decimal
import subprocess
import sys
import textwrap
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.core.config import (
    MeanReversionParameters,
    MomentumBreakoutParameters,
    RiskConfig,
    TrendFollowingParameters,
)
from tradebot.core.exposure_ledger import (
    EXPOSURE_LEDGER_SCHEMA_VERSION,
    EntryExposureObligation,
    ExposureLedgerSnapshot,
    SymbolExposure,
    compute_exposure_ledger_snapshot_identity,
)
from tradebot.risk.atr_stop_sizing import (
    AtrSizedCandidate,
    AtrStopDistanceResult,
    AtrStopSizingInputError,
    build_atr_stop_candidate_for_strategy,
    compute_atr_stop_distance,
    resolve_atr_period,
    resolve_stop_atr_multiple,
    size_atr_stop_candidate,
)
from tradebot.risk.position_limits import (
    PositionLimitFindingKind,
    evaluate_position_limits,
)

EVALUATED_AT = datetime(2026, 8, 2, 12, 0, tzinfo=UTC)


# --- shared fixtures ---


def _risk_config(**overrides: object) -> RiskConfig:
    values: dict[str, object] = {
        "risk_per_trade_pct": 1.0,
        "hard_stop_required": True,
        "never_increase_risk_after_loss": True,
        "never_scale_up_after_wins": True,
        "per_position_max_pct": 25.0,
        "gross_exposure_max_pct": 100.0,
        "spy_qqq_combined_open_risk_max_pct": 1.5,
        "daily_loss_limit_pct": 3.0,
        "max_drawdown_circuit_breaker_pct": 10.0,
        "risk_on_correlation_rule": True,
        "kill_switch_enabled": True,
        "min_order_notional_usd": 10.0,
    }
    values.update(overrides)
    return RiskConfig(**values)


def _mean_reversion_parameters(**overrides: object) -> MeanReversionParameters:
    values: dict[str, object] = {
        "moving_average_period": 20,
        "entry_threshold_sigma": 1.5,
        "exit_target": "mean",
        "stop_atr_multiple": 2.0,
        "stop_atr_period": 14,
    }
    values.update(overrides)
    return MeanReversionParameters(**values)


def _momentum_breakout_parameters(**overrides: object) -> MomentumBreakoutParameters:
    values: dict[str, object] = {
        "breakout_period": 20,
        "volume_multiple": 1.5,
        "volume_period": 20,
        "atr_trail_multiple": 2.0,
        "atr_period": 14,
    }
    values.update(overrides)
    return MomentumBreakoutParameters(**values)


def _trend_following_parameters(**overrides: object) -> TrendFollowingParameters:
    values: dict[str, object] = {
        "fast_ema_period": 50,
        "slow_ema_period": 200,
        "atr_trail_multiple": 3.0,
        "atr_period": 14,
    }
    values.update(overrides)
    return TrendFollowingParameters(**values)


def _ledger_snapshot(
    *,
    account_snapshot_identity: str = "a" * 64,
    account_currency: str = "USD",
    account_equity: Decimal = Decimal("100000.00"),
    positions: tuple[SymbolExposure, ...] = (),
    entry_obligations: tuple[EntryExposureObligation, ...] = (),
    gross_position_notional: Decimal = Decimal("0"),
    reserved_entry_notional: Decimal = Decimal("0"),
    gross_committed_notional: Decimal = Decimal("0"),
    computed_at: datetime = EVALUATED_AT,
) -> ExposureLedgerSnapshot:
    identity = compute_exposure_ledger_snapshot_identity(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity=account_snapshot_identity,
        account_currency=account_currency,
        account_equity=account_equity,
        positions=positions,
        entry_obligations=entry_obligations,
        gross_position_notional=gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=computed_at,
    )
    return ExposureLedgerSnapshot(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity=account_snapshot_identity,
        account_currency=account_currency,
        account_equity=account_equity,
        positions=positions,
        entry_obligations=entry_obligations,
        gross_position_notional=gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=computed_at,
        exposure_ledger_snapshot_identity=identity,
    )


class _HostileDecimalSubclass(Decimal):
    """A Decimal subclass, rejected by every `type(value) is Decimal`
    strict check in this module even though `isinstance` would accept it —
    the same defense position_limits.py's own hostile-subclass tests
    exercise."""


def _stop_distance_values(**overrides: object) -> dict[str, object]:
    values: dict[str, object] = {
        "atr": Decimal("2.50"),
        "atr_multiple": Decimal("2"),
        "reference_price": Decimal("100.00"),
    }
    values.update(overrides)
    return values


# --- resolve_stop_atr_multiple: stop-distance ownership resolution ---


def test_resolves_momentum_breakout_atr_trail_multiple():
    parameters = _momentum_breakout_parameters(atr_trail_multiple=2.0)
    assert resolve_stop_atr_multiple(parameters) == Decimal("2.0")


def test_resolves_trend_following_atr_trail_multiple():
    parameters = _trend_following_parameters(atr_trail_multiple=3.0)
    assert resolve_stop_atr_multiple(parameters) == Decimal("3.0")


def test_resolves_mean_reversion_stop_atr_multiple_not_atr_trail_multiple():
    parameters = _mean_reversion_parameters(stop_atr_multiple=2.5)
    assert resolve_stop_atr_multiple(parameters) == Decimal("2.5")


def test_resolve_stop_atr_multiple_rejects_unrecognized_type():
    with pytest.raises(AtrStopSizingInputError):
        resolve_stop_atr_multiple(object())


# --- resolve_atr_period: configured ATR period ownership resolution
# (independent-review remediation, Finding 4) -- mirrors
# resolve_stop_atr_multiple's own per-strategy-type dispatch, since the
# bootstrap-owned ATR evidence authority must query for exactly the
# configured period each strategy type owns, never a caller-fabricated one ---


def test_resolves_momentum_breakout_atr_period():
    parameters = _momentum_breakout_parameters(atr_period=10)
    assert resolve_atr_period(parameters) == 10


def test_resolves_trend_following_atr_period():
    parameters = _trend_following_parameters(atr_period=21)
    assert resolve_atr_period(parameters) == 21


def test_resolves_mean_reversion_stop_atr_period_not_atr_period():
    parameters = _mean_reversion_parameters(stop_atr_period=7)
    assert resolve_atr_period(parameters) == 7


def test_resolve_atr_period_rejects_unrecognized_type():
    with pytest.raises(AtrStopSizingInputError):
        resolve_atr_period(object())


def test_resolve_atr_period_matches_real_btc_gld_uso_yaml():
    from tradebot.core.config import DEFAULT_CONFIG_DIR, load_strategy_configs

    by_name = {c.name: c for c in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    assert resolve_atr_period(by_name["btc_momentum_breakout"].parameters) == 14
    assert resolve_atr_period(by_name["gld_trend_following"].parameters) == 14
    assert resolve_atr_period(by_name["uso_trend_following"].parameters) == 14
    assert resolve_atr_period(by_name["spy_mean_reversion"].parameters) == 14
    assert resolve_atr_period(by_name["qqq_mean_reversion"].parameters) == 14


def test_resolve_stop_atr_multiple_rejects_unsafe_model_construct_bypass():
    tampered = MomentumBreakoutParameters.model_construct(
        breakout_period=20,
        volume_multiple=1.5,
        volume_period=20,
        atr_trail_multiple=-999.0,
        atr_period=14,
    )
    with pytest.raises(AtrStopSizingInputError):
        resolve_stop_atr_multiple(tampered)


def test_resolve_stop_atr_multiple_rejects_unsafe_model_copy_bypass():
    valid = _momentum_breakout_parameters()
    tampered = valid.model_copy(update={"atr_trail_multiple": float("nan")})
    with pytest.raises(AtrStopSizingInputError):
        resolve_stop_atr_multiple(tampered)


def test_resolve_stop_atr_multiple_rejects_extra_field_bypass():
    valid = _momentum_breakout_parameters()
    object.__setattr__(valid, "__dict__", {**vars(valid), "sneaky": 1})
    with pytest.raises(AtrStopSizingInputError):
        resolve_stop_atr_multiple(valid)


# --- resolve_stop_atr_multiple: positive infinity fails closed (Independent
# Codex High review, Phase 7B Slice 16 remediation). Every ordinary
# construction path already rejects float('inf') at the Field level
# (allow_inf_nan=False); these prove the public resolver itself also fails
# closed for an unsafely bypassed instance, rather than relying solely on
# that Field constraint. ---


def test_resolve_stop_atr_multiple_rejects_infinite_stop_atr_multiple_bypass():
    tampered = MeanReversionParameters.model_construct(
        moving_average_period=20,
        entry_threshold_sigma=1.5,
        exit_target="mean",
        stop_atr_multiple=float("inf"),
        stop_atr_period=14,
    )
    with pytest.raises(AtrStopSizingInputError):
        resolve_stop_atr_multiple(tampered)


def test_resolve_stop_atr_multiple_rejects_infinite_momentum_atr_trail_multiple_bypass():
    tampered = MomentumBreakoutParameters.model_construct(
        breakout_period=20,
        volume_multiple=1.5,
        volume_period=20,
        atr_trail_multiple=float("inf"),
        atr_period=14,
    )
    with pytest.raises(AtrStopSizingInputError):
        resolve_stop_atr_multiple(tampered)


def test_resolve_stop_atr_multiple_rejects_infinite_trend_atr_trail_multiple_bypass():
    tampered = TrendFollowingParameters.model_construct(
        fast_ema_period=50,
        slow_ema_period=200,
        atr_trail_multiple=float("inf"),
        atr_period=14,
    )
    with pytest.raises(AtrStopSizingInputError):
        resolve_stop_atr_multiple(tampered)


def test_resolve_stop_atr_multiple_rejects_infinity_via_model_copy_bypass():
    valid = _momentum_breakout_parameters()
    tampered = valid.model_copy(update={"atr_trail_multiple": float("inf")})
    with pytest.raises(AtrStopSizingInputError):
        resolve_stop_atr_multiple(tampered)


def test_resolve_stop_atr_multiple_rejects_positive_infinity_in_optimized_mode():
    script = textwrap.dedent("""
        import sys
        sys.path.insert(0, {src!r})
        from tradebot.core.config import MomentumBreakoutParameters
        from tradebot.risk.atr_stop_sizing import (
            AtrStopSizingInputError,
            resolve_stop_atr_multiple,
        )

        tampered = MomentumBreakoutParameters.model_construct(
            breakout_period=20,
            volume_multiple=1.5,
            volume_period=20,
            atr_trail_multiple=float("inf"),
            atr_period=14,
        )
        try:
            resolve_stop_atr_multiple(tampered)
        except AtrStopSizingInputError:
            pass
        else:
            raise SystemExit("resolve_stop_atr_multiple accepted positive infinity")

        print("OK")
        """).format(src=str(Path(__file__).resolve().parents[1] / "src"))
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout


# --- real committed strategy configs (Phase 7B Slice 16 wiring proof) ---


def test_resolve_stop_atr_multiple_matches_real_btc_gld_uso_yaml():
    from tradebot.core.config import load_strategy_configs

    by_name = {s.name: s for s in load_strategy_configs()}
    assert resolve_stop_atr_multiple(by_name["btc_momentum_breakout"].parameters) == Decimal("2.0")
    assert resolve_stop_atr_multiple(by_name["gld_trend_following"].parameters) == Decimal("3.0")
    assert resolve_stop_atr_multiple(by_name["uso_trend_following"].parameters) == Decimal("3.0")
    assert resolve_stop_atr_multiple(by_name["spy_mean_reversion"].parameters) == Decimal("2.0")
    assert resolve_stop_atr_multiple(by_name["qqq_mean_reversion"].parameters) == Decimal("2.0")


# --- compute_atr_stop_distance ---


def test_computes_stop_distance_and_stop_price():
    result = compute_atr_stop_distance(
        atr=Decimal("2.50"), atr_multiple=Decimal("2"), reference_price=Decimal("100.00")
    )
    assert isinstance(result, AtrStopDistanceResult)
    assert result.stop_distance == Decimal("5.00")
    assert result.stop_price == Decimal("95.00")


@pytest.mark.parametrize(
    "field_name,bad_value",
    [
        ("atr", Decimal("0")),
        ("atr", Decimal("-1")),
        ("atr", "2.5"),
        ("atr", float("nan")),
        ("atr_multiple", Decimal("0")),
        ("atr_multiple", Decimal("-2")),
        ("reference_price", Decimal("0")),
        ("reference_price", Decimal("-100")),
    ],
)
def test_compute_atr_stop_distance_rejects_invalid_inputs(field_name, bad_value):
    values = _stop_distance_values(**{field_name: bad_value})
    with pytest.raises(AtrStopSizingInputError):
        compute_atr_stop_distance(**values)


def test_compute_atr_stop_distance_rejects_nonfinite_atr():
    with pytest.raises(AtrStopSizingInputError):
        compute_atr_stop_distance(
            atr=Decimal("Infinity"), atr_multiple=Decimal("2"), reference_price=Decimal("100.00")
        )


@pytest.mark.parametrize("field_name", ["atr", "atr_multiple", "reference_price"])
def test_compute_atr_stop_distance_rejects_decimal_subclass(field_name):
    base = _stop_distance_values()
    values = _stop_distance_values(**{field_name: _HostileDecimalSubclass(base[field_name])})
    with pytest.raises(AtrStopSizingInputError):
        compute_atr_stop_distance(**values)


@pytest.mark.parametrize("field_name", ["atr", "reference_price"])
def test_compute_atr_stop_distance_rejects_hostile_huge_exponent_before_arithmetic(field_name):
    values = _stop_distance_values(**{field_name: Decimal("1E+1000000000")})
    with pytest.raises(AtrStopSizingInputError):
        compute_atr_stop_distance(**values)


@pytest.mark.parametrize("field_name", ["atr", "reference_price"])
def test_compute_atr_stop_distance_rejects_hostile_tiny_exponent_before_arithmetic(field_name):
    values = _stop_distance_values(**{field_name: Decimal("1E-1000000000")})
    with pytest.raises(AtrStopSizingInputError):
        compute_atr_stop_distance(**values)


def test_compute_atr_stop_distance_rejects_stop_distance_at_or_above_reference_price():
    with pytest.raises(AtrStopSizingInputError):
        compute_atr_stop_distance(
            atr=Decimal("60.00"), atr_multiple=Decimal("2"), reference_price=Decimal("100.00")
        )


def test_compute_atr_stop_distance_rejects_stop_distance_exactly_equal_to_reference_price():
    with pytest.raises(AtrStopSizingInputError):
        compute_atr_stop_distance(
            atr=Decimal("50.00"), atr_multiple=Decimal("2"), reference_price=Decimal("100.00")
        )


def test_atr_stop_distance_result_is_frozen_and_rejects_unknown_fields():
    result = compute_atr_stop_distance(
        atr=Decimal("2.50"), atr_multiple=Decimal("2"), reference_price=Decimal("100.00")
    )
    with pytest.raises(ValidationError):
        result.stop_distance = Decimal("1")
    with pytest.raises(ValidationError):
        AtrStopDistanceResult(**(result.model_dump() | {"unexpected": True}))


def test_compute_atr_stop_distance_is_exact_under_low_precision_trapping_context():
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.InvalidOperation] = True
        result = compute_atr_stop_distance(
            atr=Decimal("2.50"), atr_multiple=Decimal("2"), reference_price=Decimal("100.00")
        )
    assert result.stop_distance == Decimal("5.00")
    assert result.stop_price == Decimal("95.00")


# --- size_atr_stop_candidate ---


def test_sizes_candidate_quantity_and_notional_exactly():
    result = size_atr_stop_candidate(
        account_equity=Decimal("100000.00"),
        risk_config=_risk_config(risk_per_trade_pct=1.0),
        atr=Decimal("2.50"),
        atr_multiple=Decimal("2"),
        reference_price=Decimal("100.00"),
        quantity_scale=0,
        money_scale=2,
    )
    assert isinstance(result, AtrSizedCandidate)
    # risk_dollars = 100000 * 1% = 1000; stop_distance = 5.00; quantity = 200
    assert result.quantity == Decimal("200")
    assert result.candidate_notional == Decimal("20000.00")
    assert result.stop_distance == Decimal("5.00")
    assert result.stop_price == Decimal("95.00")


def test_sizes_fractional_crypto_quantity_at_scale_eight():
    result = size_atr_stop_candidate(
        account_equity=Decimal("1000.00"),
        risk_config=_risk_config(risk_per_trade_pct=1.0),
        atr=Decimal("50.00"),
        atr_multiple=Decimal("2"),
        reference_price=Decimal("30000.00"),
        quantity_scale=8,
        money_scale=2,
    )
    # risk_dollars = 10.00; stop_distance = 100.00; quantity = 0.1 exactly
    assert result.quantity == Decimal("0.10000000")
    assert result.candidate_notional == Decimal("3000.00")


def test_candidate_notional_rounds_ceiling_never_under_reserves():
    # quantity floors to a value whose exact notional has a sub-cent
    # remainder; candidate_notional must round up (CEIL), never down.
    result = size_atr_stop_candidate(
        account_equity=Decimal("100.00"),
        risk_config=_risk_config(risk_per_trade_pct=1.0),
        atr=Decimal("1.00"),
        atr_multiple=Decimal("3"),
        reference_price=Decimal("100.33"),
        quantity_scale=8,
        money_scale=2,
    )
    # risk_dollars = 1.00; stop_distance = 3.00; quantity floors to
    # 0.33333333 at scale 8 (never 0.33333334, which would overstate it).
    assert result.quantity == Decimal("0.33333333")
    exact_notional = result.quantity * Decimal("100.33")
    # exact_notional has more than 2 fractional digits; candidate_notional
    # must be the ceiling to 2 decimal places, strictly >= the exact value.
    assert result.candidate_notional >= exact_notional
    assert result.candidate_notional == Decimal("33.45")


def test_size_atr_stop_candidate_rejects_zero_quantity_after_flooring():
    with pytest.raises(AtrStopSizingInputError):
        size_atr_stop_candidate(
            account_equity=Decimal("10.00"),
            risk_config=_risk_config(risk_per_trade_pct=0.001),
            atr=Decimal("2.50"),
            atr_multiple=Decimal("2"),
            reference_price=Decimal("100.00"),
            quantity_scale=0,
            money_scale=2,
        )


def test_size_atr_stop_candidate_rejects_zero_risk_per_trade_pct():
    with pytest.raises(AtrStopSizingInputError):
        size_atr_stop_candidate(
            account_equity=Decimal("100000.00"),
            risk_config=_risk_config(risk_per_trade_pct=0.0),
            atr=Decimal("2.50"),
            atr_multiple=Decimal("2"),
            reference_price=Decimal("100.00"),
            quantity_scale=0,
            money_scale=2,
        )


@pytest.mark.parametrize("bad_scale", [-1, 9, 1.0, "2", True])
def test_size_atr_stop_candidate_rejects_invalid_quantity_scale(bad_scale):
    with pytest.raises(AtrStopSizingInputError):
        size_atr_stop_candidate(
            account_equity=Decimal("100000.00"),
            risk_config=_risk_config(risk_per_trade_pct=1.0),
            atr=Decimal("2.50"),
            atr_multiple=Decimal("2"),
            reference_price=Decimal("100.00"),
            quantity_scale=bad_scale,
            money_scale=2,
        )


@pytest.mark.parametrize("bad_scale", [-1, 9, 1.0, "2", True])
def test_size_atr_stop_candidate_rejects_invalid_money_scale(bad_scale):
    with pytest.raises(AtrStopSizingInputError):
        size_atr_stop_candidate(
            account_equity=Decimal("100000.00"),
            risk_config=_risk_config(risk_per_trade_pct=1.0),
            atr=Decimal("2.50"),
            atr_multiple=Decimal("2"),
            reference_price=Decimal("100.00"),
            quantity_scale=0,
            money_scale=bad_scale,
        )


def test_size_atr_stop_candidate_rejects_non_decimal_account_equity():
    with pytest.raises(AtrStopSizingInputError):
        size_atr_stop_candidate(
            account_equity=100000.0,
            risk_config=_risk_config(),
            atr=Decimal("2.50"),
            atr_multiple=Decimal("2"),
            reference_price=Decimal("100.00"),
            quantity_scale=0,
            money_scale=2,
        )


def test_size_atr_stop_candidate_rejects_negative_account_equity():
    with pytest.raises(AtrStopSizingInputError):
        size_atr_stop_candidate(
            account_equity=Decimal("-1.00"),
            risk_config=_risk_config(),
            atr=Decimal("2.50"),
            atr_multiple=Decimal("2"),
            reference_price=Decimal("100.00"),
            quantity_scale=0,
            money_scale=2,
        )


def test_size_atr_stop_candidate_rejects_hostile_huge_exponent_account_equity():
    with pytest.raises(AtrStopSizingInputError):
        size_atr_stop_candidate(
            account_equity=Decimal("1E+1000000000"),
            risk_config=_risk_config(),
            atr=Decimal("2.50"),
            atr_multiple=Decimal("2"),
            reference_price=Decimal("100.00"),
            quantity_scale=0,
            money_scale=2,
        )


def test_size_atr_stop_candidate_rejects_unsafe_risk_config_bypass():
    tampered = _risk_config().model_copy(update={"risk_per_trade_pct": 999.0})
    with pytest.raises(AtrStopSizingInputError):
        size_atr_stop_candidate(
            account_equity=Decimal("100000.00"),
            risk_config=tampered,
            atr=Decimal("2.50"),
            atr_multiple=Decimal("2"),
            reference_price=Decimal("100.00"),
            quantity_scale=0,
            money_scale=2,
        )


def test_size_atr_stop_candidate_rejects_wrong_type_risk_config():
    with pytest.raises(AtrStopSizingInputError):
        size_atr_stop_candidate(
            account_equity=Decimal("100000.00"),
            risk_config=object(),
            atr=Decimal("2.50"),
            atr_multiple=Decimal("2"),
            reference_price=Decimal("100.00"),
            quantity_scale=0,
            money_scale=2,
        )


def test_atr_sized_candidate_is_frozen_and_rejects_unknown_fields():
    result = size_atr_stop_candidate(
        account_equity=Decimal("100000.00"),
        risk_config=_risk_config(risk_per_trade_pct=1.0),
        atr=Decimal("2.50"),
        atr_multiple=Decimal("2"),
        reference_price=Decimal("100.00"),
        quantity_scale=0,
        money_scale=2,
    )
    with pytest.raises(ValidationError):
        result.quantity = Decimal("1")
    with pytest.raises(ValidationError):
        AtrSizedCandidate(**(result.model_dump() | {"unexpected": True}))


def test_size_atr_stop_candidate_is_exact_under_low_precision_trapping_context():
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.InvalidOperation] = True
        result = size_atr_stop_candidate(
            account_equity=Decimal("100000.00"),
            risk_config=_risk_config(risk_per_trade_pct=1.0),
            atr=Decimal("2.50"),
            atr_multiple=Decimal("2"),
            reference_price=Decimal("100.00"),
            quantity_scale=0,
            money_scale=2,
        )
    assert result.quantity == Decimal("200")
    assert result.candidate_notional == Decimal("20000.00")


# --- build_atr_stop_candidate_for_strategy: end-to-end ownership + sizing ---


def test_build_atr_stop_candidate_for_momentum_breakout_strategy():
    result = build_atr_stop_candidate_for_strategy(
        parameters=_momentum_breakout_parameters(atr_trail_multiple=2.0),
        risk_config=_risk_config(risk_per_trade_pct=1.0),
        account_equity=Decimal("100000.00"),
        atr=Decimal("2.50"),
        reference_price=Decimal("100.00"),
        quantity_scale=0,
        money_scale=2,
    )
    assert result.atr_multiple == Decimal("2.0")
    assert result.candidate_notional == Decimal("20000.00")


def test_build_atr_stop_candidate_for_mean_reversion_strategy_uses_stop_atr_multiple():
    result = build_atr_stop_candidate_for_strategy(
        parameters=_mean_reversion_parameters(stop_atr_multiple=2.0),
        risk_config=_risk_config(risk_per_trade_pct=1.0),
        account_equity=Decimal("100000.00"),
        atr=Decimal("2.50"),
        reference_price=Decimal("100.00"),
        quantity_scale=0,
        money_scale=2,
    )
    assert result.atr_multiple == Decimal("2.0")
    assert result.candidate_notional == Decimal("20000.00")


def test_build_atr_stop_candidate_for_strategy_rejects_unrecognized_parameters_type():
    with pytest.raises(AtrStopSizingInputError):
        build_atr_stop_candidate_for_strategy(
            parameters=object(),
            risk_config=_risk_config(),
            account_equity=Decimal("100000.00"),
            atr=Decimal("2.50"),
            reference_price=Decimal("100.00"),
            quantity_scale=0,
            money_scale=2,
        )


# --- composition with risk.position_limits (Phase 7B Slice 15) ---


def test_atr_sized_candidate_composes_admissibly_with_position_limits():
    snapshot = _ledger_snapshot(account_equity=Decimal("100000.00"))
    risk_config = _risk_config(
        risk_per_trade_pct=1.0, per_position_max_pct=25.0, gross_exposure_max_pct=100.0
    )
    candidate = size_atr_stop_candidate(
        account_equity=Decimal("100000.00"),
        risk_config=risk_config,
        atr=Decimal("2.50"),
        atr_multiple=Decimal("2"),
        reference_price=Decimal("100.00"),
        quantity_scale=0,
        money_scale=2,
    )

    result = evaluate_position_limits(
        snapshot=snapshot,
        risk_config=risk_config,
        symbol="SPY",
        candidate_notional=candidate.candidate_notional,
    )

    assert result.findings == ()


def test_atr_sized_candidate_composes_with_position_limits_cap_breach():
    # A large existing SPY position plus a ~1%-of-equity ATR candidate on
    # top of it still breaches the per-position cap deterministically.
    snapshot = _ledger_snapshot(
        account_equity=Decimal("100000.00"),
        positions=(
            SymbolExposure(
                symbol="SPY",
                position_notional=Decimal("24000.00"),
                reserved_notional=Decimal("0"),
                total_notional=Decimal("24000.00"),
            ),
        ),
        gross_position_notional=Decimal("24000.00"),
        gross_committed_notional=Decimal("24000.00"),
    )
    risk_config = _risk_config(
        risk_per_trade_pct=1.0, per_position_max_pct=25.0, gross_exposure_max_pct=100.0
    )
    candidate = size_atr_stop_candidate(
        account_equity=Decimal("100000.00"),
        risk_config=risk_config,
        atr=Decimal("2.50"),
        atr_multiple=Decimal("2"),
        reference_price=Decimal("100.00"),
        quantity_scale=0,
        money_scale=2,
    )

    result = evaluate_position_limits(
        snapshot=snapshot,
        risk_config=risk_config,
        symbol="SPY",
        candidate_notional=candidate.candidate_notional,
    )

    assert result.findings[0].kind == PositionLimitFindingKind.PER_POSITION_CAP_EXCEEDED
