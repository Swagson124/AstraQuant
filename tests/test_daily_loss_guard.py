"""Phase 7D: pure daily-loss circuit-breaker evaluator.

evaluate_daily_loss/require_no_daily_loss_breach decide only whether the
already broker-grounded ExposureLedgerSnapshot's account equity has
breached RiskConfig.daily_loss_limit_pct against a caller-supplied
daily_baseline_equity. Establishing/persisting that baseline, drawdown,
kill switch, sizing, and orchestration are all out of scope.
"""

from __future__ import annotations

import decimal
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from tradebot.core.config import RiskConfig
from tradebot.core.exposure_ledger import (
    EXPOSURE_LEDGER_SCHEMA_VERSION,
    ExposureLedgerSnapshot,
    compute_exposure_ledger_snapshot_identity,
)
from tradebot.risk.daily_loss_guard import (
    DailyLossBreachError,
    DailyLossGuardInputError,
    DailyLossResult,
    evaluate_daily_loss,
    require_no_daily_loss_breach,
)
from tradebot.risk.position_limits import PositionLimitInputError

EVALUATED_AT = datetime(2026, 8, 2, 12, 0, tzinfo=UTC)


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


def _snapshot(
    *,
    account_currency: str = "USD",
    account_equity: Decimal = Decimal("100000.00"),
    computed_at: datetime = EVALUATED_AT,
) -> ExposureLedgerSnapshot:
    identity = compute_exposure_ledger_snapshot_identity(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity="a" * 64,
        account_currency=account_currency,
        account_equity=account_equity,
        positions=(),
        entry_obligations=(),
        gross_position_notional=Decimal("0"),
        reserved_entry_notional=Decimal("0"),
        gross_committed_notional=Decimal("0"),
        computed_at=computed_at,
    )
    return ExposureLedgerSnapshot(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity="a" * 64,
        account_currency=account_currency,
        account_equity=account_equity,
        positions=(),
        entry_obligations=(),
        gross_position_notional=Decimal("0"),
        reserved_entry_notional=Decimal("0"),
        gross_committed_notional=Decimal("0"),
        computed_at=computed_at,
        exposure_ledger_snapshot_identity=identity,
    )


# --- not breached ---


def test_equity_above_baseline_is_not_breached():
    result = evaluate_daily_loss(
        snapshot=_snapshot(account_equity=Decimal("101000.00")),
        risk_config=_risk_config(daily_loss_limit_pct=3.0),
        daily_baseline_equity=Decimal("100000.00"),
    )
    assert isinstance(result, DailyLossResult)
    assert result.is_breached is False
    assert result.blocks_new_entries is False
    assert result.requires_liquidation is False


def test_loss_strictly_under_limit_is_not_breached():
    result = evaluate_daily_loss(
        snapshot=_snapshot(account_equity=Decimal("97001.00")),
        risk_config=_risk_config(daily_loss_limit_pct=3.0),
        daily_baseline_equity=Decimal("100000.00"),
    )
    assert result.is_breached is False


# --- breached ---


def test_exact_equality_at_limit_is_breached():
    result = evaluate_daily_loss(
        snapshot=_snapshot(account_equity=Decimal("97000.00")),
        risk_config=_risk_config(daily_loss_limit_pct=3.0),
        daily_baseline_equity=Decimal("100000.00"),
    )
    assert result.is_breached is True
    assert result.blocks_new_entries is True
    assert result.requires_liquidation is True
    assert "97000.00" in result.detail
    assert "100000.00" in result.detail


def test_loss_beyond_limit_is_breached():
    result = evaluate_daily_loss(
        snapshot=_snapshot(account_equity=Decimal("90000.00")),
        risk_config=_risk_config(daily_loss_limit_pct=3.0),
        daily_baseline_equity=Decimal("100000.00"),
    )
    assert result.is_breached is True


def test_zero_limit_breaches_on_any_loss():
    result = evaluate_daily_loss(
        snapshot=_snapshot(account_equity=Decimal("99999.99")),
        risk_config=_risk_config(daily_loss_limit_pct=0.0),
        daily_baseline_equity=Decimal("100000.00"),
    )
    assert result.is_breached is True


def test_negative_zero_limit_pct_breaches_on_any_loss():
    """A ``daily_loss_limit_pct`` of Python float ``-0.0`` is a
    mathematically valid 0% limit -- ``PercentagePolicyField``'s ``ge=0``
    check accepts it because ``-0.0 == 0.0`` -- but ``Decimal(str(-0.0))``
    is the signed ``Decimal('-0.0')``. Before the fix this leaked a raw,
    uncaught ``ValueError`` out of ``_exact_product`` instead of either a
    correct breach decision or a ``DailyLossGuardInputError``."""
    result = evaluate_daily_loss(
        snapshot=_snapshot(account_equity=Decimal("99999.99")),
        risk_config=_risk_config(daily_loss_limit_pct=-0.0),
        daily_baseline_equity=Decimal("100000.00"),
    )
    assert result.is_breached is True


def test_hundred_percent_limit_never_breaches_before_zero_equity():
    result = evaluate_daily_loss(
        snapshot=_snapshot(account_equity=Decimal("0.01")),
        risk_config=_risk_config(daily_loss_limit_pct=100.0),
        daily_baseline_equity=Decimal("100000.00"),
    )
    assert result.is_breached is False


# --- require_no_daily_loss_breach ---


def test_require_raises_daily_loss_breach_error_on_breach():
    with pytest.raises(DailyLossBreachError) as excinfo:
        require_no_daily_loss_breach(
            snapshot=_snapshot(account_equity=Decimal("90000.00")),
            risk_config=_risk_config(daily_loss_limit_pct=3.0),
            daily_baseline_equity=Decimal("100000.00"),
        )
    assert excinfo.value.result.is_breached is True


def test_require_returns_result_when_not_breached():
    result = require_no_daily_loss_breach(
        snapshot=_snapshot(account_equity=Decimal("100000.00")),
        risk_config=_risk_config(daily_loss_limit_pct=3.0),
        daily_baseline_equity=Decimal("100000.00"),
    )
    assert result.is_breached is False


# --- input rejection ---


def test_non_usd_account_currency_is_rejected():
    with pytest.raises(DailyLossGuardInputError):
        evaluate_daily_loss(
            snapshot=_snapshot(account_currency="EUR"),
            risk_config=_risk_config(),
            daily_baseline_equity=Decimal("100000.00"),
        )


@pytest.mark.parametrize(
    "baseline", [Decimal("0"), Decimal("-1"), Decimal("NaN"), 100000.0, "100000"]
)
def test_invalid_baseline_equity_is_rejected(baseline):
    with pytest.raises(DailyLossGuardInputError):
        evaluate_daily_loss(
            snapshot=_snapshot(),
            risk_config=_risk_config(),
            daily_baseline_equity=baseline,
        )


def test_hostile_bypassed_snapshot_is_rejected():
    snapshot = _snapshot()
    bypassed = snapshot.model_copy(update={"account_currency": "USD"})
    object.__setattr__(bypassed, "extra_field", "smuggled")
    with pytest.raises(DailyLossGuardInputError):
        evaluate_daily_loss(
            snapshot=bypassed,
            risk_config=_risk_config(),
            daily_baseline_equity=Decimal("100000.00"),
        )


def test_hostile_bypassed_risk_config_is_rejected():
    config = _risk_config()
    bypassed = config.model_copy(update={"daily_loss_limit_pct": 3.0})
    object.__setattr__(bypassed, "extra_field", "smuggled")
    with pytest.raises(DailyLossGuardInputError):
        evaluate_daily_loss(
            snapshot=_snapshot(),
            risk_config=bypassed,
            daily_baseline_equity=Decimal("100000.00"),
        )


@pytest.mark.parametrize("baseline", [Decimal("1E+1000000000"), Decimal("1E-1000000000")])
def test_hostile_out_of_bound_baseline_raises_exact_daily_loss_error_type(baseline):
    """A hostile-exponent anchor must be rejected as
    DailyLossGuardInputError -- never leak position_limits' own
    PositionLimitInputError across this module's boundary."""
    with pytest.raises(DailyLossGuardInputError) as excinfo:
        evaluate_daily_loss(
            snapshot=_snapshot(),
            risk_config=_risk_config(),
            daily_baseline_equity=baseline,
        )
    assert type(excinfo.value) is DailyLossGuardInputError
    assert isinstance(excinfo.value.__cause__, PositionLimitInputError)


# --- ambient Decimal context independence (Phase 7D remediation) ---
#
# evaluate_daily_loss's breach comparison must be exact and fully
# independent of the *caller's* ambient decimal.context -- these
# regressions directly reproduce the pre-fix defect: under a hostile
# low-precision, truncating context, `Decimal(100) - Decimal("3")` itself
# gets rounded (97 -> 90 at prec=1/ROUND_DOWN), silently turning a 3%
# daily-loss limit into an effective ~10% limit and missing a genuine 5%
# loss breach.


def test_breach_decision_matches_under_default_and_hostile_low_precision_contexts():
    result_default = evaluate_daily_loss(
        snapshot=_snapshot(account_equity=Decimal("95000.00")),
        risk_config=_risk_config(daily_loss_limit_pct=3.0),
        daily_baseline_equity=Decimal("100000.00"),
    )
    assert result_default.is_breached is True

    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = decimal.ROUND_DOWN
        result_hostile = evaluate_daily_loss(
            snapshot=_snapshot(account_equity=Decimal("95000.00")),
            risk_config=_risk_config(daily_loss_limit_pct=3.0),
            daily_baseline_equity=Decimal("100000.00"),
        )
    assert result_hostile.is_breached is True


def test_breach_decision_is_correct_with_every_decimal_trap_enabled():
    """Every trap enabled (Inexact, Rounded, Subnormal, etc.) must never
    raise a raw decimal.* exception out of evaluate_daily_loss for
    otherwise valid input -- the exact algebra performs no
    context-consulting operation that could trip a trap."""
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = decimal.ROUND_DOWN
        for trap in decimal.getcontext().traps:
            ctx.traps[trap] = True
        result = evaluate_daily_loss(
            snapshot=_snapshot(account_equity=Decimal("95000.00")),
            risk_config=_risk_config(daily_loss_limit_pct=3.0),
            daily_baseline_equity=Decimal("100000.00"),
        )
    assert result.is_breached is True


@pytest.mark.parametrize(
    "rounding",
    [
        decimal.ROUND_DOWN,
        decimal.ROUND_UP,
        decimal.ROUND_CEILING,
        decimal.ROUND_FLOOR,
        decimal.ROUND_HALF_EVEN,
        decimal.ROUND_HALF_UP,
        decimal.ROUND_05UP,
    ],
)
def test_breach_decision_is_identical_across_ambient_rounding_modes_at_low_precision(rounding):
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = rounding
        result = evaluate_daily_loss(
            snapshot=_snapshot(account_equity=Decimal("95000.00")),
            risk_config=_risk_config(daily_loss_limit_pct=3.0),
            daily_baseline_equity=Decimal("100000.00"),
        )
    assert result.is_breached is True


def test_fractional_limit_pct_exact_boundary_is_breached():
    """3.25% of 100000.00 is exactly 3250.00 -- equity exactly at that
    boundary must be breached, proving the fractional percentage is used
    exactly rather than rounded by any ambient context."""
    result = evaluate_daily_loss(
        snapshot=_snapshot(account_equity=Decimal("96750.00")),
        risk_config=_risk_config(daily_loss_limit_pct=3.25),
        daily_baseline_equity=Decimal("100000.00"),
    )
    assert result.is_breached is True


def test_fractional_limit_pct_one_cent_inside_boundary_is_not_breached():
    result = evaluate_daily_loss(
        snapshot=_snapshot(account_equity=Decimal("96750.01")),
        risk_config=_risk_config(daily_loss_limit_pct=3.25),
        daily_baseline_equity=Decimal("100000.00"),
    )
    assert result.is_breached is False


def test_result_is_frozen():
    result = evaluate_daily_loss(
        snapshot=_snapshot(),
        risk_config=_risk_config(),
        daily_baseline_equity=Decimal("100000.00"),
    )
    with pytest.raises(Exception):
        result.is_breached = True
