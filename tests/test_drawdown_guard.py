"""Phase 7D: pure high-water-mark drawdown circuit-breaker evaluator.

evaluate_drawdown/require_no_drawdown_breach decide only whether the
already broker-grounded ExposureLedgerSnapshot's account equity has
breached RiskConfig.max_drawdown_circuit_breaker_pct against a
caller-supplied high_water_mark_equity. Establishing/persisting that
high-water mark, daily loss, kill switch, sizing, and orchestration are
all out of scope.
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
from tradebot.risk.drawdown_guard import (
    DrawdownBreachError,
    DrawdownGuardInputError,
    DrawdownResult,
    evaluate_drawdown,
    require_no_drawdown_breach,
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


def test_equity_at_high_water_mark_is_not_breached():
    result = evaluate_drawdown(
        snapshot=_snapshot(account_equity=Decimal("100000.00")),
        risk_config=_risk_config(max_drawdown_circuit_breaker_pct=10.0),
        high_water_mark_equity=Decimal("100000.00"),
    )
    assert isinstance(result, DrawdownResult)
    assert result.is_breached is False
    assert result.blocks_new_entries is False
    assert result.requires_liquidation is False


def test_drawdown_strictly_under_limit_is_not_breached():
    result = evaluate_drawdown(
        snapshot=_snapshot(account_equity=Decimal("90001.00")),
        risk_config=_risk_config(max_drawdown_circuit_breaker_pct=10.0),
        high_water_mark_equity=Decimal("100000.00"),
    )
    assert result.is_breached is False


# --- breached ---


def test_exact_equality_at_limit_is_breached():
    result = evaluate_drawdown(
        snapshot=_snapshot(account_equity=Decimal("90000.00")),
        risk_config=_risk_config(max_drawdown_circuit_breaker_pct=10.0),
        high_water_mark_equity=Decimal("100000.00"),
    )
    assert result.is_breached is True
    assert result.blocks_new_entries is True
    assert result.requires_liquidation is True
    assert "90000.00" in result.detail
    assert "100000.00" in result.detail


def test_drawdown_beyond_limit_is_breached():
    result = evaluate_drawdown(
        snapshot=_snapshot(account_equity=Decimal("80000.00")),
        risk_config=_risk_config(max_drawdown_circuit_breaker_pct=10.0),
        high_water_mark_equity=Decimal("100000.00"),
    )
    assert result.is_breached is True


def test_negative_zero_limit_pct_breaches_on_any_drawdown():
    """A ``max_drawdown_circuit_breaker_pct`` of Python float ``-0.0`` is a
    mathematically valid 0% limit -- ``PercentagePolicyField``'s ``ge=0``
    check accepts it because ``-0.0 == 0.0`` -- but ``Decimal(str(-0.0))``
    is the signed ``Decimal('-0.0')``. Before the fix this leaked a raw,
    uncaught ``ValueError`` out of ``_exact_product`` instead of either a
    correct breach decision or a ``DrawdownGuardInputError``."""
    result = evaluate_drawdown(
        snapshot=_snapshot(account_equity=Decimal("99999.99")),
        risk_config=_risk_config(max_drawdown_circuit_breaker_pct=-0.0),
        high_water_mark_equity=Decimal("100000.00"),
    )
    assert result.is_breached is True


def test_equity_above_high_water_mark_is_rejected_as_stale():
    """A high_water_mark_equity strictly below current equity is
    definitionally stale -- a true high-water mark can never trail the
    account's current equity -- so it must be rejected fail-closed rather
    than silently interpreted as "not breached", which would let a caller
    who never advanced its anchor past a new equity high later evaluate a
    real drawdown against that stale, too-low anchor."""
    with pytest.raises(DrawdownGuardInputError, match="stale"):
        evaluate_drawdown(
            snapshot=_snapshot(account_equity=Decimal("110000.00")),
            risk_config=_risk_config(max_drawdown_circuit_breaker_pct=10.0),
            high_water_mark_equity=Decimal("100000.00"),
        )


def test_new_high_then_later_drawdown_is_correctly_detected():
    """End-to-end safety regression for the stale-anchor rejection above:
    once the caller atomically advances the anchor to a new equity high
    (rather than being allowed to silently evaluate against the old, stale
    anchor), a later real drawdown measured from that true high-water mark
    is correctly flagged -- proving the guard can never be left evaluating
    against an anchor that understates the true peak."""
    with pytest.raises(DrawdownGuardInputError, match="stale"):
        evaluate_drawdown(
            snapshot=_snapshot(account_equity=Decimal("110000.00")),
            risk_config=_risk_config(max_drawdown_circuit_breaker_pct=10.0),
            high_water_mark_equity=Decimal("100000.00"),
        )

    result_at_new_high = evaluate_drawdown(
        snapshot=_snapshot(account_equity=Decimal("110000.00")),
        risk_config=_risk_config(max_drawdown_circuit_breaker_pct=10.0),
        high_water_mark_equity=Decimal("110000.00"),
    )
    assert result_at_new_high.is_breached is False

    result_after_drawdown = evaluate_drawdown(
        snapshot=_snapshot(account_equity=Decimal("95000.00")),
        risk_config=_risk_config(max_drawdown_circuit_breaker_pct=10.0),
        high_water_mark_equity=Decimal("110000.00"),
    )
    assert result_after_drawdown.is_breached is True
    assert result_after_drawdown.blocks_new_entries is True
    assert result_after_drawdown.requires_liquidation is True


# --- require_no_drawdown_breach ---


def test_require_raises_drawdown_breach_error_on_breach():
    with pytest.raises(DrawdownBreachError) as excinfo:
        require_no_drawdown_breach(
            snapshot=_snapshot(account_equity=Decimal("80000.00")),
            risk_config=_risk_config(max_drawdown_circuit_breaker_pct=10.0),
            high_water_mark_equity=Decimal("100000.00"),
        )
    assert excinfo.value.result.is_breached is True


def test_require_returns_result_when_not_breached():
    result = require_no_drawdown_breach(
        snapshot=_snapshot(account_equity=Decimal("100000.00")),
        risk_config=_risk_config(max_drawdown_circuit_breaker_pct=10.0),
        high_water_mark_equity=Decimal("100000.00"),
    )
    assert result.is_breached is False


# --- input rejection ---


def test_non_usd_account_currency_is_rejected():
    with pytest.raises(DrawdownGuardInputError):
        evaluate_drawdown(
            snapshot=_snapshot(account_currency="EUR"),
            risk_config=_risk_config(),
            high_water_mark_equity=Decimal("100000.00"),
        )


@pytest.mark.parametrize(
    "high_water_mark", [Decimal("0"), Decimal("-1"), Decimal("NaN"), 100000.0, "100000"]
)
def test_invalid_high_water_mark_equity_is_rejected(high_water_mark):
    with pytest.raises(DrawdownGuardInputError):
        evaluate_drawdown(
            snapshot=_snapshot(),
            risk_config=_risk_config(),
            high_water_mark_equity=high_water_mark,
        )


def test_hostile_bypassed_snapshot_is_rejected():
    snapshot = _snapshot()
    bypassed = snapshot.model_copy(update={"account_currency": "USD"})
    object.__setattr__(bypassed, "extra_field", "smuggled")
    with pytest.raises(DrawdownGuardInputError):
        evaluate_drawdown(
            snapshot=bypassed,
            risk_config=_risk_config(),
            high_water_mark_equity=Decimal("100000.00"),
        )


def test_hostile_bypassed_risk_config_is_rejected():
    config = _risk_config()
    bypassed = config.model_copy(update={"max_drawdown_circuit_breaker_pct": 10.0})
    object.__setattr__(bypassed, "extra_field", "smuggled")
    with pytest.raises(DrawdownGuardInputError):
        evaluate_drawdown(
            snapshot=_snapshot(),
            risk_config=bypassed,
            high_water_mark_equity=Decimal("100000.00"),
        )


@pytest.mark.parametrize("high_water_mark", [Decimal("1E+1000000000"), Decimal("1E-1000000000")])
def test_hostile_out_of_bound_high_water_mark_raises_exact_drawdown_error_type(high_water_mark):
    """A hostile-exponent anchor must be rejected as
    DrawdownGuardInputError -- never leak position_limits' own
    PositionLimitInputError across this module's boundary."""
    with pytest.raises(DrawdownGuardInputError) as excinfo:
        evaluate_drawdown(
            snapshot=_snapshot(),
            risk_config=_risk_config(),
            high_water_mark_equity=high_water_mark,
        )
    assert type(excinfo.value) is DrawdownGuardInputError
    assert isinstance(excinfo.value.__cause__, PositionLimitInputError)


# --- ambient Decimal context independence (Phase 7D remediation) ---
#
# evaluate_drawdown's breach comparison must be exact and fully
# independent of the *caller's* ambient decimal.context -- these
# regressions directly reproduce the pre-fix defect: under a hostile
# low-precision, truncating context, `Decimal(100) - Decimal("3")` itself
# gets rounded (97 -> 90 at prec=1/ROUND_DOWN), silently turning a 3%
# drawdown limit into an effective ~10% limit and missing a genuine
# breach.


def test_breach_decision_matches_under_default_and_hostile_low_precision_contexts():
    result_default = evaluate_drawdown(
        snapshot=_snapshot(account_equity=Decimal("95000.00")),
        risk_config=_risk_config(max_drawdown_circuit_breaker_pct=3.0),
        high_water_mark_equity=Decimal("100000.00"),
    )
    assert result_default.is_breached is True

    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = decimal.ROUND_DOWN
        result_hostile = evaluate_drawdown(
            snapshot=_snapshot(account_equity=Decimal("95000.00")),
            risk_config=_risk_config(max_drawdown_circuit_breaker_pct=3.0),
            high_water_mark_equity=Decimal("100000.00"),
        )
    assert result_hostile.is_breached is True


def test_breach_decision_is_correct_with_every_decimal_trap_enabled():
    """Every trap enabled (Inexact, Rounded, Subnormal, etc.) must never
    raise a raw decimal.* exception out of evaluate_drawdown for otherwise
    valid input -- the exact algebra performs no context-consulting
    operation that could trip a trap."""
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = decimal.ROUND_DOWN
        for trap in decimal.getcontext().traps:
            ctx.traps[trap] = True
        result = evaluate_drawdown(
            snapshot=_snapshot(account_equity=Decimal("95000.00")),
            risk_config=_risk_config(max_drawdown_circuit_breaker_pct=3.0),
            high_water_mark_equity=Decimal("100000.00"),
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
        result = evaluate_drawdown(
            snapshot=_snapshot(account_equity=Decimal("95000.00")),
            risk_config=_risk_config(max_drawdown_circuit_breaker_pct=3.0),
            high_water_mark_equity=Decimal("100000.00"),
        )
    assert result.is_breached is True


def test_fractional_limit_pct_exact_boundary_is_breached():
    """3.25% of 100000.00 is exactly 3250.00 -- equity exactly at that
    boundary must be breached, proving the fractional percentage is used
    exactly rather than rounded by any ambient context."""
    result = evaluate_drawdown(
        snapshot=_snapshot(account_equity=Decimal("96750.00")),
        risk_config=_risk_config(max_drawdown_circuit_breaker_pct=3.25),
        high_water_mark_equity=Decimal("100000.00"),
    )
    assert result.is_breached is True


def test_fractional_limit_pct_one_cent_inside_boundary_is_not_breached():
    result = evaluate_drawdown(
        snapshot=_snapshot(account_equity=Decimal("96750.01")),
        risk_config=_risk_config(max_drawdown_circuit_breaker_pct=3.25),
        high_water_mark_equity=Decimal("100000.00"),
    )
    assert result.is_breached is False


def test_result_is_frozen():
    result = evaluate_drawdown(
        snapshot=_snapshot(),
        risk_config=_risk_config(),
        high_water_mark_equity=Decimal("100000.00"),
    )
    with pytest.raises(Exception):
        result.is_breached = True
