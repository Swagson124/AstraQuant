"""Phase 7D: pure high-water-mark drawdown circuit-breaker evaluator.

evaluate_drawdown/require_no_drawdown_breach decide only whether the
already broker-grounded ExposureLedgerSnapshot's account equity has
breached RiskConfig.max_drawdown_circuit_breaker_pct against a
caller-supplied high_water_mark_equity. Establishing/persisting that
high-water mark, daily loss, kill switch, sizing, and orchestration are
all out of scope.
"""

from __future__ import annotations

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


def test_equity_above_high_water_mark_is_not_breached():
    """A stale/lagging high_water_mark_equity below current equity must
    never be treated as a breach -- the exact cross-multiplied comparison
    naturally never flags a new equity high as a drawdown."""
    result = evaluate_drawdown(
        snapshot=_snapshot(account_equity=Decimal("110000.00")),
        risk_config=_risk_config(max_drawdown_circuit_breaker_pct=10.0),
        high_water_mark_equity=Decimal("100000.00"),
    )
    assert result.is_breached is False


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


def test_result_is_frozen():
    result = evaluate_drawdown(
        snapshot=_snapshot(),
        risk_config=_risk_config(),
        high_water_mark_equity=Decimal("100000.00"),
    )
    with pytest.raises(Exception):
        result.is_breached = True
