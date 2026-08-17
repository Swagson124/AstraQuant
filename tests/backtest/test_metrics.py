"""Tests for tradebot.backtest.metrics: deterministic Phase 8 performance
metrics computed over an existing, already-validated BacktestResult.

Covers the full Phase 8 design metric set (equity curve, drawdown, Sharpe/
Sortino, profit factor, win/loss rates, averages/medians, expectancy,
payoff ratio, largest win/loss, streaks, trade count, exposure time,
turnover, per-strategy/per-symbol breakdowns, stable strategy-comparison
ordering) plus the hostile cases this packet names explicitly: empty/
no-trade, zero denominators, irregular time spacing, open inventory,
negative equity, no risk-free proxy, zero variance, and non-finite/
malformed inputs. Undefined ratios must be None plus a stable reason,
never NaN/Infinity (see tradebot.backtest.metrics.RatioResult).
"""

from __future__ import annotations

import decimal
import math
import statistics
import subprocess
import sys
import textwrap
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.metrics import (
    ControlActivationRecord,
    DrawdownMetrics,
    MetricsResult,
    RatioResult,
    StrategyBreakdown,
    StrategyComparison,
    StrategyComparisonEntry,
    SymbolBreakdown,
    TradeMetrics,
    compare_strategies,
    compute_metrics,
)
from tradebot.backtest.models import BacktestResult, EquityPoint, RoundTripTrade
from tradebot.core.models import OrderSide

NOW = datetime(2026, 6, 15, 14, 30, tzinfo=UTC)
STRATEGY_A = "spy_mean_reversion"
STRATEGY_B = "qqq_breakout"


def _config(**overrides) -> BacktestConfig:
    defaults = dict(starting_cash=Decimal("100000"))
    defaults.update(overrides)
    return BacktestConfig(**defaults)


def _equity_point(at: datetime, cash, equity) -> EquityPoint:
    return EquityPoint(at=at, cash=Decimal(str(cash)), equity=Decimal(str(equity)))


def _round_trip(**overrides) -> RoundTripTrade:
    defaults = dict(
        strategy_id=STRATEGY_A,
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
    round_trip_trades: tuple[RoundTripTrade, ...] = (),
    control_activations: tuple[ControlActivationRecord, ...] = (),
) -> BacktestResult:
    return BacktestResult(
        config=config or _config(),
        equity_curve=equity_curve,
        execution_results=(),
        round_trip_trades=round_trip_trades,
        control_activations=control_activations,
    )


def _control_activation(**overrides) -> ControlActivationRecord:
    defaults = dict(
        control_epoch_id="epoch-1",
        control_type="daily_loss_breach",
        activated_at=NOW,
        deactivated_at=None,
    )
    defaults.update(overrides)
    return ControlActivationRecord(**defaults)


# ---------------------------------------------------------------------------
# RatioResult
# ---------------------------------------------------------------------------


class TestRatioResult:
    def test_defined_holds_a_finite_value(self) -> None:
        ratio = RatioResult.defined(1.5)
        assert ratio.value == 1.5
        assert ratio.undefined_reason is None

    def test_undefined_holds_a_reason(self) -> None:
        ratio = RatioResult.undefined("no losing trades")
        assert ratio.value is None
        assert ratio.undefined_reason == "no losing trades"

    def test_rejects_both_value_and_reason(self) -> None:
        with pytest.raises(ValidationError):
            RatioResult(value=1.0, undefined_reason="no trades")

    def test_rejects_neither_value_nor_reason(self) -> None:
        with pytest.raises(ValidationError):
            RatioResult()

    def test_rejects_nan_value(self) -> None:
        with pytest.raises(ValidationError):
            RatioResult(value=math.nan)

    def test_rejects_infinite_value(self) -> None:
        with pytest.raises(ValidationError):
            RatioResult(value=math.inf)

    def test_rejects_empty_reason(self) -> None:
        with pytest.raises(ValidationError):
            RatioResult(undefined_reason="   ")

    def test_is_frozen(self) -> None:
        ratio = RatioResult.defined(1.0)
        with pytest.raises(ValidationError):
            ratio.value = 2.0  # type: ignore[misc]

    def test_rejects_unknown_field(self) -> None:
        with pytest.raises(ValidationError):
            RatioResult(value=1.0, bogus=True)  # type: ignore[call-arg]


# ---------------------------------------------------------------------------
# Empty / no-trade backtest
# ---------------------------------------------------------------------------


class TestEmptyBacktest:
    def test_no_equity_no_trades_does_not_raise(self) -> None:
        result = compute_metrics(_result())
        assert result.trades.trade_count == 0
        assert result.by_strategy == ()
        assert result.by_symbol == ()

    def test_empty_equity_curve_uses_starting_cash_for_both_endpoints(self) -> None:
        result = compute_metrics(_result(config=_config(starting_cash=Decimal("50000"))))
        assert result.equity.starting_equity == pytest.approx(50000.0)
        assert result.equity.ending_equity == pytest.approx(50000.0)
        assert result.equity.net_profit == pytest.approx(0.0)

    def test_empty_equity_curve_leaves_return_undefined_not_zero(self) -> None:
        result = compute_metrics(_result())
        assert result.equity.total_return.value is None
        assert result.equity.total_return.undefined_reason
        assert result.equity.annualized_return.value is None
        assert result.equity.sharpe_ratio.value is None
        assert result.equity.sortino_ratio.value is None
        assert result.equity.turnover.value is None

    def test_empty_equity_curve_drawdown_is_zero_and_undefined_percent(self) -> None:
        result = compute_metrics(_result())
        assert result.equity.max_drawdown.amount == 0.0
        assert result.equity.max_drawdown.percent.value is None
        assert result.equity.max_drawdown.peak_at is None
        assert result.equity.max_drawdown.trough_at is None
        assert result.equity.max_drawdown.recovery_at is None

    def test_no_trades_leaves_every_trade_ratio_undefined(self) -> None:
        result = compute_metrics(_result())
        trades = result.trades
        assert trades.profit_factor.value is None
        assert trades.win_rate.value is None
        assert trades.loss_rate.value is None
        assert trades.average_win.value is None
        assert trades.average_loss.value is None
        assert trades.median_win.value is None
        assert trades.median_loss.value is None
        assert trades.expectancy.value is None
        assert trades.payoff_ratio.value is None
        assert trades.largest_win.value is None
        assert trades.largest_loss.value is None
        assert trades.win_streak == 0
        assert trades.loss_streak == 0
        assert trades.net_profit == pytest.approx(0.0)

    def test_single_equity_point_has_no_measurable_drawdown_or_return(self) -> None:
        curve = (_equity_point(NOW, 100000, 100000),)
        result = compute_metrics(_result(equity_curve=curve))
        # No decline was ever observed -- a genuine, well-defined 0%
        # drawdown, not "unknown" (see tradebot.backtest.metrics._max_drawdown).
        assert result.equity.max_drawdown.amount == 0.0
        assert result.equity.max_drawdown.percent.value == pytest.approx(0.0)
        assert result.equity.annualized_return.value is None
        assert result.equity.exposure_time.value is None


# ---------------------------------------------------------------------------
# Net-of-cost trade metrics
# ---------------------------------------------------------------------------


class TestTradeMetrics:
    def test_profit_factor_is_gross_win_over_gross_loss(self) -> None:
        trades = (
            _round_trip(realized_pnl=Decimal("100"), exit_time=NOW + timedelta(hours=1)),
            _round_trip(realized_pnl=Decimal("-50"), exit_time=NOW + timedelta(hours=2)),
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        assert result.trades.profit_factor.value == pytest.approx(2.0)

    def test_win_and_loss_rate_partition_trade_count(self) -> None:
        trades = (
            _round_trip(realized_pnl=Decimal("100"), exit_time=NOW + timedelta(hours=1)),
            _round_trip(realized_pnl=Decimal("-50"), exit_time=NOW + timedelta(hours=2)),
            _round_trip(realized_pnl=Decimal("0"), exit_time=NOW + timedelta(hours=3)),
            _round_trip(realized_pnl=Decimal("25"), exit_time=NOW + timedelta(hours=4)),
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        assert result.trades.trade_count == 4
        assert result.trades.win_rate.value == pytest.approx(2 / 4)
        assert result.trades.loss_rate.value == pytest.approx(1 / 4)

    def test_average_and_median_win_loss(self) -> None:
        trades = (
            _round_trip(realized_pnl=Decimal("100"), exit_time=NOW + timedelta(hours=1)),
            _round_trip(realized_pnl=Decimal("200"), exit_time=NOW + timedelta(hours=2)),
            _round_trip(realized_pnl=Decimal("-10"), exit_time=NOW + timedelta(hours=3)),
            _round_trip(realized_pnl=Decimal("-30"), exit_time=NOW + timedelta(hours=4)),
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        assert result.trades.average_win.value == pytest.approx(150.0)
        assert result.trades.median_win.value == pytest.approx(150.0)
        assert result.trades.average_loss.value == pytest.approx(-20.0)
        assert result.trades.median_loss.value == pytest.approx(-20.0)

    def test_expectancy_is_mean_pnl_across_all_trades(self) -> None:
        trades = (
            _round_trip(realized_pnl=Decimal("100"), exit_time=NOW + timedelta(hours=1)),
            _round_trip(realized_pnl=Decimal("-50"), exit_time=NOW + timedelta(hours=2)),
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        assert result.trades.expectancy.value == pytest.approx(25.0)

    def test_payoff_ratio_is_average_win_over_absolute_average_loss(self) -> None:
        trades = (
            _round_trip(realized_pnl=Decimal("100"), exit_time=NOW + timedelta(hours=1)),
            _round_trip(realized_pnl=Decimal("-25"), exit_time=NOW + timedelta(hours=2)),
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        assert result.trades.payoff_ratio.value == pytest.approx(4.0)

    def test_largest_win_and_loss(self) -> None:
        trades = (
            _round_trip(realized_pnl=Decimal("100"), exit_time=NOW + timedelta(hours=1)),
            _round_trip(realized_pnl=Decimal("250"), exit_time=NOW + timedelta(hours=2)),
            _round_trip(realized_pnl=Decimal("-10"), exit_time=NOW + timedelta(hours=3)),
            _round_trip(realized_pnl=Decimal("-99"), exit_time=NOW + timedelta(hours=4)),
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        assert result.trades.largest_win.value == pytest.approx(250.0)
        assert result.trades.largest_loss.value == pytest.approx(-99.0)

    def test_net_profit_is_exact_sum_of_realized_pnl(self) -> None:
        trades = (
            _round_trip(realized_pnl=Decimal("100.12345678"), exit_time=NOW + timedelta(hours=1)),
            _round_trip(realized_pnl=Decimal("-30.87654321"), exit_time=NOW + timedelta(hours=2)),
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        assert result.trades.net_profit == pytest.approx(69.24691357)

    def test_win_and_loss_streaks_track_longest_run(self) -> None:
        trades = tuple(
            _round_trip(realized_pnl=Decimal(str(pnl)), exit_time=NOW + timedelta(hours=i))
            for i, pnl in enumerate([10, 10, -5, 10, 10, 10, -5, -5], start=1)
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        assert result.trades.win_streak == 3
        assert result.trades.loss_streak == 2

    def test_breakeven_trade_breaks_both_streaks(self) -> None:
        trades = tuple(
            _round_trip(realized_pnl=Decimal(str(pnl)), exit_time=NOW + timedelta(hours=i))
            for i, pnl in enumerate([10, 10, 0, -5, -5], start=1)
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        assert result.trades.win_streak == 2
        assert result.trades.loss_streak == 2


# ---------------------------------------------------------------------------
# Zero denominators
# ---------------------------------------------------------------------------


class TestZeroDenominators:
    def test_profit_factor_undefined_with_no_losing_trades(self) -> None:
        trades = (_round_trip(realized_pnl=Decimal("100")),)
        result = compute_metrics(_result(round_trip_trades=trades))
        assert result.trades.profit_factor.value is None
        assert result.trades.profit_factor.undefined_reason

    def test_payoff_ratio_undefined_with_no_losing_trades(self) -> None:
        trades = (_round_trip(realized_pnl=Decimal("100")),)
        result = compute_metrics(_result(round_trip_trades=trades))
        assert result.trades.payoff_ratio.value is None

    def test_payoff_ratio_undefined_with_no_winning_trades(self) -> None:
        trades = (_round_trip(realized_pnl=Decimal("-100")),)
        result = compute_metrics(_result(round_trip_trades=trades))
        assert result.trades.payoff_ratio.value is None

    def test_total_return_undefined_when_starting_equity_not_positive(self) -> None:
        curve = (
            _equity_point(NOW, 0, 0),
            _equity_point(NOW + timedelta(days=1), 100, 100),
        )
        result = compute_metrics(_result(equity_curve=curve))
        assert result.equity.total_return.value is None
        assert result.equity.total_return.undefined_reason


# ---------------------------------------------------------------------------
# All trades are losses (Task 7 plan bullet: "all losses" as its own
# distinct edge case, symmetric to the all-wins/no-losses cases above but
# exercised with more than one losing trade).
# ---------------------------------------------------------------------------


class TestAllTradesAreLosses:
    def test_win_metrics_undefined_loss_metrics_defined_profit_factor_zero(self) -> None:
        trades = (
            _round_trip(realized_pnl=Decimal("-10"), exit_time=NOW + timedelta(hours=1)),
            _round_trip(realized_pnl=Decimal("-30"), exit_time=NOW + timedelta(hours=2)),
            _round_trip(realized_pnl=Decimal("-20"), exit_time=NOW + timedelta(hours=3)),
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        trade_metrics = result.trades
        # gross_win == 0 with real losses present: profit_factor is a
        # genuine, well-defined 0.0 (0 / 60), never "undefined" merely for
        # lack of a win.
        assert trade_metrics.profit_factor.value == pytest.approx(0.0)
        assert trade_metrics.win_rate.value == pytest.approx(0.0)
        assert trade_metrics.loss_rate.value == pytest.approx(1.0)
        assert trade_metrics.average_win.value is None
        assert trade_metrics.average_win.undefined_reason
        assert trade_metrics.median_win.value is None
        assert trade_metrics.largest_win.value is None
        assert trade_metrics.payoff_ratio.value is None
        assert trade_metrics.average_loss.value == pytest.approx(-20.0)
        assert trade_metrics.median_loss.value == pytest.approx(-20.0)
        assert trade_metrics.largest_loss.value == pytest.approx(-30.0)
        assert trade_metrics.net_profit == pytest.approx(-60.0)
        assert trade_metrics.expectancy.value == pytest.approx(-20.0)
        assert trade_metrics.win_streak == 0
        assert trade_metrics.loss_streak == 3
        assert trade_metrics.trade_count == 3


# ---------------------------------------------------------------------------
# Zero variance (Sharpe / Sortino)
# ---------------------------------------------------------------------------


class TestZeroVariance:
    def test_sharpe_undefined_for_flat_equity_curve(self) -> None:
        curve = tuple(_equity_point(NOW + timedelta(days=i), 100000, 100000) for i in range(5))
        result = compute_metrics(_result(equity_curve=curve))
        assert result.equity.sharpe_ratio.value is None
        assert "variance" in result.equity.sharpe_ratio.undefined_reason

    def test_sortino_undefined_with_no_downside_returns(self) -> None:
        curve = tuple(_equity_point(NOW + timedelta(days=i), 100000, 100000) for i in range(5))
        result = compute_metrics(_result(equity_curve=curve))
        assert result.equity.sortino_ratio.value is None

    def test_sharpe_defined_for_varying_equity_curve(self) -> None:
        values = [100000, 101000, 100500, 102000, 103000]
        curve = tuple(_equity_point(NOW + timedelta(days=i), v, v) for i, v in enumerate(values))
        result = compute_metrics(_result(equity_curve=curve))
        assert result.equity.sharpe_ratio.value is not None
        assert math.isfinite(result.equity.sharpe_ratio.value)

    def test_sortino_defined_when_a_downside_period_exists(self) -> None:
        values = [100000, 101000, 99000, 102000, 103000]
        curve = tuple(_equity_point(NOW + timedelta(days=i), v, v) for i, v in enumerate(values))
        result = compute_metrics(_result(equity_curve=curve))
        assert result.equity.sortino_ratio.value is not None
        assert math.isfinite(result.equity.sortino_ratio.value)

    def test_sharpe_undefined_with_fewer_than_two_periods(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(days=1), 101000, 101000),
        )
        result = compute_metrics(_result(equity_curve=curve))
        assert result.equity.sharpe_ratio.value is None

    def test_no_risk_free_rate_field_exists_on_config(self) -> None:
        # SPEC/design name no risk-free proxy: Sharpe/Sortino compute excess
        # return over zero, not over a configured risk-free rate.
        assert not hasattr(_config(), "risk_free_rate")


# ---------------------------------------------------------------------------
# Irregular time spacing
# ---------------------------------------------------------------------------


class TestIrregularTimeSpacing:
    def test_sharpe_and_sortino_compute_over_unevenly_spaced_points(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(days=1), 101000, 101000),
            _equity_point(NOW + timedelta(days=10), 99000, 99000),
            _equity_point(NOW + timedelta(days=11), 103000, 103000),
        )
        result = compute_metrics(_result(equity_curve=curve))
        assert math.isfinite(result.equity.sharpe_ratio.value)
        assert math.isfinite(result.equity.sortino_ratio.value)

    def test_max_drawdown_uses_real_elapsed_time_regardless_of_spacing(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(minutes=1), 90000, 90000),
            _equity_point(NOW + timedelta(days=30), 120000, 120000),
        )
        result = compute_metrics(_result(equity_curve=curve))
        assert result.equity.max_drawdown.peak_at == NOW
        assert result.equity.max_drawdown.trough_at == NOW + timedelta(minutes=1)
        assert result.equity.max_drawdown.recovery_at == NOW + timedelta(days=30)


# ---------------------------------------------------------------------------
# Effective annualization derived from actual equity-point spacing (see
# module docstring: Sharpe/Sortino must not blindly apply
# config.annualization_factor to a curve appended once per processed bar).
# ---------------------------------------------------------------------------


class TestEffectiveAnnualizationFromSpacing:
    def test_identical_returns_scale_differently_at_daily_vs_15_minute_spacing(self) -> None:
        values = [100000, 101000, 99000, 103000, 102000]
        daily = tuple(_equity_point(NOW + timedelta(days=i), v, v) for i, v in enumerate(values))
        fifteen_min = tuple(
            _equity_point(NOW + timedelta(minutes=15 * i), v, v) for i, v in enumerate(values)
        )
        daily_result = compute_metrics(_result(equity_curve=daily))
        fine_result = compute_metrics(_result(equity_curve=fifteen_min))
        # Same return sequence, but 15-minute spacing implies 96x more
        # periods per year than daily spacing (86400s / 900s = 96).
        assert daily_result.equity.sharpe_ratio.value != pytest.approx(
            fine_result.equity.sharpe_ratio.value
        )
        assert fine_result.equity.sharpe_ratio.value == pytest.approx(
            daily_result.equity.sharpe_ratio.value * math.sqrt(96.0)
        )
        assert fine_result.equity.sortino_ratio.value == pytest.approx(
            daily_result.equity.sortino_ratio.value * math.sqrt(96.0)
        )

    def test_irregular_spacing_uses_median_gap_deterministically(self) -> None:
        values = [100000, 101000, 99000, 104000]
        curve = (
            _equity_point(NOW, values[0], values[0]),
            _equity_point(NOW + timedelta(days=1), values[1], values[1]),
            _equity_point(NOW + timedelta(days=4), values[2], values[2]),
            _equity_point(NOW + timedelta(days=11), values[3], values[3]),
        )
        result = compute_metrics(_result(equity_curve=curve))

        returns = [
            (values[1] - values[0]) / values[0],
            (values[2] - values[1]) / values[1],
            (values[3] - values[2]) / values[2],
        ]
        gaps_seconds = [86400.0, 259200.0, 604800.0]
        median_gap_seconds = statistics.median(gaps_seconds)
        expected_factor = (365.0 * 86400.0) / median_gap_seconds
        expected_sharpe = (statistics.fmean(returns) / statistics.stdev(returns)) * math.sqrt(
            expected_factor
        )
        assert result.equity.sharpe_ratio.value == pytest.approx(expected_sharpe)

        # Deterministic: recomputing from the same input is stable.
        again = compute_metrics(_result(equity_curve=curve))
        assert again.equity.sharpe_ratio.value == result.equity.sharpe_ratio.value

    def test_zero_spacing_fails_closed_with_stable_reason(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW, 101000, 101000),
            _equity_point(NOW, 99000, 99000),
        )
        result = compute_metrics(_result(equity_curve=curve))
        assert result.equity.sharpe_ratio.value is None
        assert result.equity.sharpe_ratio.undefined_reason
        assert result.equity.sortino_ratio.value is None
        assert result.equity.sortino_ratio.undefined_reason

    def test_non_increasing_spacing_reason_is_stable_across_calls(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW, 101000, 101000),
            _equity_point(NOW, 99000, 99000),
        )
        first = compute_metrics(_result(equity_curve=curve))
        second = compute_metrics(_result(equity_curve=curve))
        assert (
            first.equity.sharpe_ratio.undefined_reason
            == second.equity.sharpe_ratio.undefined_reason
        )
        assert (
            first.equity.sortino_ratio.undefined_reason
            == second.equity.sortino_ratio.undefined_reason
        )

    def test_no_nan_or_inf_under_extreme_high_frequency_spacing(self) -> None:
        # Minute-level spacing (not second-level): keeps elapsed_days large
        # enough that the pre-existing, out-of-scope _annualized_return
        # power computation does not itself overflow, while still driving
        # the effective annualization factor for Sharpe/Sortino very high
        # (31536000 / 60 = 525600).
        values = [100000, 100100, 99950, 100200, 100050]
        curve = tuple(_equity_point(NOW + timedelta(minutes=i), v, v) for i, v in enumerate(values))
        result = compute_metrics(_result(equity_curve=curve))
        assert math.isfinite(result.equity.sharpe_ratio.value)
        assert math.isfinite(result.equity.sortino_ratio.value)


# ---------------------------------------------------------------------------
# Open inventory (never realized)
# ---------------------------------------------------------------------------


class TestOpenInventory:
    def test_unrealized_gain_appears_in_equity_net_profit_not_trade_metrics(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(days=1), 95000, 105000),
        )
        result = compute_metrics(_result(equity_curve=curve))
        assert result.equity.net_profit == pytest.approx(5000.0)
        assert result.trades.trade_count == 0
        assert result.by_strategy == ()
        assert result.by_symbol == ()


# ---------------------------------------------------------------------------
# Negative equity
# ---------------------------------------------------------------------------


class TestNegativeEquity:
    def test_drawdown_percent_undefined_when_peak_is_not_positive(self) -> None:
        curve = (
            _equity_point(NOW, -100, -100),
            _equity_point(NOW + timedelta(days=1), -500, -500),
        )
        result = compute_metrics(_result(equity_curve=curve))
        assert result.equity.max_drawdown.amount == pytest.approx(400.0)
        assert result.equity.max_drawdown.percent.value is None
        assert result.equity.max_drawdown.percent.undefined_reason

    def test_negative_equity_does_not_raise(self) -> None:
        curve = (
            _equity_point(NOW, 1000, 1000),
            _equity_point(NOW + timedelta(days=1), -50, -50),
        )
        result = compute_metrics(_result(equity_curve=curve))
        assert math.isfinite(result.equity.ending_equity)
        assert result.equity.total_return.value is not None


# ---------------------------------------------------------------------------
# Hand-calculated defined-value equity metrics: total/annualized return,
# exposure, turnover (Task 7 plan bullet: "hand-calculated tests for
# total/annualized return ... exposure; turnover" -- distinct from the
# undefined-reason edge cases exercised elsewhere in this file).
# ---------------------------------------------------------------------------


class TestHandCalculatedEquityMetrics:
    def test_total_return_is_ending_minus_starting_over_starting(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(days=1), 100000, 110000),
        )
        result = compute_metrics(_result(equity_curve=curve))
        # (110000 - 100000) / 100000 = 0.10
        assert result.equity.total_return.value == pytest.approx(0.10)

    def test_annualized_return_over_exactly_one_year_equals_total_return(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(days=365), 100000, 110000),
        )
        result = compute_metrics(_result(equity_curve=curve))
        # elapsed_days == 365 -> exponent 365/365 == 1, so annualized return
        # collapses to the total return exactly: (1.10)**1 - 1 = 0.10.
        assert result.equity.annualized_return.value == pytest.approx(0.10)

    def test_annualized_return_compounds_over_a_non_annual_period(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(days=730), 100000, 121000),
        )
        result = compute_metrics(_result(equity_curve=curve))
        # total_return = (121000 - 100000) / 100000 = 0.21; elapsed_days=730
        # (2 years) -> exponent 365/730 = 0.5, so annualized =
        # (1.21 ** 0.5) - 1 = sqrt(1.21) - 1 = 1.1 - 1 = 0.10 exactly, since
        # 1.1 * 1.1 = 1.21.
        assert result.equity.annualized_return.value == pytest.approx(0.10)

    def test_exposure_time_is_covered_seconds_over_total_elapsed_seconds(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(hours=10), 100000, 100000),
        )
        trades = (
            _round_trip(
                entry_time=NOW + timedelta(hours=1),
                exit_time=NOW + timedelta(hours=3),
            ),
        )
        result = compute_metrics(_result(equity_curve=curve, round_trip_trades=trades))
        # Covered interval [+1h, +3h] = 2h out of a 10h total window: 0.2.
        assert result.equity.exposure_time.value == pytest.approx(2.0 / 10.0)

    def test_exposure_time_merges_overlapping_trade_intervals(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(hours=10), 100000, 100000),
        )
        trades = (
            _round_trip(
                strategy_id=STRATEGY_A,
                symbol="SPY",
                entry_time=NOW + timedelta(hours=1),
                exit_time=NOW + timedelta(hours=4),
            ),
            _round_trip(
                strategy_id=STRATEGY_B,
                symbol="QQQ",
                entry_time=NOW + timedelta(hours=3),
                exit_time=NOW + timedelta(hours=6),
            ),
        )
        result = compute_metrics(_result(equity_curve=curve, round_trip_trades=trades))
        # [+1h,+4h] union [+3h,+6h] = [+1h,+6h] = 5h covered out of 10h,
        # never double-counted for the [+3h,+4h] overlap: 0.5.
        assert result.equity.exposure_time.value == pytest.approx(5.0 / 10.0)

    def test_turnover_is_total_round_trip_notional_over_average_equity(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(hours=10), 100000, 100000),
        )
        trades = (_round_trip(quantity=10.0, entry_price=100.0, exit_price=110.0),)
        result = compute_metrics(_result(equity_curve=curve, round_trip_trades=trades))
        # entry notional 10*100=1000, exit notional 10*110=1100, total 2100;
        # average equity over the flat curve is 100000: 2100 / 100000 = 0.021.
        assert result.equity.turnover.value == pytest.approx(2100.0 / 100000.0)

    def test_turnover_sums_every_round_trip_and_averages_a_moving_curve(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(hours=10), 100000, 120000),
        )
        trades = (
            _round_trip(quantity=10.0, entry_price=100.0, exit_price=110.0),
            _round_trip(
                strategy_id=STRATEGY_B,
                symbol="QQQ",
                quantity=5.0,
                entry_price=200.0,
                exit_price=190.0,
                entry_time=NOW + timedelta(hours=2),
                exit_time=NOW + timedelta(hours=3),
            ),
        )
        result = compute_metrics(_result(equity_curve=curve, round_trip_trades=trades))
        # Trade 1 notional: 10*100 + 10*110 = 2100. Trade 2 notional:
        # 5*200 + 5*190 = 1950. Total = 4050. Average equity over the two
        # curve points (100000, 120000) = 110000. 4050 / 110000.
        assert result.equity.turnover.value == pytest.approx(4050.0 / 110000.0)


# ---------------------------------------------------------------------------
# Max drawdown mechanics
# ---------------------------------------------------------------------------


class TestMaxDrawdown:
    def test_amount_percent_peak_trough_recovery(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(days=1), 110000, 110000),
            _equity_point(NOW + timedelta(days=2), 95000, 95000),
            _equity_point(NOW + timedelta(days=3), 105000, 105000),
            _equity_point(NOW + timedelta(days=4), 111000, 111000),
        )
        result = compute_metrics(_result(equity_curve=curve))
        dd = result.equity.max_drawdown
        assert dd.amount == pytest.approx(15000.0)
        assert dd.percent.value == pytest.approx(15000.0 / 110000.0)
        assert dd.peak_at == NOW + timedelta(days=1)
        assert dd.trough_at == NOW + timedelta(days=2)
        assert dd.recovery_at == NOW + timedelta(days=4)

    def test_no_recovery_when_equity_never_returns_to_peak(self) -> None:
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(days=1), 80000, 80000),
            _equity_point(NOW + timedelta(days=2), 85000, 85000),
        )
        result = compute_metrics(_result(equity_curve=curve))
        assert result.equity.max_drawdown.recovery_at is None

    def test_monotonically_increasing_curve_has_zero_drawdown(self) -> None:
        curve = tuple(
            _equity_point(NOW + timedelta(days=i), 100000 + i * 1000, 100000 + i * 1000)
            for i in range(5)
        )
        result = compute_metrics(_result(equity_curve=curve))
        assert result.equity.max_drawdown.amount == 0.0


# ---------------------------------------------------------------------------
# Canonical UTC ordering (round trips out of input order)
# ---------------------------------------------------------------------------


class TestCanonicalOrdering:
    def test_streaks_follow_chronological_exit_time_not_input_order(self) -> None:
        # Input tuple order is deliberately scrambled; correct streaks only
        # emerge if compute_metrics sorts by exit_time before scanning.
        late = _round_trip(realized_pnl=Decimal("-5"), exit_time=NOW + timedelta(hours=3))
        early = _round_trip(realized_pnl=Decimal("10"), exit_time=NOW + timedelta(hours=1))
        middle = _round_trip(realized_pnl=Decimal("10"), exit_time=NOW + timedelta(hours=2))
        result = compute_metrics(_result(round_trip_trades=(late, early, middle)))
        assert result.trades.win_streak == 2
        assert result.trades.loss_streak == 1

    def test_strategy_drawdown_follows_chronological_order(self) -> None:
        late = _round_trip(
            strategy_id=STRATEGY_A, realized_pnl=Decimal("-500"), exit_time=NOW + timedelta(hours=2)
        )
        early = _round_trip(
            strategy_id=STRATEGY_A, realized_pnl=Decimal("1000"), exit_time=NOW + timedelta(hours=1)
        )
        result = compute_metrics(_result(round_trip_trades=(late, early)))
        breakdown = result.by_strategy[0]
        assert breakdown.trade_drawdown.trough_at == NOW + timedelta(hours=2)


# ---------------------------------------------------------------------------
# Per-strategy / per-symbol breakdowns
# ---------------------------------------------------------------------------


class TestBreakdowns:
    def test_breakdowns_group_and_sort_by_key(self) -> None:
        trades = (
            _round_trip(
                strategy_id=STRATEGY_B,
                symbol="QQQ",
                realized_pnl=Decimal("50"),
                exit_time=NOW + timedelta(hours=1),
            ),
            _round_trip(
                strategy_id=STRATEGY_A,
                symbol="SPY",
                realized_pnl=Decimal("100"),
                exit_time=NOW + timedelta(hours=2),
            ),
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        assert [b.strategy_id for b in result.by_strategy] == sorted([STRATEGY_A, STRATEGY_B])
        assert [b.symbol for b in result.by_symbol] == ["QQQ", "SPY"]

    def test_breakdown_trade_metrics_are_scoped_to_their_own_group(self) -> None:
        trades = (
            _round_trip(
                strategy_id=STRATEGY_A,
                symbol="SPY",
                realized_pnl=Decimal("100"),
                exit_time=NOW + timedelta(hours=1),
            ),
            _round_trip(
                strategy_id=STRATEGY_B,
                symbol="QQQ",
                realized_pnl=Decimal("-40"),
                exit_time=NOW + timedelta(hours=2),
            ),
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        by_id = {b.strategy_id: b for b in result.by_strategy}
        assert by_id[STRATEGY_A].trades.net_profit == pytest.approx(100.0)
        assert by_id[STRATEGY_B].trades.net_profit == pytest.approx(-40.0)
        by_symbol = {b.symbol: b for b in result.by_symbol}
        assert by_symbol["SPY"].trades.trade_count == 1
        assert by_symbol["QQQ"].trades.trade_count == 1

    def test_two_strategies_trading_same_symbol_stay_isolated(self) -> None:
        trades = (
            _round_trip(
                strategy_id=STRATEGY_A,
                symbol="SPY",
                realized_pnl=Decimal("100"),
                exit_time=NOW + timedelta(hours=1),
            ),
            _round_trip(
                strategy_id=STRATEGY_B,
                symbol="SPY",
                realized_pnl=Decimal("-40"),
                exit_time=NOW + timedelta(hours=2),
            ),
        )
        result = compute_metrics(_result(round_trip_trades=trades))
        assert len(result.by_strategy) == 2
        assert len(result.by_symbol) == 1
        assert result.by_symbol[0].trades.trade_count == 2
        assert result.by_symbol[0].trades.net_profit == pytest.approx(60.0)


# ---------------------------------------------------------------------------
# Strategy comparison ordering
# ---------------------------------------------------------------------------


class TestStrategyComparison:
    def _metrics_with_strategies(self, trades: tuple[RoundTripTrade, ...]) -> MetricsResult:
        return compute_metrics(_result(round_trip_trades=trades))

    def test_orders_by_net_profit_descending(self) -> None:
        trades = (
            _round_trip(
                strategy_id="a", realized_pnl=Decimal("10"), exit_time=NOW + timedelta(hours=1)
            ),
            _round_trip(
                strategy_id="b", realized_pnl=Decimal("50"), exit_time=NOW + timedelta(hours=2)
            ),
            _round_trip(
                strategy_id="c", realized_pnl=Decimal("30"), exit_time=NOW + timedelta(hours=3)
            ),
        )
        comparison = compare_strategies(self._metrics_with_strategies(trades))
        assert [e.strategy_id for e in comparison.entries] == ["b", "c", "a"]

    def test_ties_on_net_profit_break_by_drawdown_ascending(self) -> None:
        trades = (
            _round_trip(
                strategy_id="a",
                realized_pnl=Decimal("100"),
                exit_time=NOW + timedelta(hours=1),
            ),
            _round_trip(
                strategy_id="b",
                realized_pnl=Decimal("-50"),
                exit_time=NOW + timedelta(hours=2),
            ),
            _round_trip(
                strategy_id="b",
                realized_pnl=Decimal("150"),
                exit_time=NOW + timedelta(hours=3),
            ),
        )
        comparison = compare_strategies(self._metrics_with_strategies(trades))
        # a: net 100, no drawdown observed (single trade, straight up).
        # b: net 100, one drawdown from the losing trade before recovering.
        assert [e.strategy_id for e in comparison.entries][0] == "a"

    def test_ties_on_profit_and_drawdown_break_by_strategy_id(self) -> None:
        trades = (
            _round_trip(
                strategy_id="zzz", realized_pnl=Decimal("100"), exit_time=NOW + timedelta(hours=1)
            ),
            _round_trip(
                strategy_id="aaa", realized_pnl=Decimal("100"), exit_time=NOW + timedelta(hours=2)
            ),
        )
        comparison = compare_strategies(self._metrics_with_strategies(trades))
        assert [e.strategy_id for e in comparison.entries] == ["aaa", "zzz"]

    def test_undefined_drawdown_sorts_after_defined_within_same_profit_tier(self) -> None:
        # Direct DTO-level check (compute_metrics's own per-strategy proxy
        # can never itself produce "undefined" given starting_cash > 0 --
        # see tradebot.backtest.metrics._max_drawdown): a defined value
        # beats an undefined one under ascending order, regardless of
        # magnitude, within the same net-profit tier.
        entries = (
            StrategyComparisonEntry(
                strategy_id="dipped", net_profit=50.0, max_drawdown_pct=RatioResult.defined(0.5)
            ),
            StrategyComparisonEntry(
                strategy_id="solo", net_profit=50.0, max_drawdown_pct=RatioResult.undefined("x")
            ),
        )
        comparison = StrategyComparison(entries=entries)
        assert [e.strategy_id for e in comparison.entries] == ["dipped", "solo"]

    def test_comparison_is_empty_when_no_strategies_traded(self) -> None:
        comparison = compare_strategies(compute_metrics(_result()))
        assert comparison.entries == ()

    def test_self_validates_its_own_ordering_invariant(self) -> None:
        with pytest.raises(ValidationError):
            StrategyComparison(
                entries=(
                    StrategyComparisonEntry(
                        strategy_id="z",
                        net_profit=10.0,
                        max_drawdown_pct=RatioResult.undefined("x"),
                    ),
                    StrategyComparisonEntry(
                        strategy_id="a",
                        net_profit=99.0,
                        max_drawdown_pct=RatioResult.undefined("x"),
                    ),
                )
            )


# ---------------------------------------------------------------------------
# DTO invariants
# ---------------------------------------------------------------------------


class TestDtoInvariants:
    def test_metrics_result_rejects_unsorted_by_strategy(self) -> None:
        with pytest.raises(ValidationError):
            MetricsResult(
                equity=compute_metrics(_result()).equity,
                trades=compute_metrics(_result()).trades,
                by_strategy=(
                    StrategyBreakdown(
                        strategy_id="z",
                        trades=compute_metrics(_result()).trades,
                        trade_drawdown=compute_metrics(_result()).equity.max_drawdown,
                    ),
                    StrategyBreakdown(
                        strategy_id="a",
                        trades=compute_metrics(_result()).trades,
                        trade_drawdown=compute_metrics(_result()).equity.max_drawdown,
                    ),
                ),
                by_symbol=(),
            )

    def test_metrics_result_rejects_duplicate_symbol(self) -> None:
        base = compute_metrics(_result())
        with pytest.raises(ValidationError):
            MetricsResult(
                equity=base.equity,
                trades=base.trades,
                by_strategy=(),
                by_symbol=(
                    SymbolBreakdown(symbol="SPY", trades=base.trades),
                    SymbolBreakdown(symbol="SPY", trades=base.trades),
                ),
            )

    def test_drawdown_metrics_rejects_negative_amount(self) -> None:
        with pytest.raises(ValidationError):
            DrawdownMetrics(
                amount=-1.0,
                percent=RatioResult.undefined("x"),
                peak_at=None,
                trough_at=None,
                recovery_at=None,
            )

    def test_trade_metrics_rejects_streak_exceeding_trade_count(self) -> None:
        with pytest.raises(ValidationError):
            TradeMetrics(
                net_profit=0.0,
                profit_factor=RatioResult.undefined("x"),
                win_rate=RatioResult.undefined("x"),
                loss_rate=RatioResult.undefined("x"),
                average_win=RatioResult.undefined("x"),
                average_loss=RatioResult.undefined("x"),
                median_win=RatioResult.undefined("x"),
                median_loss=RatioResult.undefined("x"),
                expectancy=RatioResult.undefined("x"),
                payoff_ratio=RatioResult.undefined("x"),
                largest_win=RatioResult.undefined("x"),
                largest_loss=RatioResult.undefined("x"),
                win_streak=5,
                loss_streak=0,
                trade_count=1,
            )

    def test_all_dtos_are_frozen(self) -> None:
        base = compute_metrics(_result())
        with pytest.raises(ValidationError):
            base.trades.trade_count = 99  # type: ignore[misc]
        with pytest.raises(ValidationError):
            base.equity.starting_equity = 1.0  # type: ignore[misc]


# ---------------------------------------------------------------------------
# Control activation evidence (Phase 9 Packet B focused Critical
# remediation): genuine RiskContextService-observed daily-loss/drawdown
# control-epoch activations, never an equity-curve-derived proxy.
# ---------------------------------------------------------------------------


class TestControlActivationRecord:
    def test_accepts_a_valid_record(self) -> None:
        activation = _control_activation()
        assert activation.control_type == "daily_loss_breach"
        assert activation.deactivated_at is None

    def test_rejects_blank_control_epoch_id(self) -> None:
        with pytest.raises(ValidationError):
            _control_activation(control_epoch_id="  ")

    def test_rejects_naive_activated_at(self) -> None:
        with pytest.raises(ValidationError):
            _control_activation(activated_at=datetime(2026, 6, 15, 14, 30))

    def test_rejects_deactivated_at_before_activated_at(self) -> None:
        with pytest.raises(ValidationError):
            _control_activation(activated_at=NOW, deactivated_at=NOW - timedelta(minutes=1))

    def test_is_frozen(self) -> None:
        activation = _control_activation()
        with pytest.raises(ValidationError):
            activation.control_epoch_id = "epoch-2"  # type: ignore[misc]


class TestComputeMetricsControlActivations:
    def test_default_is_empty(self) -> None:
        metrics = compute_metrics(_result())
        assert metrics.control_activations == ()

    def test_compute_metrics_never_accepts_an_independent_control_activations_argument(
        self,
    ) -> None:
        """Phase 9 Packet B v6a remediation, invariant (C):
        `ControlActivationRecord` evidence is a canonical `BacktestResult`
        authority -- `compute_metrics` must never accept a separate
        argument that could disagree with the `BacktestResult` it was
        actually given."""
        with pytest.raises(TypeError):
            compute_metrics(_result(), control_activations=(_control_activation(),))  # type: ignore[call-arg]

    def test_supplied_activations_are_echoed_verbatim(self) -> None:
        activation = _control_activation()
        metrics = compute_metrics(_result(control_activations=(activation,)))
        assert metrics.control_activations == (activation,)

    def test_activations_are_canonically_sorted_regardless_of_input_order(self) -> None:
        first = _control_activation(control_epoch_id="epoch-a", activated_at=NOW)
        second = _control_activation(
            control_epoch_id="epoch-b", activated_at=NOW + timedelta(hours=1)
        )
        with pytest.raises(ValidationError):
            _result(control_activations=(second, first))

    def test_accepts_a_list_coerced_to_a_tuple(self) -> None:
        """`BacktestResult.control_activations` follows this codebase's own
        established tuple-field convention (e.g. `equity_curve`,
        `round_trip_trades`) -- an ordinary list is coerced, exactly like
        every other tuple field here; only a genuinely wrong element type
        is ever rejected (see `test_rejects_wrong_element_type`)."""
        metrics = compute_metrics(_result(control_activations=[_control_activation()]))  # type: ignore[arg-type]
        assert metrics.control_activations == (_control_activation(),)

    def test_rejects_wrong_element_type(self) -> None:
        with pytest.raises(ValidationError):
            _result(control_activations=("not an activation",))  # type: ignore[arg-type]

    def test_false_positive_multi_session_drawdown_never_fabricates_an_activation(self) -> None:
        """A genuine, large multi-session peak-to-trough equity decline
        that *never* actually triggered a real RiskContextService control
        (no `control_activations` supplied) must never itself be treated
        as an activation -- the exact proxy failure mode this packet
        removes (design doc: "a multi-session aggregate decline that never
        fired a control does not fabricate an activation")."""
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(days=1), 100000, 100000),
            _equity_point(NOW + timedelta(days=2), 60000, 60000),  # 40% decline
            _equity_point(NOW + timedelta(days=3), 60000, 60000),
        )
        metrics = compute_metrics(_result(equity_curve=curve))
        assert metrics.equity.max_drawdown.percent.value == pytest.approx(0.4)
        assert metrics.control_activations == ()

    def test_false_negative_real_activation_without_peak_recovery_still_visible(self) -> None:
        """A genuine control activation must remain visible even when the
        equity curve never recovers back to its prior peak (no
        `recovery_at` of any kind is consulted anymore) -- the exact
        opposite failure mode of the old recovery-gated proxy (design doc:
        "a real activation followed by recovery remains visible")."""
        curve = (
            _equity_point(NOW, 100000, 100000),
            _equity_point(NOW + timedelta(days=1), 90000, 90000),
            _equity_point(NOW + timedelta(days=2), 80000, 80000),
        )
        activation = _control_activation()
        metrics = compute_metrics(_result(equity_curve=curve, control_activations=(activation,)))
        assert metrics.equity.max_drawdown.recovery_at is None
        assert metrics.control_activations == (activation,)


class TestMetricsResultControlActivationsInvariants:
    def _base(self) -> MetricsResult:
        return compute_metrics(_result())

    def test_rejects_unsorted_activations(self) -> None:
        base = self._base()
        first = _control_activation(control_epoch_id="epoch-a", activated_at=NOW)
        second = _control_activation(
            control_epoch_id="epoch-b", activated_at=NOW + timedelta(hours=1)
        )
        with pytest.raises(ValidationError):
            MetricsResult(
                equity=base.equity,
                trades=base.trades,
                by_strategy=base.by_strategy,
                by_symbol=base.by_symbol,
                control_activations=(second, first),
            )

    def test_rejects_duplicate_control_epoch_id(self) -> None:
        base = self._base()
        activation = _control_activation()
        with pytest.raises(ValidationError):
            MetricsResult(
                equity=base.equity,
                trades=base.trades,
                by_strategy=base.by_strategy,
                by_symbol=base.by_symbol,
                control_activations=(activation, activation),
            )


# ---------------------------------------------------------------------------
# Non-finite / malformed inputs
# ---------------------------------------------------------------------------


class TestMalformedInputs:
    def test_rejects_non_backtest_result(self) -> None:
        with pytest.raises(ValueError):
            compute_metrics("not a result")  # type: ignore[arg-type]

    def test_rejects_none(self) -> None:
        with pytest.raises(ValueError):
            compute_metrics(None)  # type: ignore[arg-type]

    def test_rejects_model_construct_bypass(self) -> None:
        hostile = BacktestResult.model_construct(
            config=_config(),
            equity_curve=(
                EquityPoint.model_construct(at=NOW, cash=Decimal("nan"), equity=Decimal("1")),
            ),
            execution_results=(),
            round_trip_trades=(),
        )
        with pytest.raises(ValidationError):
            compute_metrics(hostile)

    def test_compare_strategies_rejects_non_metrics_result(self) -> None:
        with pytest.raises(ValueError):
            compare_strategies("not metrics")  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Ambient Decimal context independence (mirrors test_portfolio.py discipline)
# ---------------------------------------------------------------------------


class TestAmbientDecimalContext:
    def test_hostile_low_precision_context_does_not_change_result(self) -> None:
        trades = (
            _round_trip(realized_pnl=Decimal("100.12345678"), exit_time=NOW + timedelta(hours=1)),
            _round_trip(realized_pnl=Decimal("-30.87654321"), exit_time=NOW + timedelta(hours=2)),
        )
        baseline = compute_metrics(_result(round_trip_trades=trades))
        with decimal.localcontext() as ctx:
            ctx.prec = 2
            ctx.rounding = decimal.ROUND_DOWN
            hostile = compute_metrics(_result(round_trip_trades=trades))
        assert hostile.trades.net_profit == pytest.approx(baseline.trades.net_profit)
        assert hostile.trades.profit_factor.value == pytest.approx(
            baseline.trades.profit_factor.value
        )


# ---------------------------------------------------------------------------
# python -O parity
# ---------------------------------------------------------------------------


def test_python_optimized_mode_produces_identical_metrics(tmp_path: Path) -> None:
    repo_src = Path(__file__).resolve().parents[2] / "src"
    script = tmp_path / "run_metrics.py"
    script.write_text(
        textwrap.dedent("""
            import sys
            sys.path.insert(0, sys.argv[1])
            from datetime import UTC, datetime, timedelta
            from decimal import Decimal

            from tradebot.backtest.config import BacktestConfig
            from tradebot.backtest.metrics import compare_strategies, compute_metrics
            from tradebot.backtest.models import BacktestResult, EquityPoint, RoundTripTrade
            from tradebot.core.models import OrderSide

            NOW = datetime(2026, 6, 15, 14, 30, tzinfo=UTC)
            config = BacktestConfig(starting_cash=Decimal("100000"))
            curve = (
                EquityPoint(at=NOW, cash=Decimal("100000"), equity=Decimal("100000")),
                EquityPoint(
                    at=NOW + timedelta(days=1), cash=Decimal("95000"), equity=Decimal("105000")
                ),
            )
            trades = (
                RoundTripTrade(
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
                ),
            )
            result = BacktestResult(
                config=config, equity_curve=curve, execution_results=(), round_trip_trades=trades
            )
            metrics = compute_metrics(result)
            comparison = compare_strategies(metrics)
            print(metrics.trades.net_profit)
            print(metrics.equity.net_profit)
            print(comparison.entries[0].strategy_id)
            """),
        encoding="utf-8",
    )
    normal = subprocess.run(
        [sys.executable, str(script), str(repo_src)],
        capture_output=True,
        text=True,
        check=True,
        stdin=subprocess.DEVNULL,
    )
    optimized = subprocess.run(
        [sys.executable, "-O", str(script), str(repo_src)],
        capture_output=True,
        text=True,
        check=True,
        stdin=subprocess.DEVNULL,
    )
    assert normal.stdout == optimized.stdout
    assert normal.stdout.strip() != ""
