"""Tests for the Phase 6 indicator library (PROJECT.md §13.3): five
independent, stateful, Bar-free indicators built on primitive numeric
inputs only. Covers exact warm-up boundaries, exact seed/recursive
math, constructor validation, and architecture-boundary purity."""

import math

import pytest

from tradebot.strategies.indicators import (
    ATR,
    EMA,
    RollingHighLow,
    RollingMeanStd,
    RollingVolumeAverage,
)

INDICATOR_CTORS_ONE_ARG = [RollingMeanStd, EMA, RollingHighLow, RollingVolumeAverage, ATR]


# ---------------------------------------------------------------------------
# Shared constructor behavior
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("cls", INDICATOR_CTORS_ONE_ARG)
def test_zero_period_raises(cls):
    with pytest.raises(ValueError):
        cls(0)


@pytest.mark.parametrize("cls", INDICATOR_CTORS_ONE_ARG)
def test_negative_period_raises(cls):
    with pytest.raises(ValueError):
        cls(-5)


@pytest.mark.parametrize("cls", INDICATOR_CTORS_ONE_ARG)
def test_boolean_period_raises(cls):
    with pytest.raises(ValueError):
        cls(True)
    with pytest.raises(ValueError):
        cls(False)


@pytest.mark.parametrize("cls", INDICATOR_CTORS_ONE_ARG)
def test_period_one_accepted(cls):
    cls(1)


def test_instances_do_not_share_state_rolling_mean_std():
    a = RollingMeanStd(2)
    b = RollingMeanStd(2)
    a.update(1.0)
    a.update(2.0)
    assert a.value() == (1.5, 0.5)
    assert b.value() is None


def test_instances_do_not_share_state_ema():
    a = EMA(2)
    b = EMA(2)
    a.update(1.0)
    a.update(3.0)
    assert a.value() is not None
    assert b.value() is None


def test_instances_do_not_share_state_atr():
    a = ATR(2)
    b = ATR(2)
    a.update(10.0, 5.0, 7.0)
    a.update(12.0, 6.0, 8.0)
    assert a.value() is not None
    assert b.value() is None


def test_instances_do_not_share_state_rolling_high_low():
    a = RollingHighLow(2)
    b = RollingHighLow(2)
    a.update(10.0, 5.0)
    a.update(12.0, 6.0)
    assert a.high() is not None
    assert b.high() is None


def test_instances_do_not_share_state_rolling_volume_average():
    a = RollingVolumeAverage(2)
    b = RollingVolumeAverage(2)
    a.update(100.0)
    a.update(200.0)
    assert a.average() is not None
    assert b.average() is None


# ---------------------------------------------------------------------------
# RollingMeanStd
# ---------------------------------------------------------------------------


def test_rolling_mean_std_none_until_window():
    r = RollingMeanStd(3)
    r.update(1.0)
    assert r.value() is None
    r.update(2.0)
    assert r.value() is None


def test_rolling_mean_std_defined_exactly_at_window():
    r = RollingMeanStd(3)
    r.update(1.0)
    r.update(2.0)
    r.update(3.0)
    assert r.value() is not None


def test_rolling_mean_std_hand_calculated():
    r = RollingMeanStd(4)
    for v in (2.0, 4.0, 4.0, 4.0):
        r.update(v)
    mean, std = r.value()
    # mean = 14/4 = 3.5; population variance = mean((x-mean)^2)
    expected_mean = 3.5
    expected_var = sum((x - expected_mean) ** 2 for x in (2.0, 4.0, 4.0, 4.0)) / 4
    assert mean == pytest.approx(expected_mean)
    assert std == pytest.approx(math.sqrt(expected_var))


def test_rolling_mean_std_uses_population_not_sample():
    r = RollingMeanStd(2)
    r.update(1.0)
    r.update(3.0)
    # population std of [1,3]: mean=2, var=((1)^2+(1)^2)/2=1, std=1.0
    # sample std (ddof=1) would be sqrt(2) ~ 1.414
    mean, std = r.value()
    assert mean == pytest.approx(2.0)
    assert std == pytest.approx(1.0)


def test_rolling_mean_std_evicts_oldest():
    r = RollingMeanStd(2)
    r.update(1.0)
    r.update(2.0)
    first_mean, _ = r.value()
    assert first_mean == pytest.approx(1.5)
    r.update(4.0)  # evicts 1.0 -> window is [2.0, 4.0]
    mean, std = r.value()
    assert mean == pytest.approx(3.0)
    assert std == pytest.approx(1.0)


def test_rolling_mean_std_window_one():
    r = RollingMeanStd(1)
    r.update(5.0)
    mean, std = r.value()
    assert mean == pytest.approx(5.0)
    assert std == pytest.approx(0.0)


def test_rolling_mean_std_repeated_identical_zero_std():
    r = RollingMeanStd(3)
    r.update(7.0)
    r.update(7.0)
    r.update(7.0)
    mean, std = r.value()
    assert mean == pytest.approx(7.0)
    assert std == pytest.approx(0.0)


def test_rolling_mean_std_never_negative():
    r = RollingMeanStd(3)
    for v in (1.0, 100.0, -50.0):
        r.update(v)
    _, std = r.value()
    assert std >= 0.0


# ---------------------------------------------------------------------------
# EMA
# ---------------------------------------------------------------------------


def test_ema_none_until_period():
    e = EMA(3)
    e.update(1.0)
    assert e.value() is None
    e.update(2.0)
    assert e.value() is None


def test_ema_seed_equals_sma_of_first_period():
    e = EMA(3)
    e.update(1.0)
    e.update(2.0)
    e.update(3.0)
    assert e.value() == pytest.approx((1.0 + 2.0 + 3.0) / 3)


def test_ema_first_recursive_update_matches_formula():
    e = EMA(3)
    e.update(1.0)
    e.update(2.0)
    e.update(3.0)
    seed = e.value()
    alpha = 2 / (3 + 1)
    e.update(10.0)
    expected = alpha * 10.0 + (1 - alpha) * seed
    assert e.value() == pytest.approx(expected)


def test_ema_multi_update_hand_calculated_sequence():
    e = EMA(2)
    alpha = 2 / (2 + 1)
    e.update(1.0)
    e.update(2.0)
    seed = (1.0 + 2.0) / 2  # 1.5
    assert e.value() == pytest.approx(seed)
    e.update(4.0)
    v1 = alpha * 4.0 + (1 - alpha) * seed
    assert e.value() == pytest.approx(v1)
    e.update(6.0)
    v2 = alpha * 6.0 + (1 - alpha) * v1
    assert e.value() == pytest.approx(v2)


def test_ema_not_first_close_seeded():
    e = EMA(3)
    e.update(100.0)
    e.update(1.0)
    e.update(1.0)
    # if first-close seeded, value would stay pinned near 100; SMA seed = 34
    assert e.value() == pytest.approx((100.0 + 1.0 + 1.0) / 3)


def test_ema_period_one():
    e = EMA(1)
    e.update(5.0)
    assert e.value() == pytest.approx(5.0)
    e.update(9.0)
    # alpha = 2/(1+1) = 1.0 -> value tracks close exactly
    assert e.value() == pytest.approx(9.0)


def test_ema_stays_within_observed_range():
    e = EMA(3)
    seq = [10.0, 12.0, 11.0, 15.0, 9.0, 13.0]
    for v in seq:
        e.update(v)
    lo, hi = min(seq), max(seq)
    assert lo <= e.value() <= hi


# ---------------------------------------------------------------------------
# ATR
# ---------------------------------------------------------------------------


def test_atr_first_true_range_is_high_minus_low():
    a = ATR(1)
    a.update(10.0, 8.0, 9.0)
    assert a.value() == pytest.approx(2.0)


def test_atr_uses_previous_close_upward_gap():
    a = ATR(1)
    a.update(10.0, 8.0, 9.0)
    a.update(20.0, 19.0, 19.5)
    # TR2 = max(20-19=1, |20-9|=11, |19-9|=10) = 11
    # period=1 -> value seeded/updated each step (SMA of first 1 TR = TR itself,
    # then Wilder with period=1 keeps replacing)
    assert a.value() == pytest.approx(11.0)


def test_atr_uses_previous_close_downward_gap():
    a = ATR(1)
    a.update(10.0, 8.0, 9.0)
    a.update(3.0, 1.0, 2.0)
    # TR2 = max(3-1=2, |3-9|=6, |1-9|=8) = 8
    assert a.value() == pytest.approx(8.0)


def test_atr_none_until_period():
    a = ATR(3)
    a.update(10.0, 8.0, 9.0)
    assert a.value() is None
    a.update(12.0, 9.0, 11.0)
    assert a.value() is None


def test_atr_seed_equals_sma_of_first_period_true_ranges():
    a = ATR(3)
    a.update(10.0, 8.0, 9.0)  # TR1 = 2.0
    a.update(12.0, 9.0, 11.0)  # TR2 = max(3, |12-9|=3, |9-9|=0) = 3.0
    a.update(11.0, 10.0, 10.5)  # TR3 = max(1, |11-11|=0, |10-11|=1) = 1.0
    expected_seed = (2.0 + 3.0 + 1.0) / 3
    assert a.value() == pytest.approx(expected_seed)


def test_atr_first_wilder_update_matches_formula():
    a = ATR(3)
    a.update(10.0, 8.0, 9.0)
    a.update(12.0, 9.0, 11.0)
    a.update(11.0, 10.0, 10.5)
    seed = a.value()
    a.update(13.0, 12.0, 12.5)
    # TR4 = max(1, |13-10.5|=2.5, |12-10.5|=1.5) = 2.5
    tr4 = 2.5
    expected = (seed * (3 - 1) + tr4) / 3
    assert a.value() == pytest.approx(expected)


def test_atr_multi_bar_hand_calculated_sequence():
    a = ATR(2)
    a.update(10.0, 8.0, 9.0)  # TR1 = 2.0
    a.update(12.0, 9.0, 11.0)  # TR2 = max(3, 3, 0) = 3.0
    seed = (2.0 + 3.0) / 2  # 2.5
    assert a.value() == pytest.approx(seed)
    a.update(11.0, 10.0, 10.5)  # TR3 = max(1, |11-11|=0, |10-11|=1) = 1.0
    v1 = (seed * (2 - 1) + 1.0) / 2
    assert a.value() == pytest.approx(v1)


def test_atr_period_one():
    a = ATR(1)
    a.update(10.0, 8.0, 9.0)
    assert a.value() == pytest.approx(2.0)


def test_atr_always_nonnegative():
    a = ATR(2)
    for high, low, close in ((10.0, 8.0, 9.0), (5.0, 4.0, 4.5), (6.0, 5.5, 5.7)):
        a.update(high, low, close)
        assert a.value() is None or a.value() >= 0.0


def test_atr_previous_close_state_independent_between_instances():
    a = ATR(1)
    b = ATR(1)
    a.update(10.0, 8.0, 9.0)
    b.update(100.0, 90.0, 95.0)
    a.update(20.0, 19.0, 19.5)
    # a's TR should use a's previous close (9.0), not b's (95.0)
    expected = max(1.0, abs(20.0 - 9.0), abs(19.0 - 9.0))
    assert a.value() == pytest.approx(expected)


# ---------------------------------------------------------------------------
# RollingHighLow
# ---------------------------------------------------------------------------


def test_rolling_high_low_none_until_window():
    r = RollingHighLow(2)
    r.update(10.0, 5.0)
    assert r.high() is None
    assert r.low() is None


def test_rolling_high_low_first_warm_result():
    r = RollingHighLow(2)
    r.update(10.0, 5.0)
    r.update(12.0, 6.0)
    assert r.high() == pytest.approx(12.0)
    assert r.low() == pytest.approx(5.0)


def test_rolling_high_low_evicts_oldest():
    r = RollingHighLow(2)
    r.update(10.0, 5.0)
    r.update(12.0, 6.0)
    r.update(8.0, 4.0)  # evicts (10,5)
    assert r.high() == pytest.approx(12.0)
    assert r.low() == pytest.approx(4.0)


def test_rolling_high_low_independent_calculation():
    r = RollingHighLow(3)
    r.update(10.0, 1.0)
    r.update(2.0, 0.5)
    r.update(9.0, 3.0)
    assert r.high() == pytest.approx(10.0)
    assert r.low() == pytest.approx(0.5)


def test_rolling_high_low_high_never_below_low():
    r = RollingHighLow(3)
    for high, low in ((10.0, 5.0), (11.0, 6.0), (9.0, 4.0)):
        r.update(high, low)
    assert r.high() >= r.low()


def test_rolling_high_low_window_one_reflects_latest():
    r = RollingHighLow(1)
    r.update(10.0, 5.0)
    assert r.high() == pytest.approx(10.0)
    assert r.low() == pytest.approx(5.0)
    r.update(2.0, 1.0)
    assert r.high() == pytest.approx(2.0)
    assert r.low() == pytest.approx(1.0)


# ---------------------------------------------------------------------------
# RollingVolumeAverage
# ---------------------------------------------------------------------------


def test_rolling_volume_average_none_until_window():
    v = RollingVolumeAverage(2)
    v.update(100.0)
    assert v.average() is None


def test_rolling_volume_average_first_warm_exact():
    v = RollingVolumeAverage(2)
    v.update(100.0)
    v.update(200.0)
    assert v.average() == pytest.approx(150.0)


def test_rolling_volume_average_evicts_oldest():
    v = RollingVolumeAverage(2)
    v.update(100.0)
    v.update(200.0)
    v.update(300.0)  # evicts 100 -> [200, 300]
    assert v.average() == pytest.approx(250.0)


def test_rolling_volume_average_window_one():
    v = RollingVolumeAverage(1)
    v.update(100.0)
    assert v.average() == pytest.approx(100.0)
    v.update(500.0)
    assert v.average() == pytest.approx(500.0)


# ---------------------------------------------------------------------------
# Determinism and architecture
# ---------------------------------------------------------------------------


def test_determinism_identical_sequences_produce_identical_outputs():
    seq = [1.0, 2.0, 3.0, 4.0, 5.0]

    r1 = RollingMeanStd(3)
    r2 = RollingMeanStd(3)
    for v in seq:
        r1.update(v)
        r2.update(v)
    assert r1.value() == r2.value()

    e1 = EMA(3)
    e2 = EMA(3)
    for v in seq:
        e1.update(v)
        e2.update(v)
    assert e1.value() == e2.value()


def test_indicators_module_does_not_reference_bar_signal_strategy():
    import ast
    import pathlib

    module_path = pathlib.Path("src/tradebot/strategies/indicators.py")
    tree = ast.parse(module_path.read_text(encoding="utf-8"))
    referenced_names = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
    referenced_attrs = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    forbidden = {"Bar", "Signal", "Strategy", "broker", "execution", "portfolio", "risk"}
    assert not (referenced_names | referenced_attrs) & forbidden


def test_indicators_module_has_no_disallowed_imports():
    import ast
    import pathlib

    module_path = pathlib.Path("src/tradebot/strategies/indicators.py")
    tree = ast.parse(module_path.read_text(encoding="utf-8"))
    disallowed_prefixes = (
        "tradebot.core.models",
        "tradebot.brokers",
        "tradebot.execution",
        "tradebot.risk",
        "tradebot.portfolio",
        "tradebot.orders",
        "tradebot.journal",
        "tradebot.config",
    )
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            assert not node.module.startswith(disallowed_prefixes), node.module
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith(disallowed_prefixes), alias.name
