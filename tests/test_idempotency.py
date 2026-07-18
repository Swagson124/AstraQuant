"""Tests for tradebot.execution.idempotency: canonical identity + client order ID."""

import hashlib
from datetime import UTC, datetime, timedelta, timezone

import pytest

from tradebot.core.models import OrderSide
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id

DECISION_TIME = datetime(2026, 6, 15, 13, 45, tzinfo=UTC)


def _id(**overrides):
    defaults = dict(
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        side=OrderSide.BUY,
        decision_time=DECISION_TIME,
    )
    defaults.update(overrides)
    return generate_client_order_id(**defaults)


# --- Determinism ---


def test_identical_inputs_produce_identical_id():
    assert _id() == _id()


def test_id_matches_a_known_golden_value():
    """Pins the actual algorithm output, not just "two calls agree" — the
    strongest determinism guarantee a unit test can give. If this ever
    fails, the hashing scheme changed, which would break reproducibility
    for any order whose ID was already derived under the old scheme."""
    assert _id() == "tb-661a2dc8ff0bb55209562a301632e086"


def test_id_is_reproducible_across_separate_calls_simulating_a_restart():
    """The function is pure and stateless — there is nothing to persist or
    reload. Calling it again after a simulated "crash" (just a fresh call
    with no shared state) reproduces the exact same ID."""
    before_crash = generate_client_order_id(
        "spy_mean_reversion", "SPY", OrderSide.BUY, DECISION_TIME
    )
    # ... process crashes and restarts here, in reality ...
    after_restart = generate_client_order_id(
        "spy_mean_reversion", "SPY", OrderSide.BUY, DECISION_TIME
    )
    assert before_crash == after_restart


# --- Different logical identity -> different ID ---


def test_different_strategy_id_produces_different_id():
    assert _id(strategy_id="spy_mean_reversion") != _id(strategy_id="qqq_mean_reversion")


def test_two_strategies_trading_same_symbol_same_bar_do_not_collide():
    """The specific scenario the strategy_id inclusion exists to prevent."""
    strategy_a_id = _id(strategy_id="strategy_a", symbol="SPY", side=OrderSide.BUY)
    strategy_b_id = _id(strategy_id="strategy_b", symbol="SPY", side=OrderSide.BUY)
    assert strategy_a_id != strategy_b_id


def test_different_symbol_produces_different_id():
    assert _id(symbol="SPY") != _id(symbol="QQQ")


def test_different_side_produces_different_id():
    assert _id(side=OrderSide.BUY) != _id(side=OrderSide.SELL)


def test_different_decision_time_produces_different_id():
    later = DECISION_TIME + timedelta(minutes=15)
    assert _id(decision_time=DECISION_TIME) != _id(decision_time=later)


# --- ID shape ---


def test_id_has_expected_prefix_and_length():
    order_id = _id()
    assert order_id.startswith("tb-")
    hex_part = order_id.removeprefix("tb-")
    assert len(hex_part) == 32
    assert all(c in "0123456789abcdef" for c in hex_part)


# --- Validation ---


def test_rejects_naive_decision_time():
    with pytest.raises(ValueError, match="timezone-aware UTC"):
        _id(decision_time=datetime(2026, 6, 15, 13, 45))


def test_rejects_non_utc_decision_time():
    eastern = timezone(timedelta(hours=-5))
    with pytest.raises(ValueError, match="timezone-aware UTC"):
        _id(decision_time=datetime(2026, 6, 15, 9, 45, tzinfo=eastern))


def test_rejects_empty_strategy_id():
    with pytest.raises(ValueError, match="strategy_id must not be empty"):
        _id(strategy_id="   ")


def test_rejects_empty_symbol():
    with pytest.raises(ValueError, match="symbol must not be empty"):
        _id(symbol="")


def test_rejects_delimiter_in_strategy_id():
    with pytest.raises(ValueError, match="strategy_id must not contain"):
        _id(strategy_id="spy|mean_reversion")


def test_rejects_delimiter_in_symbol():
    with pytest.raises(ValueError, match="symbol must not contain"):
        _id(symbol="SP|Y")


def test_slash_in_symbol_is_fine_and_does_not_collide_with_delimiter():
    """BTC/USD-style symbols are common (crypto) and must work normally."""
    btc_id = generate_client_order_id(
        "btc_momentum_breakout", "BTC/USD", OrderSide.BUY, DECISION_TIME
    )
    assert btc_id.startswith("tb-")


# --- build_canonical_identity ---


def test_canonical_identity_is_deterministic():
    a = build_canonical_identity("spy_mean_reversion", "SPY", OrderSide.BUY, DECISION_TIME)
    b = build_canonical_identity("spy_mean_reversion", "SPY", OrderSide.BUY, DECISION_TIME)
    assert a == b


def test_canonical_identity_is_human_readable_and_contains_all_inputs():
    canonical = build_canonical_identity("spy_mean_reversion", "SPY", OrderSide.BUY, DECISION_TIME)
    assert canonical == "spy_mean_reversion|SPY|buy|2026-06-15T13:45:00+00:00"


def test_generate_client_order_id_hashes_the_canonical_identity():
    canonical = build_canonical_identity("spy_mean_reversion", "SPY", OrderSide.BUY, DECISION_TIME)
    client_order_id = generate_client_order_id(
        "spy_mean_reversion", "SPY", OrderSide.BUY, DECISION_TIME
    )
    expected = f"tb-{hashlib.sha256(canonical.encode('utf-8')).hexdigest()[:32]}"
    assert client_order_id == expected


def test_canonical_identity_rejects_naive_decision_time():
    with pytest.raises(ValueError, match="timezone-aware UTC"):
        build_canonical_identity(
            "spy_mean_reversion", "SPY", OrderSide.BUY, datetime(2026, 6, 15, 13, 45)
        )


def test_canonical_identity_rejects_empty_strategy_id():
    with pytest.raises(ValueError, match="strategy_id must not be empty"):
        build_canonical_identity(" ", "SPY", OrderSide.BUY, DECISION_TIME)
