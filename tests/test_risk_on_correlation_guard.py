"""Phase 7 policy-fast slice: pure risk-on correlation-rule evaluator.

evaluate_risk_on_correlation/require_risk_on_correlation decide only
whether a candidate's ENTER_LONG action for a symbol in
RiskConfig.risk_on_symbols must be blocked because SPY and QQQ are both
currently long. Everything else (sizing, ATR, notional caps, open risk,
daily loss, drawdown, kill switch, orchestration, production invocation)
is out of scope.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from tradebot.core.config import RiskConfig
from tradebot.core.models import Position, SignalAction
from tradebot.risk.risk_on_correlation_guard import (
    RiskOnCorrelationFinding,
    RiskOnCorrelationFindingKind,
    RiskOnCorrelationInputError,
    RiskOnCorrelationResult,
    RiskOnCorrelationViolationError,
    evaluate_risk_on_correlation,
    require_risk_on_correlation,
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


def _position(**overrides: object) -> Position:
    values: dict[str, object] = {
        "symbol": "SPY",
        "quantity": 100.0,
        "avg_entry_price": 400.0,
        "current_price": 410.0,
    }
    values.update(overrides)
    return Position(**values)


def _both_long() -> tuple[Position, ...]:
    return (
        _position(symbol="SPY", quantity=100.0),
        _position(symbol="QQQ", quantity=50.0),
    )


# --- the core blocking case ---


def test_both_long_blocks_enter_long_on_default_risk_on_symbol():
    result = evaluate_risk_on_correlation(
        risk_config=_risk_config(),
        current_positions=_both_long(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert isinstance(result, RiskOnCorrelationResult)
    assert [f.kind for f in result.findings] == [
        RiskOnCorrelationFindingKind.RISK_ON_CORRELATION_BLOCKED
    ]
    finding = result.findings[0]
    assert finding.candidate_symbol == "BTC/USD"
    assert finding.candidate_action == SignalAction.ENTER_LONG


# --- no-op cases: candidate symbol outside risk_on_symbols ---


def test_both_long_does_not_block_enter_long_outside_risk_on_symbols():
    result = evaluate_risk_on_correlation(
        risk_config=_risk_config(),
        current_positions=_both_long(),
        candidate_symbol="GLD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


def test_both_long_does_not_block_enter_long_on_spy_or_qqq_itself():
    """SPY/QQQ's own combined exposure is governed by
    spy_qqq_combined_open_risk_max_pct, not this rule -- RiskConfig itself
    rejects SPY/QQQ ever appearing in risk_on_symbols, so adding to either
    is always a no-op here."""
    for symbol in ("SPY", "QQQ"):
        result = evaluate_risk_on_correlation(
            risk_config=_risk_config(),
            current_positions=_both_long(),
            candidate_symbol=symbol,
            candidate_action=SignalAction.ENTER_LONG,
        )
        assert result.findings == ()


# --- no-op cases: not both long ---


def test_spy_flat_does_not_block():
    result = evaluate_risk_on_correlation(
        risk_config=_risk_config(),
        current_positions=(_position(symbol="QQQ", quantity=50.0),),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


def test_qqq_flat_does_not_block():
    result = evaluate_risk_on_correlation(
        risk_config=_risk_config(),
        current_positions=(_position(symbol="SPY", quantity=100.0),),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


def test_no_positions_at_all_does_not_block():
    result = evaluate_risk_on_correlation(
        risk_config=_risk_config(),
        current_positions=(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


def test_spy_short_qqq_long_does_not_block():
    result = evaluate_risk_on_correlation(
        risk_config=_risk_config(),
        current_positions=(
            _position(symbol="SPY", quantity=-100.0),
            _position(symbol="QQQ", quantity=50.0),
        ),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


def test_both_short_does_not_block():
    result = evaluate_risk_on_correlation(
        risk_config=_risk_config(),
        current_positions=(
            _position(symbol="SPY", quantity=-100.0),
            _position(symbol="QQQ", quantity=-50.0),
        ),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


# --- shorts / exits: the rule only blocks additional LONG exposure ---


def test_both_long_does_not_block_enter_short():
    result = evaluate_risk_on_correlation(
        risk_config=_risk_config(),
        current_positions=_both_long(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_SHORT,
    )
    assert result.findings == ()


def test_both_long_does_not_block_exit_long():
    result = evaluate_risk_on_correlation(
        risk_config=_risk_config(),
        current_positions=_both_long(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.EXIT_LONG,
    )
    assert result.findings == ()


def test_both_long_does_not_block_exit_short():
    result = evaluate_risk_on_correlation(
        risk_config=_risk_config(),
        current_positions=_both_long(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.EXIT_SHORT,
    )
    assert result.findings == ()


# --- configurable risk_on_symbols set ---


def test_expanded_risk_on_symbols_blocks_gld_too():
    config = _risk_config(risk_on_symbols=("BTC/USD", "GLD"))
    result = evaluate_risk_on_correlation(
        risk_config=config,
        current_positions=_both_long(),
        candidate_symbol="GLD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert len(result.findings) == 1


def test_empty_risk_on_symbols_never_blocks():
    config = _risk_config(risk_on_symbols=())
    result = evaluate_risk_on_correlation(
        risk_config=config,
        current_positions=_both_long(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


# --- fail-closed input validation ---


def test_non_risk_config_is_rejected():
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config={"risk_on_symbols": ("BTC/USD",)},
            current_positions=(),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_current_positions_must_be_a_tuple():
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config=_risk_config(),
            current_positions=[_position()],
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_current_positions_element_must_be_position_instance():
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config=_risk_config(),
            current_positions=("not-a-position",),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_duplicate_symbol_in_current_positions_is_rejected():
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config=_risk_config(),
            current_positions=(
                _position(symbol="SPY", quantity=10.0),
                _position(symbol="SPY", quantity=20.0),
            ),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


@pytest.mark.parametrize("bad_symbol", ["", "   ", " BTC/USD", "BTC/USD ", 123, None])
def test_invalid_candidate_symbol_is_rejected(bad_symbol):
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config=_risk_config(),
            current_positions=_both_long(),
            candidate_symbol=bad_symbol,
            candidate_action=SignalAction.ENTER_LONG,
        )


@pytest.mark.parametrize("bad_action", ["enter_long", "ENTER_LONG", 1, None])
def test_invalid_candidate_action_is_rejected(bad_action):
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config=_risk_config(),
            current_positions=_both_long(),
            candidate_symbol="BTC/USD",
            candidate_action=bad_action,
        )


# --- unsafe bypasses must never reach the decision ---


def test_unsafe_risk_config_bypass_is_rejected():
    base = _risk_config()
    bad_config = RiskConfig.model_construct(**(base.model_dump() | {"kill_switch_enabled": False}))
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config=bad_config,
            current_positions=_both_long(),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_unsafe_risk_config_model_copy_extra_field_bypass_is_rejected():
    base = _risk_config()
    bad_config = base.model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_config)
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config=bad_config,
            current_positions=_both_long(),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_unsafe_position_model_construct_bypass_is_rejected():
    bad_position = Position.model_construct(
        symbol="SPY", quantity=0.0, avg_entry_price=100.0, current_price=100.0
    )
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config=_risk_config(),
            current_positions=(bad_position, _position(symbol="QQQ", quantity=50.0)),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_unsafe_position_model_copy_extra_field_bypass_is_rejected():
    bad_position = _position().model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_position)
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config=_risk_config(),
            current_positions=(bad_position, _position(symbol="QQQ", quantity=50.0)),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_unsafe_position_model_copy_smuggled_quantity_would_flip_stance_is_rejected():
    """A model_copy bypass smuggling a would-be-long quantity that never
    passed real validation (Position requires nonzero quantity, but the
    bypass itself is otherwise a legitimate-looking value here) must still
    be rejected once combined with a genuinely malformed sibling -- proven
    directly by asserting the reconstruction rejects a zero-quantity
    bypass outright (Position.quantity must not be zero)."""
    bad_position = _position(symbol="SPY").model_copy(update={"quantity": 0.0})
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config=_risk_config(),
            current_positions=(bad_position, _position(symbol="QQQ", quantity=50.0)),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


# --- DTO shape ---


def test_finding_is_frozen_and_rejects_unknown_fields():
    finding = RiskOnCorrelationFinding(
        kind=RiskOnCorrelationFindingKind.RISK_ON_CORRELATION_BLOCKED,
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
        detail="blocked",
    )
    with pytest.raises(ValidationError):
        finding.detail = "changed"
    with pytest.raises(ValidationError):
        RiskOnCorrelationFinding(**(finding.model_dump() | {"unexpected": True}))


def test_result_is_frozen_and_rejects_unknown_fields():
    result = RiskOnCorrelationResult(findings=())
    with pytest.raises(ValidationError):
        result.findings = ()
    with pytest.raises(ValidationError):
        RiskOnCorrelationResult(**(result.model_dump() | {"unexpected": True}))


# --- require_risk_on_correlation ---


def test_require_returns_admissible_result():
    result = require_risk_on_correlation(
        risk_config=_risk_config(),
        current_positions=(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


def test_require_raises_violation_error_with_result_attached():
    with pytest.raises(RiskOnCorrelationViolationError) as excinfo:
        require_risk_on_correlation(
            risk_config=_risk_config(),
            current_positions=_both_long(),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )
    assert (
        excinfo.value.result.findings[0].kind
        == RiskOnCorrelationFindingKind.RISK_ON_CORRELATION_BLOCKED
    )
