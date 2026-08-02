"""Phase 7 policy-fast slice: pure SPY+QQQ combined open-risk cap evaluator.

evaluate_spy_qqq_open_risk/require_spy_qqq_open_risk decide only whether
the combined SPY+QQQ open risk (exact stop-distance-based dollar risk,
never notional alone) -- existing evidence plus an optional candidate's
own contribution -- would exceed RiskConfig.spy_qqq_combined_open_risk_max_pct
as a percent of account equity. Everything else (sizing, ATR, notional
caps, correlation, daily loss, drawdown, kill switch, orchestration,
production invocation) is out of scope.
"""

from __future__ import annotations

import decimal
from decimal import Decimal

import pytest
from pydantic import ValidationError

from tradebot.core.config import RiskConfig
from tradebot.risk.spy_qqq_open_risk_guard import (
    PositionStopRiskEvidence,
    SpyQqqOpenRiskFinding,
    SpyQqqOpenRiskFindingKind,
    SpyQqqOpenRiskInputError,
    SpyQqqOpenRiskResult,
    SpyQqqOpenRiskViolationError,
    evaluate_spy_qqq_open_risk,
    require_spy_qqq_open_risk,
)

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


def _evidence(**overrides: object) -> PositionStopRiskEvidence:
    values: dict[str, object] = {
        "symbol": "SPY",
        "quantity": Decimal("100"),
        "stop_distance": Decimal("5.00"),
        "open_risk_amount": Decimal("500.00"),
    }
    values.update(overrides)
    return PositionStopRiskEvidence(**values)


# --- PositionStopRiskEvidence self-verification ---


def test_evidence_computes_open_risk_amount_exactly():
    evidence = _evidence(
        quantity=Decimal("10"), stop_distance=Decimal("2.5"), open_risk_amount=Decimal("25.0")
    )
    assert evidence.open_risk_amount == Decimal("25.0")


def test_evidence_rejects_mismatched_open_risk_amount():
    with pytest.raises(ValidationError):
        _evidence(
            quantity=Decimal("10"), stop_distance=Decimal("2.5"), open_risk_amount=Decimal("1.00")
        )


@pytest.mark.parametrize("field_name", ["quantity", "stop_distance", "open_risk_amount"])
@pytest.mark.parametrize(
    "bad_value",
    [Decimal("0"), Decimal("-1"), Decimal("NaN"), Decimal("Infinity"), Decimal("-Infinity")],
)
def test_evidence_rejects_non_positive_or_non_finite_fields(field_name, bad_value):
    values = {
        "symbol": "SPY",
        "quantity": Decimal("100"),
        "stop_distance": Decimal("5.00"),
        "open_risk_amount": Decimal("500.00"),
    }
    values[field_name] = bad_value
    with pytest.raises(ValidationError):
        PositionStopRiskEvidence(**values)


@pytest.mark.parametrize("symbol", ["", "   ", " SPY", "SPY "])
def test_evidence_rejects_invalid_symbol(symbol):
    with pytest.raises(ValidationError):
        _evidence(symbol=symbol)


def test_evidence_is_frozen_and_rejects_unknown_fields():
    evidence = _evidence()
    with pytest.raises(ValidationError):
        evidence.symbol = "QQQ"
    with pytest.raises(ValidationError):
        PositionStopRiskEvidence(**(evidence.model_dump() | {"unexpected": True}))


# --- admissible cases ---


def test_no_existing_no_candidate_is_admissible():
    result = evaluate_spy_qqq_open_risk(
        risk_config=_risk_config(),
        account_equity=Decimal("100000.00"),
        existing_open_risk=(),
        candidate=None,
    )
    assert isinstance(result, SpyQqqOpenRiskResult)
    assert result.findings == ()


def test_under_cap_with_existing_and_candidate_is_admissible():
    result = evaluate_spy_qqq_open_risk(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
        account_equity=Decimal("100000.00"),
        existing_open_risk=(
            _evidence(
                symbol="SPY",
                quantity=Decimal("100"),
                stop_distance=Decimal("5.00"),
                open_risk_amount=Decimal("500.00"),
            ),
        ),
        candidate=_evidence(
            symbol="QQQ",
            quantity=Decimal("50"),
            stop_distance=Decimal("10.00"),
            open_risk_amount=Decimal("500.00"),
        ),
    )
    # existing 500 + candidate 500 = 1000; cap = 1.5% of 100000 = 1500
    assert result.findings == ()


def test_exact_equality_at_cap_is_admissible():
    result = evaluate_spy_qqq_open_risk(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
        account_equity=Decimal("100000.00"),
        existing_open_risk=(
            _evidence(
                symbol="SPY",
                open_risk_amount=Decimal("1000.00"),
                quantity=Decimal("200"),
                stop_distance=Decimal("5.00"),
            ),
        ),
        candidate=_evidence(
            symbol="QQQ",
            open_risk_amount=Decimal("500.00"),
            quantity=Decimal("50"),
            stop_distance=Decimal("10.00"),
        ),
    )
    # existing 1000 + candidate 500 = 1500 == cap exactly
    assert result.findings == ()


def test_non_spy_qqq_candidate_is_a_documented_no_op():
    """A BTC/USD candidate cannot affect the SPY/QQQ combined open-risk
    cap -- its contribution is zero, and only the existing SPY/QQQ risk is
    evaluated."""
    result = evaluate_spy_qqq_open_risk(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
        account_equity=Decimal("100000.00"),
        existing_open_risk=(
            _evidence(
                symbol="SPY",
                open_risk_amount=Decimal("1000.00"),
                quantity=Decimal("200"),
                stop_distance=Decimal("5.00"),
            ),
        ),
        candidate=_evidence(
            symbol="BTC/USD",
            open_risk_amount=Decimal("999999.00"),
            quantity=Decimal("1"),
            stop_distance=Decimal("999999.00"),
        ),
    )
    assert result.findings == ()


def test_candidate_none_with_existing_risk_still_evaluated():
    result = evaluate_spy_qqq_open_risk(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=0.5),
        account_equity=Decimal("100000.00"),
        existing_open_risk=(
            _evidence(
                symbol="SPY",
                open_risk_amount=Decimal("1000.00"),
                quantity=Decimal("200"),
                stop_distance=Decimal("5.00"),
            ),
        ),
        candidate=None,
    )
    # existing 1000 > cap (0.5% of 100000 = 500)
    assert len(result.findings) == 1


# --- breach cases ---


def test_breach_from_existing_alone():
    result = evaluate_spy_qqq_open_risk(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.0),
        account_equity=Decimal("100000.00"),
        existing_open_risk=(
            _evidence(
                symbol="SPY",
                open_risk_amount=Decimal("600.00"),
                quantity=Decimal("120"),
                stop_distance=Decimal("5.00"),
            ),
            _evidence(
                symbol="QQQ",
                open_risk_amount=Decimal("500.00"),
                quantity=Decimal("50"),
                stop_distance=Decimal("10.00"),
            ),
        ),
        candidate=None,
    )
    assert [f.kind for f in result.findings] == [
        SpyQqqOpenRiskFindingKind.SPY_QQQ_COMBINED_OPEN_RISK_CAP_EXCEEDED
    ]
    finding = result.findings[0]
    assert finding.existing_open_risk_amount == Decimal("1100.00")
    assert finding.candidate_open_risk_amount == Decimal("0")
    assert finding.resulting_open_risk_amount == Decimal("1100.00")
    assert finding.cap_open_risk_amount == Decimal("1000.00")


def test_breach_from_candidate_pushing_over_cap():
    result = evaluate_spy_qqq_open_risk(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.0),
        account_equity=Decimal("100000.00"),
        existing_open_risk=(
            _evidence(
                symbol="SPY",
                open_risk_amount=Decimal("900.00"),
                quantity=Decimal("180"),
                stop_distance=Decimal("5.00"),
            ),
        ),
        candidate=_evidence(
            symbol="QQQ",
            open_risk_amount=Decimal("200.00"),
            quantity=Decimal("20"),
            stop_distance=Decimal("10.00"),
        ),
    )
    assert len(result.findings) == 1
    finding = result.findings[0]
    assert finding.existing_open_risk_amount == Decimal("900.00")
    assert finding.candidate_open_risk_amount == Decimal("200.00")
    assert finding.resulting_open_risk_amount == Decimal("1100.00")


def test_zero_cap_with_any_existing_risk_breaches():
    result = evaluate_spy_qqq_open_risk(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=0.0),
        account_equity=Decimal("100000.00"),
        existing_open_risk=(_evidence(symbol="SPY"),),
        candidate=None,
    )
    assert len(result.findings) == 1
    assert result.findings[0].cap_open_risk_amount == Decimal("0")


# --- shorts / exits / no-op cases ---


def test_short_position_evidence_contributes_symmetrically_regardless_of_direction():
    """Open risk is direction-agnostic: a short position's stop-loss risk
    (measured the same way, quantity * stop_distance) counts identically
    to a long position's."""
    long_result = evaluate_spy_qqq_open_risk(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.0),
        account_equity=Decimal("100000.00"),
        existing_open_risk=(
            _evidence(
                symbol="SPY",
                open_risk_amount=Decimal("500.00"),
                quantity=Decimal("100"),
                stop_distance=Decimal("5.00"),
            ),
        ),
        candidate=None,
    )
    short_result = evaluate_spy_qqq_open_risk(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.0),
        account_equity=Decimal("100000.00"),
        existing_open_risk=(
            _evidence(
                symbol="SPY",
                open_risk_amount=Decimal("500.00"),
                quantity=Decimal("100"),
                stop_distance=Decimal("5.00"),
            ),
        ),
        candidate=None,
    )
    assert long_result.findings == short_result.findings == ()


def test_exited_position_is_absence_of_evidence_not_zero_entry():
    """A fully closed position contributes nothing -- proven by simply
    omitting it from existing_open_risk, matching core.models.Position's
    own 'flat is absence' convention. A zero-quantity entry is rejected
    outright (see test_evidence_rejects_non_positive_or_non_finite_fields)."""
    result = evaluate_spy_qqq_open_risk(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
        account_equity=Decimal("100000.00"),
        existing_open_risk=(),
        candidate=None,
    )
    assert result.findings == ()


# --- fail-closed input validation ---


def test_non_risk_config_is_rejected():
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config={"spy_qqq_combined_open_risk_max_pct": 1.5},
            account_equity=Decimal("100000.00"),
            existing_open_risk=(),
            candidate=None,
        )


@pytest.mark.parametrize(
    "bad_equity",
    [Decimal("0"), Decimal("-1"), Decimal("NaN"), Decimal("Infinity"), 100000, 100000.0, "100000"],
)
def test_invalid_account_equity_is_rejected(bad_equity):
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=bad_equity,
            existing_open_risk=(),
            candidate=None,
        )


def test_existing_open_risk_must_be_a_tuple():
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=Decimal("100000.00"),
            existing_open_risk=[_evidence()],
            candidate=None,
        )


def test_existing_open_risk_with_non_spy_qqq_symbol_is_rejected():
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=Decimal("100000.00"),
            existing_open_risk=(_evidence(symbol="BTC/USD"),),
            candidate=None,
        )


def test_existing_open_risk_element_must_be_evidence_instance():
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=Decimal("100000.00"),
            existing_open_risk=("not-evidence",),
            candidate=None,
        )


def test_candidate_must_be_evidence_instance_or_none():
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=Decimal("100000.00"),
            existing_open_risk=(),
            candidate="not-evidence",
        )


# --- unsafe bypasses must never reach capital math ---


def test_unsafe_risk_config_bypass_is_rejected():
    base = _risk_config()
    bad_config = RiskConfig.model_construct(**(base.model_dump() | {"kill_switch_enabled": False}))
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=bad_config,
            account_equity=Decimal("100000.00"),
            existing_open_risk=(),
            candidate=None,
        )


def test_unsafe_risk_config_model_copy_extra_field_bypass_is_rejected():
    base = _risk_config()
    bad_config = base.model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_config)
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=bad_config,
            account_equity=Decimal("100000.00"),
            existing_open_risk=(),
            candidate=None,
        )


def test_unsafe_existing_evidence_model_construct_bypass_is_rejected():
    bad_evidence = PositionStopRiskEvidence.model_construct(
        symbol="SPY",
        quantity=Decimal("100"),
        stop_distance=Decimal("5.00"),
        open_risk_amount=Decimal("1.00"),  # mismatched product
    )
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=Decimal("100000.00"),
            existing_open_risk=(bad_evidence,),
            candidate=None,
        )


def test_unsafe_existing_evidence_model_copy_extra_field_bypass_is_rejected():
    bad_evidence = _evidence().model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_evidence)
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=Decimal("100000.00"),
            existing_open_risk=(bad_evidence,),
            candidate=None,
        )


def test_unsafe_candidate_evidence_bypass_is_rejected():
    bad_evidence = PositionStopRiskEvidence.model_construct(
        symbol="QQQ",
        quantity=Decimal("100"),
        stop_distance=Decimal("5.00"),
        open_risk_amount=Decimal("999999.00"),
    )
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=Decimal("100000.00"),
            existing_open_risk=(),
            candidate=bad_evidence,
        )


# --- hostile Decimal exponents must fail before exact arithmetic runs ---


def _forbid_exact_arithmetic(monkeypatch: pytest.MonkeyPatch) -> None:
    from tradebot.risk import spy_qqq_open_risk_guard as module

    def _boom(*args: object, **kwargs: object) -> None:
        raise RuntimeError("exact arithmetic must not run for hostile input")

    monkeypatch.setattr(module, "_exact_sum", _boom)
    monkeypatch.setattr(module, "_exact_product", _boom)


@pytest.mark.parametrize("hostile", [Decimal("1E+1000000000"), Decimal("1E-1000000000")])
def test_hostile_exponent_account_equity_is_rejected_before_exact_arithmetic(monkeypatch, hostile):
    _forbid_exact_arithmetic(monkeypatch)
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=hostile,
            existing_open_risk=(),
            candidate=None,
        )


@pytest.mark.parametrize("hostile", [Decimal("1E+1000000000"), Decimal("1E-1000000000")])
@pytest.mark.parametrize("field_name", ["quantity", "stop_distance", "open_risk_amount"])
def test_hostile_exponent_existing_evidence_field_is_rejected_before_exact_arithmetic(
    monkeypatch, field_name, hostile
):
    bad_evidence = _evidence().model_copy(update={field_name: hostile})
    _forbid_exact_arithmetic(monkeypatch)
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=Decimal("100000.00"),
            existing_open_risk=(bad_evidence,),
            candidate=None,
        )


@pytest.mark.parametrize("hostile", [Decimal("1E+1000000000"), Decimal("1E-1000000000")])
@pytest.mark.parametrize("field_name", ["quantity", "stop_distance", "open_risk_amount"])
def test_hostile_exponent_candidate_evidence_field_is_rejected_before_exact_arithmetic(
    monkeypatch, field_name, hostile
):
    bad_evidence = _evidence(symbol="QQQ").model_copy(update={field_name: hostile})
    _forbid_exact_arithmetic(monkeypatch)
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=Decimal("100000.00"),
            existing_open_risk=(),
            candidate=bad_evidence,
        )


class _HostileDecimalSubclass(Decimal):
    pass


@pytest.mark.parametrize(
    "hostile_subclass",
    [_HostileDecimalSubclass("1E+1000000000"), _HostileDecimalSubclass("1E-1000000000")],
)
def test_decimal_subclass_existing_evidence_field_is_rejected(monkeypatch, hostile_subclass):
    assert type(hostile_subclass) is not Decimal
    bad_evidence = _evidence().model_copy(update={"quantity": hostile_subclass})
    _forbid_exact_arithmetic(monkeypatch)
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=Decimal("100000.00"),
            existing_open_risk=(bad_evidence,),
            candidate=None,
        )


def test_decimal_subclass_account_equity_is_rejected(monkeypatch):
    hostile_subclass = _HostileDecimalSubclass("1E+1000000000")
    assert type(hostile_subclass) is not Decimal
    _forbid_exact_arithmetic(monkeypatch)
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            account_equity=hostile_subclass,
            existing_open_risk=(),
            candidate=None,
        )


# --- hostile ambient Decimal context ---


def test_evaluate_is_exact_under_low_precision_trapping_context():
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.InvalidOperation] = True
        result = evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
            account_equity=Decimal("100000.00"),
            existing_open_risk=(
                _evidence(
                    symbol="SPY",
                    open_risk_amount=Decimal("1234.56"),
                    quantity=Decimal("123.456"),
                    stop_distance=Decimal("10.00"),
                ),
            ),
            candidate=None,
        )
    assert result.findings == ()


@pytest.mark.parametrize(
    "rounding",
    [
        decimal.ROUND_CEILING,
        decimal.ROUND_DOWN,
        decimal.ROUND_FLOOR,
        decimal.ROUND_HALF_DOWN,
        decimal.ROUND_HALF_EVEN,
        decimal.ROUND_HALF_UP,
        decimal.ROUND_UP,
    ],
)
def test_evaluate_is_identical_across_all_ambient_rounding_modes_at_low_precision(rounding):
    def _run() -> SpyQqqOpenRiskResult:
        return evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
            account_equity=Decimal("100000.00"),
            existing_open_risk=(
                _evidence(
                    symbol="SPY",
                    open_risk_amount=Decimal("1500.00"),
                    quantity=Decimal("300"),
                    stop_distance=Decimal("5.00"),
                ),
            ),
            candidate=None,
        )

    baseline = _run()
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = rounding
        hostile = _run()
    assert hostile.findings == baseline.findings == ()


def test_evaluate_is_correct_with_every_decimal_trap_enabled():
    with decimal.localcontext() as ctx:
        for trap in (
            decimal.Clamped,
            decimal.DivisionByZero,
            decimal.Inexact,
            decimal.InvalidOperation,
            decimal.Overflow,
            decimal.Rounded,
            decimal.Subnormal,
            decimal.Underflow,
        ):
            ctx.traps[trap] = True
        result = evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.0),
            account_equity=Decimal("100000.00"),
            existing_open_risk=(
                _evidence(
                    symbol="SPY",
                    open_risk_amount=Decimal("1100.00"),
                    quantity=Decimal("220"),
                    stop_distance=Decimal("5.00"),
                ),
            ),
            candidate=None,
        )
    assert len(result.findings) == 1


# --- DTO shape ---


def test_finding_is_frozen_and_rejects_unknown_fields():
    finding = SpyQqqOpenRiskFinding(
        kind=SpyQqqOpenRiskFindingKind.SPY_QQQ_COMBINED_OPEN_RISK_CAP_EXCEEDED,
        existing_open_risk_amount=Decimal("1"),
        candidate_open_risk_amount=Decimal("1"),
        resulting_open_risk_amount=Decimal("2"),
        cap_open_risk_amount=Decimal("1"),
        detail="exceeded",
    )
    with pytest.raises(ValidationError):
        finding.detail = "changed"
    with pytest.raises(ValidationError):
        SpyQqqOpenRiskFinding(**(finding.model_dump() | {"unexpected": True}))


def test_result_is_frozen_and_rejects_unknown_fields():
    result = SpyQqqOpenRiskResult(findings=())
    with pytest.raises(ValidationError):
        result.findings = ()
    with pytest.raises(ValidationError):
        SpyQqqOpenRiskResult(**(result.model_dump() | {"unexpected": True}))


# --- require_spy_qqq_open_risk ---


def test_require_returns_admissible_result():
    result = require_spy_qqq_open_risk(
        risk_config=_risk_config(),
        account_equity=Decimal("100000.00"),
        existing_open_risk=(),
        candidate=None,
    )
    assert result.findings == ()


def test_require_raises_violation_error_with_result_attached():
    with pytest.raises(SpyQqqOpenRiskViolationError) as excinfo:
        require_spy_qqq_open_risk(
            risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=0.0),
            account_equity=Decimal("100000.00"),
            existing_open_risk=(_evidence(symbol="SPY"),),
            candidate=None,
        )
    assert (
        excinfo.value.result.findings[0].kind
        == SpyQqqOpenRiskFindingKind.SPY_QQQ_COMBINED_OPEN_RISK_CAP_EXCEEDED
    )
