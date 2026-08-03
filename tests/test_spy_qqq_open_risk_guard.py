"""Phase 7 policy-fast slice: pure SPY+QQQ combined open-risk cap evaluator.

evaluate_spy_qqq_open_risk/require_spy_qqq_open_risk decide only whether
the combined SPY+QQQ open risk (exact stop-distance-based dollar risk,
never notional alone) -- existing SPY/QQQ positions, the account-bound
snapshot's active entry-reservation risk, and a mandatory candidate's own
contribution -- would exceed RiskConfig.spy_qqq_combined_open_risk_max_pct
as a percent of account equity. Everything else (sizing, ATR, notional
caps, correlation, daily loss, drawdown, kill switch, orchestration,
production invocation) is out of scope.

DTO self-verification for PositionStopRiskEvidence/SpyQqqEntryRiskEvidence/
SpyQqqOpenRiskSnapshot lives in tests/test_spy_qqq_open_risk_evidence.py --
this file only exercises the evaluator's own decisions.
"""

from __future__ import annotations

import decimal
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from tradebot.core.config import RiskConfig
from tradebot.core.models import AccountInfo, Position
from tradebot.core.portfolio_snapshot import (
    BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    AccountExclusivityEvidence,
    LocalPositionQuantity,
    PortfolioSnapshot,
    compute_account_snapshot_identity,
)
from tradebot.core.spy_qqq_open_risk_evidence import (
    SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
    PositionStopRiskEvidence,
    SpyQqqEntryRiskEvidence,
    SpyQqqOpenRiskSnapshot,
    compute_spy_qqq_open_risk_snapshot_identity,
)
from tradebot.risk.spy_qqq_open_risk_guard import (
    SpyQqqOpenRiskFinding,
    SpyQqqOpenRiskFindingKind,
    SpyQqqOpenRiskInputError,
    SpyQqqOpenRiskResult,
    SpyQqqOpenRiskViolationError,
    evaluate_spy_qqq_open_risk,
    require_spy_qqq_open_risk,
)

EVALUATED_AT = datetime(2026, 8, 2, 12, 0, tzinfo=UTC)
STARTED_AT = datetime(2026, 8, 2, 11, 59, tzinfo=UTC)
COMPLETED_AT = STARTED_AT + (EVALUATED_AT - STARTED_AT)

# --- shared fixtures ---


def _account(**overrides: object) -> AccountInfo:
    values: dict[str, object] = {
        "account_id": "acct-1",
        "is_active": True,
        "is_trading_blocked": False,
        "currency": "USD",
        "cash": 100_000.0,
        "equity": 100_000.0,
        "buying_power": 100_000.0,
    }
    values.update(overrides)
    return AccountInfo(**values)


def _portfolio_snapshot(*, positions: tuple[Position, ...] = ()) -> PortfolioSnapshot:
    account = _account()
    identity = compute_account_snapshot_identity(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=STARTED_AT,
        assembly_completed_at=COMPLETED_AT,
        is_coherent=True,
        retry_count=1,
        account=account,
        positions=positions,
        broker_open_orders=(),
    )
    local_positions = tuple(
        LocalPositionQuantity(symbol=position.symbol, quantity=position.quantity)
        for position in sorted(positions, key=lambda position: position.symbol)
    )
    return PortfolioSnapshot(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=STARTED_AT,
        assembly_completed_at=COMPLETED_AT,
        is_coherent=True,
        retry_count=1,
        account=account,
        positions=positions,
        broker_open_orders=(),
        nonterminal_orders=(),
        integrity_flags=(),
        account_exclusivity=AccountExclusivityEvidence(
            broker_open_client_order_ids=(),
            journal_known_broker_open_client_order_ids=(),
            local_positions=local_positions,
        ),
        account_snapshot_identity=identity,
    )


_DEFAULT_PORTFOLIO_SNAPSHOT = _portfolio_snapshot()
_DEFAULT_ACCOUNT_SNAPSHOT_IDENTITY = _DEFAULT_PORTFOLIO_SNAPSHOT.account_snapshot_identity


def _portfolio_snapshot_for_symbols(*symbols: str) -> PortfolioSnapshot:
    """A `PortfolioSnapshot` with exactly one placeholder real Position per
    given SPY/QQQ symbol -- for tests that need `existing_positions` to
    match a real position under the new completeness cross-check."""
    positions = tuple(
        Position(symbol=symbol, quantity=1.0, avg_entry_price=1.0, current_price=1.0)
        for symbol in sorted(symbols)
    )
    return _portfolio_snapshot(positions=positions)


def _portfolio_snapshot_with_position(symbol: str, quantity: float) -> PortfolioSnapshot:
    """A `PortfolioSnapshot` with exactly one real Position of a specific,
    caller-chosen quantity (positive or negative) -- for tests that need to
    prove the exact-quantity cross-check, not merely symbol presence."""
    return _portfolio_snapshot(
        positions=(
            Position(symbol=symbol, quantity=quantity, avg_entry_price=1.0, current_price=1.0),
        )
    )


_PORTFOLIO_SNAPSHOT_SPY = _portfolio_snapshot_for_symbols("SPY")
_PORTFOLIO_SNAPSHOT_QQQ = _portfolio_snapshot_for_symbols("QQQ")
_PORTFOLIO_SNAPSHOT_SPY_QQQ = _portfolio_snapshot_for_symbols("SPY", "QQQ")


def _snapshot_for(
    portfolio_snapshot: PortfolioSnapshot, **overrides: object
) -> SpyQqqOpenRiskSnapshot:
    """A `SpyQqqOpenRiskSnapshot` whose `account_snapshot_identity` matches
    `portfolio_snapshot`'s own -- the pairing the new identity cross-check
    requires."""
    overrides["account_snapshot_identity"] = portfolio_snapshot.account_snapshot_identity
    return _snapshot(**overrides)


def _evaluate(
    *,
    risk_config: RiskConfig,
    snapshot: SpyQqqOpenRiskSnapshot,
    existing_positions: tuple[PositionStopRiskEvidence, ...],
    candidate: PositionStopRiskEvidence,
    portfolio_snapshot: PortfolioSnapshot = _DEFAULT_PORTFOLIO_SNAPSHOT,
) -> SpyQqqOpenRiskResult:
    return evaluate_spy_qqq_open_risk(
        risk_config=risk_config,
        portfolio_snapshot=portfolio_snapshot,
        snapshot=snapshot,
        existing_positions=existing_positions,
        candidate=candidate,
    )


def _require(
    *,
    risk_config: RiskConfig,
    snapshot: SpyQqqOpenRiskSnapshot,
    existing_positions: tuple[PositionStopRiskEvidence, ...],
    candidate: PositionStopRiskEvidence,
    portfolio_snapshot: PortfolioSnapshot = _DEFAULT_PORTFOLIO_SNAPSHOT,
) -> SpyQqqOpenRiskResult:
    return require_spy_qqq_open_risk(
        risk_config=risk_config,
        portfolio_snapshot=portfolio_snapshot,
        snapshot=snapshot,
        existing_positions=existing_positions,
        candidate=candidate,
    )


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


def _noop_candidate() -> PositionStopRiskEvidence:
    """A candidate for a symbol outside SPY/QQQ -- the mandatory, always-
    required documented no-op stand-in for "no real candidate" (candidate
    is never optional; see evaluate_spy_qqq_open_risk's own contract)."""
    return _evidence(
        symbol="GLD",
        quantity=Decimal("1"),
        stop_distance=Decimal("1.00"),
        open_risk_amount=Decimal("1.00"),
    )


def _entry_risk(**overrides: object) -> SpyQqqEntryRiskEvidence:
    values: dict[str, object] = {
        "entry_reservation_id": "er-1",
        "symbol": "SPY",
        "state": "RESERVED",
        "original_risk_amount": Decimal("450.00"),
        "money_scale": 2,
    }
    values.update(overrides)
    return SpyQqqEntryRiskEvidence(**values)


def _snapshot(
    *,
    account_equity: Decimal = Decimal("100000.00"),
    active_entry_risk: tuple[SpyQqqEntryRiskEvidence, ...] = (),
    account_snapshot_identity: str = _DEFAULT_ACCOUNT_SNAPSHOT_IDENTITY,
    computed_at: datetime = EVALUATED_AT,
) -> SpyQqqOpenRiskSnapshot:
    identity = compute_spy_qqq_open_risk_snapshot_identity(
        schema_version=SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
        account_snapshot_identity=account_snapshot_identity,
        account_equity=account_equity,
        active_entry_risk=active_entry_risk,
        computed_at=computed_at,
    )
    return SpyQqqOpenRiskSnapshot(
        schema_version=SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
        account_snapshot_identity=account_snapshot_identity,
        account_equity=account_equity,
        active_entry_risk=active_entry_risk,
        computed_at=computed_at,
        snapshot_identity=identity,
    )


# --- admissible cases ---


def test_no_existing_no_active_entries_noop_candidate_is_admissible():
    result = _evaluate(
        risk_config=_risk_config(),
        snapshot=_snapshot(),
        existing_positions=(),
        candidate=_noop_candidate(),
    )
    assert isinstance(result, SpyQqqOpenRiskResult)
    assert result.findings == ()


def test_under_cap_with_existing_position_and_candidate_is_admissible():
    portfolio = _portfolio_snapshot_with_position("SPY", 100.0)
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio),
        existing_positions=(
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
    portfolio = _portfolio_snapshot_with_position("SPY", 200.0)
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio),
        existing_positions=(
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
    portfolio = _portfolio_snapshot_with_position("SPY", 200.0)
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio),
        existing_positions=(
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


def test_active_entry_risk_from_snapshot_is_included_even_with_noop_candidate():
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=0.5),
        snapshot=_snapshot(
            active_entry_risk=(
                _entry_risk(
                    entry_reservation_id="er-1",
                    symbol="SPY",
                    original_risk_amount=Decimal("1000.00"),
                ),
            )
        ),
        existing_positions=(),
        candidate=_noop_candidate(),
    )
    # active entry risk 1000 > cap (0.5% of 100000 = 500)
    assert len(result.findings) == 1


# --- breach cases ---


def test_breach_from_existing_positions_alone():
    portfolio = _portfolio_snapshot(
        positions=(
            Position(symbol="SPY", quantity=120.0, avg_entry_price=1.0, current_price=1.0),
            Position(symbol="QQQ", quantity=50.0, avg_entry_price=1.0, current_price=1.0),
        )
    )
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.0),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio),
        existing_positions=(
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
        candidate=_noop_candidate(),
    )
    assert [f.kind for f in result.findings] == [
        SpyQqqOpenRiskFindingKind.SPY_QQQ_COMBINED_OPEN_RISK_CAP_EXCEEDED
    ]
    finding = result.findings[0]
    assert finding.existing_open_risk_amount == Decimal("1100.00")
    assert finding.candidate_open_risk_amount == Decimal("0")
    assert finding.resulting_open_risk_amount == Decimal("1100.00")
    assert finding.cap_open_risk_amount == Decimal("1000.00")


def test_breach_from_active_entry_risk_alone():
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.0),
        snapshot=_snapshot(
            active_entry_risk=(
                _entry_risk(
                    entry_reservation_id="er-1",
                    symbol="QQQ",
                    original_risk_amount=Decimal("1100.00"),
                ),
            )
        ),
        existing_positions=(),
        candidate=_noop_candidate(),
    )
    assert len(result.findings) == 1
    assert result.findings[0].existing_open_risk_amount == Decimal("1100.00")


def test_breach_from_candidate_pushing_over_cap():
    portfolio = _portfolio_snapshot_with_position("SPY", 180.0)
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.0),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio),
        existing_positions=(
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


def test_zero_cap_with_any_existing_position_risk_breaches():
    portfolio = _portfolio_snapshot_with_position("SPY", 100.0)
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=0.0),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio),
        existing_positions=(_evidence(symbol="SPY"),),
        candidate=_noop_candidate(),
    )
    assert len(result.findings) == 1
    assert result.findings[0].cap_open_risk_amount == Decimal("0")


def test_negative_zero_cap_with_any_existing_position_risk_breaches():
    """spy_qqq_combined_open_risk_max_pct == -0.0 (a mathematically valid
    0% cap PercentagePolicyField admits) must behave identically to
    max_pct == 0.0 -- not leak a raw ValueError from _exact_product's
    hostile-negative-sign-bit defense (Phase 7 policy-fast remediation,
    reusing risk.position_limits._canonical_unsigned_percent, the exact
    fix Phase 7D's daily-loss/drawdown guards already applied)."""
    portfolio = _portfolio_snapshot_with_position("SPY", 100.0)
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=-0.0),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio),
        existing_positions=(_evidence(symbol="SPY"),),
        candidate=_noop_candidate(),
    )
    assert len(result.findings) == 1
    assert result.findings[0].cap_open_risk_amount == Decimal("0")


def test_negative_zero_cap_is_admissible_with_no_open_risk_at_all():
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=-0.0),
        snapshot=_snapshot(),
        existing_positions=(),
        candidate=_noop_candidate(),
    )
    assert result.findings == ()


# --- derived-product domain: real approved ATR-sized operands must never
# be wrongly rejected by an overly tight scale bound ---


def test_approved_atr_sized_candidate_with_wide_derived_scale_is_admitted():
    """quantity=405.00000368 (scale 8) * stop_distance=2.469135780 (scale
    9, a real ATR-derived stop distance -- atr_stop_sizing.
    compute_atr_stop_distance's own atr*atr_multiple can legitimately reach
    up to 16 fractional digits) == exact risk 999.99999998641967040 (scale
    17). A scale-8-only bound (naively reused from the persisted-money
    domain) would wrongly reject this genuinely approved, exact value."""
    quantity = Decimal("405.00000368")
    stop_distance = Decimal("2.469135780")
    open_risk_amount = quantity * stop_distance
    assert open_risk_amount == Decimal("999.99999998641967040")
    candidate = PositionStopRiskEvidence(
        symbol="QQQ",
        quantity=quantity,
        stop_distance=stop_distance,
        open_risk_amount=open_risk_amount,
    )
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
        snapshot=_snapshot(),
        existing_positions=(),
        candidate=candidate,
    )
    assert result.findings == ()
    assert (
        _require(
            risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
            snapshot=_snapshot(),
            existing_positions=(),
            candidate=candidate,
        ).findings
        == ()
    )


@pytest.mark.parametrize(
    ("atr", "atr_multiple", "reference_price"),
    [
        (Decimal("1.00000001"), Decimal("2.00000001"), Decimal("500.00")),
        (Decimal("0.00000001"), Decimal("99999999.99999999"), Decimal("500.00")),
        (Decimal("12.34567890"), Decimal("3.00000000"), Decimal("500.00")),
    ],
)
def test_composes_with_every_supported_atr_sizing_scale(atr, atr_multiple, reference_price):
    """Every supported risk.atr_stop_sizing scale (both operands bounded to
    8 fractional digits, matching core.scaled_decimal.MAX_SUPPORTED_SCALE)
    must compose through this guard without a false rejection."""
    from tradebot.risk.atr_stop_sizing import compute_atr_stop_distance

    stop = compute_atr_stop_distance(
        atr=atr, atr_multiple=atr_multiple, reference_price=reference_price
    )
    quantity = Decimal("1.00000001")
    open_risk_amount = quantity * stop.stop_distance
    candidate = PositionStopRiskEvidence(
        symbol="SPY",
        quantity=quantity,
        stop_distance=stop.stop_distance,
        open_risk_amount=open_risk_amount,
    )
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=100.0),
        snapshot=_snapshot(account_equity=Decimal("100000.00")),
        existing_positions=(),
        candidate=candidate,
    )
    assert isinstance(result, SpyQqqOpenRiskResult)


@pytest.mark.parametrize(
    ("field_name", "hostile"),
    [
        ("quantity", Decimal("1E+1000000000")),
        ("stop_distance", Decimal("1E+1000000000")),
        ("open_risk_amount", Decimal("1E+1000000000")),
        ("quantity", Decimal(f"1E-{10**7}")),
        ("stop_distance", Decimal(f"1E-{10**7}")),
        ("open_risk_amount", Decimal(f"1E-{10**7}")),
    ],
)
def test_hostile_exponent_or_digit_dos_is_still_rejected_despite_wider_scale_bound(
    monkeypatch, field_name, hostile
):
    """Widening the derived-scale bound (see the approved-ATR-candidate
    test above) must never reopen the hostile-exponent DoS defense: an
    adversarial exponent orders of magnitude beyond any real ATR-derived
    value is still rejected before exact arithmetic ever runs."""
    _forbid_exact_arithmetic(monkeypatch)
    bad_evidence = _evidence(symbol="QQQ").model_copy(update={field_name: hostile})
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(),
            existing_positions=(),
            candidate=bad_evidence,
        )


# --- short/long symmetry: correct producer-side normalization ---


def test_evidence_rejects_a_raw_negative_quantity_a_short_positions_producer_must_normalize_first():
    """PositionStopRiskEvidence.quantity is the unsigned magnitude of
    exposure at risk, direction-agnostic by design -- a short position's
    raw signed core.models.Position.quantity (negative) must never be
    passed straight through; any real producer must normalize it (e.g. via
    abs()) first, exactly as risk.exposure_ledger's own position_notional
    producer already does (Decimal(quantity).copy_abs()). Proven here by
    asserting the DTO itself rejects the raw negative value outright,
    rather than by comparing two identical long fixtures (the previous
    version of this test's false assurance)."""
    with pytest.raises(ValidationError):
        _evidence(quantity=Decimal("-100"))


def test_short_position_normalized_via_abs_contributes_identically_to_an_equal_magnitude_long():
    """Open risk is direction-agnostic: once a genuine short broker
    Position's negative quantity has been correctly normalized (abs()) to
    build evidence, it contributes exactly the same open-risk amount as an
    otherwise-identical long position at the same magnitude."""
    short_position = Position(
        symbol="SPY", quantity=-100.0, avg_entry_price=400.0, current_price=410.0
    )
    assert short_position.quantity < 0
    normalized_quantity = Decimal(str(short_position.quantity)).copy_abs()
    assert normalized_quantity == Decimal("100")
    stop_distance = Decimal("5.00")
    short_evidence = PositionStopRiskEvidence(
        symbol="SPY",
        quantity=normalized_quantity,
        stop_distance=stop_distance,
        open_risk_amount=normalized_quantity * stop_distance,
    )
    long_evidence = _evidence(
        symbol="SPY",
        quantity=Decimal("100"),
        stop_distance=stop_distance,
        open_risk_amount=Decimal("500.00"),
    )
    portfolio = _portfolio_snapshot_with_position("SPY", 100.0)
    short_result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.0),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio),
        existing_positions=(short_evidence,),
        candidate=_noop_candidate(),
    )
    long_result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.0),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio),
        existing_positions=(long_evidence,),
        candidate=_noop_candidate(),
    )
    assert short_result.findings == long_result.findings == ()
    assert short_evidence.open_risk_amount == long_evidence.open_risk_amount


def test_exited_position_is_absence_of_evidence_not_zero_entry():
    """A fully closed position contributes nothing -- proven by simply
    omitting it from existing_positions, matching core.models.Position's
    own 'flat is absence' convention."""
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
        snapshot=_snapshot(),
        existing_positions=(),
        candidate=_noop_candidate(),
    )
    assert result.findings == ()


# --- fail-closed input validation ---


def test_non_risk_config_is_rejected():
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config={"spy_qqq_combined_open_risk_max_pct": 1.5},
            snapshot=_snapshot(),
            existing_positions=(),
            candidate=_noop_candidate(),
        )


def test_candidate_is_mandatory_none_is_rejected():
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(),
            existing_positions=(),
            candidate=None,
        )


def test_candidate_must_be_evidence_instance():
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(),
            existing_positions=(),
            candidate="not-evidence",
        )


def test_snapshot_must_be_a_snapshot_instance():
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot={"account_equity": Decimal("100000.00")},
            existing_positions=(),
            candidate=_noop_candidate(),
        )


def test_existing_positions_must_be_a_tuple():
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(),
            existing_positions=[_evidence()],
            candidate=_noop_candidate(),
        )


def test_existing_positions_with_non_spy_qqq_symbol_is_rejected():
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(),
            existing_positions=(_evidence(symbol="BTC/USD"),),
            candidate=_noop_candidate(),
        )


def test_existing_positions_element_must_be_evidence_instance():
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(),
            existing_positions=("not-evidence",),
            candidate=_noop_candidate(),
        )


# --- completeness/identity cross-check (Independent review remediation) ---
#
# A caller must not be able to fabricate inflated equity, omit reservations,
# or omit a real SPY/QQQ position's open-risk evidence and have this
# evaluator silently accept it. These tests exercise the exact exploit the
# independent review demonstrated: fabricated equity/empty reservations plus
# an omitted real QQQ position.


def test_portfolio_snapshot_must_be_a_portfolio_snapshot_instance():
    with pytest.raises(SpyQqqOpenRiskInputError):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            portfolio_snapshot={"positions": ()},
            snapshot=_snapshot(),
            existing_positions=(),
            candidate=_noop_candidate(),
        )


def test_snapshot_identity_disagreement_with_portfolio_snapshot_is_rejected():
    """The exploit the independent review demonstrated: a caller supplies a
    `snapshot` bound to arbitrary (e.g. fabricated/inflated) equity and
    reservation evidence that was never built from the same underlying
    account read as `portfolio_snapshot` -- rejected fail-closed rather than
    silently evaluated against mismatched evidence."""
    with pytest.raises(SpyQqqOpenRiskInputError, match="account_snapshot_identity"):
        evaluate_spy_qqq_open_risk(
            risk_config=_risk_config(),
            portfolio_snapshot=_PORTFOLIO_SNAPSHOT_SPY,
            snapshot=_snapshot(account_equity=Decimal("999999999.00")),
            existing_positions=(_evidence(symbol="SPY"),),
            candidate=_noop_candidate(),
        )


def test_snapshot_equity_disagreement_with_portfolio_snapshot_is_rejected():
    """Independent review finding: the identity cross-check alone is
    insufficient -- `SpyQqqOpenRiskSnapshot`'s own construction-time
    self-check only proves internal consistency (its `snapshot_identity`
    hash matches a recomputation from its own fields), never that its
    `account_equity` actually came from the real account. A caller can pair
    a genuine `account_snapshot_identity` (matching `portfolio_snapshot`)
    with an independently fabricated, wildly inflated `account_equity` that
    still satisfies that self-check. Real $100,000 portfolio identity,
    fabricated snapshot equity $999,999,999: a $2,000 candidate (over 1.5%
    of the real $100,000, but far under 1.5% of the fabricated figure) must
    not be admitted -- it must be rejected fail-closed before the cap
    comparison ever runs."""
    portfolio = _DEFAULT_PORTFOLIO_SNAPSHOT  # real account.equity == 100_000.0
    fabricated_snapshot = _snapshot_for(portfolio, account_equity=Decimal("999999999.00"))
    with pytest.raises(SpyQqqOpenRiskInputError, match="account_equity"):
        _evaluate(
            risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
            portfolio_snapshot=portfolio,
            snapshot=fabricated_snapshot,
            existing_positions=(),
            candidate=_evidence(
                symbol="SPY",
                quantity=Decimal("400"),
                stop_distance=Decimal("5.00"),
                open_risk_amount=Decimal("2000.00"),
            ),
        )


def test_snapshot_equity_matching_portfolio_snapshot_exactly_is_accepted():
    """Regression: a genuine, matching `account_equity` (float 100_000.0 on
    `portfolio_snapshot.account.equity`, Decimal("100000.00") on `snapshot`)
    must not be rejected by the new cross-check -- it only rejects a real
    disagreement, not every independently-typed-but-equal representation."""
    portfolio = _DEFAULT_PORTFOLIO_SNAPSHOT
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio, account_equity=Decimal("100000.00")),
        existing_positions=(),
        candidate=_noop_candidate(),
    )
    assert result.findings == ()


def test_existing_positions_omitting_a_real_portfolio_position_is_rejected():
    """The exact exploit the independent review demonstrated: a real QQQ
    position exists in `portfolio_snapshot`, but `existing_positions` omits
    it entirely -- must be rejected fail-closed, not silently evaluated as
    if QQQ carried zero open risk."""
    portfolio = _PORTFOLIO_SNAPSHOT_SPY_QQQ
    with pytest.raises(SpyQqqOpenRiskInputError, match="existing_positions"):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=portfolio,
            snapshot=_snapshot_for(portfolio),
            existing_positions=(_evidence(symbol="SPY"),),  # QQQ omitted
            candidate=_noop_candidate(),
        )


def test_existing_positions_quantity_understating_real_position_is_rejected():
    """Independent review finding: symbol-presence alone is insufficient --
    a real broker SPY position of quantity 100 paired with fabricated
    evidence claiming quantity 1 (understating true open risk by 100x) must
    be rejected fail-closed, not silently admitted because 'SPY' is present
    in both sets."""
    portfolio = _portfolio_snapshot_with_position("SPY", 100.0)
    with pytest.raises(SpyQqqOpenRiskInputError, match="quantity"):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=portfolio,
            snapshot=_snapshot_for(portfolio),
            existing_positions=(
                _evidence(
                    symbol="SPY",
                    quantity=Decimal("1"),
                    stop_distance=Decimal("5.00"),
                    open_risk_amount=Decimal("5.00"),
                ),
            ),
            candidate=_noop_candidate(),
        )


def test_existing_positions_quantity_overstating_real_position_is_rejected():
    """The symmetric case: fabricated evidence overstating a real
    position's quantity must also be rejected, not merely an understatement
    -- the check is exact equality, not a one-sided floor."""
    portfolio = _portfolio_snapshot_with_position("SPY", 100.0)
    with pytest.raises(SpyQqqOpenRiskInputError, match="quantity"):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=portfolio,
            snapshot=_snapshot_for(portfolio),
            existing_positions=(
                _evidence(
                    symbol="SPY",
                    quantity=Decimal("500"),
                    stop_distance=Decimal("5.00"),
                    open_risk_amount=Decimal("2500.00"),
                ),
            ),
            candidate=_noop_candidate(),
        )


def test_existing_positions_quantity_matching_real_position_exactly_is_accepted():
    """Regression: a real, exactly-matching quantity must not be rejected
    by the new cross-check."""
    portfolio = _portfolio_snapshot_with_position("SPY", 100.0)
    result = _evaluate(
        risk_config=_risk_config(),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio),
        existing_positions=(
            _evidence(
                symbol="SPY",
                quantity=Decimal("100"),
                stop_distance=Decimal("5.00"),
                open_risk_amount=Decimal("500.00"),
            ),
        ),
        candidate=_noop_candidate(),
    )
    assert result.findings == ()


def test_existing_positions_quantity_matches_short_position_magnitude_is_accepted():
    """`Position.quantity` is negative for a short; the evidence's
    `quantity` (always strictly positive, a magnitude) must be compared
    against its absolute value, not rejected merely because the real
    position is short."""
    portfolio = _portfolio_snapshot_with_position("SPY", -100.0)
    result = _evaluate(
        risk_config=_risk_config(),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio),
        existing_positions=(
            _evidence(
                symbol="SPY",
                quantity=Decimal("100"),
                stop_distance=Decimal("5.00"),
                open_risk_amount=Decimal("500.00"),
            ),
        ),
        candidate=_noop_candidate(),
    )
    assert result.findings == ()


def test_existing_positions_with_symbol_absent_from_portfolio_is_rejected():
    """A caller cannot fabricate open-risk evidence for a symbol that has no
    real position in `portfolio_snapshot`."""
    with pytest.raises(SpyQqqOpenRiskInputError, match="existing_positions"):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=_DEFAULT_PORTFOLIO_SNAPSHOT,  # no positions at all
            snapshot=_snapshot(),
            existing_positions=(_evidence(symbol="SPY"),),
            candidate=_noop_candidate(),
        )


def test_existing_positions_duplicate_symbol_is_rejected():
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=_PORTFOLIO_SNAPSHOT_SPY,
            snapshot=_snapshot_for(_PORTFOLIO_SNAPSHOT_SPY),
            existing_positions=(
                _evidence(
                    symbol="SPY",
                    quantity=Decimal("10"),
                    stop_distance=Decimal("1.00"),
                    open_risk_amount=Decimal("10.00"),
                ),
                _evidence(
                    symbol="SPY",
                    quantity=Decimal("20"),
                    stop_distance=Decimal("1.00"),
                    open_risk_amount=Decimal("20.00"),
                ),
            ),
            candidate=_noop_candidate(),
        )


def test_matching_existing_positions_for_every_real_portfolio_position_is_admissible():
    """The positive case: `existing_positions` exactly covers every real
    SPY/QQQ position in `portfolio_snapshot`, and both `snapshot` and
    `portfolio_snapshot` agree on identity -- admitted normally."""
    portfolio = _portfolio_snapshot(
        positions=(
            Position(symbol="SPY", quantity=100.0, avg_entry_price=1.0, current_price=1.0),
            Position(symbol="QQQ", quantity=50.0, avg_entry_price=1.0, current_price=1.0),
        )
    )
    result = _evaluate(
        risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=100.0),
        portfolio_snapshot=portfolio,
        snapshot=_snapshot_for(portfolio),
        existing_positions=(
            _evidence(symbol="SPY"),
            _evidence(
                symbol="QQQ",
                quantity=Decimal("50"),
                stop_distance=Decimal("10.00"),
                open_risk_amount=Decimal("500.00"),
            ),
        ),
        candidate=_noop_candidate(),
    )
    assert result.findings == ()


def test_unsafe_portfolio_snapshot_model_copy_extra_field_bypass_is_rejected():
    bad_portfolio = _DEFAULT_PORTFOLIO_SNAPSHOT.model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_portfolio)
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=bad_portfolio,
            snapshot=_snapshot(),
            existing_positions=(),
            candidate=_noop_candidate(),
        )


def test_unsafe_portfolio_snapshot_nested_position_model_construct_bypass_is_rejected():
    """A bypassed nested Position smuggled into an otherwise real
    portfolio_snapshot must be caught by bottom-up reconstruction, not
    silently trusted."""
    honest = _PORTFOLIO_SNAPSHOT_SPY
    bad_position = Position.model_construct(
        symbol="SPY", quantity=0.0, avg_entry_price=100.0, current_price=100.0
    )
    bad_portfolio = honest.model_copy(update={"positions": (bad_position,)})
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=bad_portfolio,
            snapshot=_snapshot_for(honest),
            existing_positions=(_evidence(symbol="SPY"),),
            candidate=_noop_candidate(),
        )


def test_unsafe_portfolio_snapshot_model_construct_bypass_is_rejected():
    bad_portfolio = PortfolioSnapshot.model_construct(
        **(_DEFAULT_PORTFOLIO_SNAPSHOT.__dict__ | {"account_snapshot_identity": "0" * 64})
    )
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=bad_portfolio,
            snapshot=_snapshot(),
            existing_positions=(),
            candidate=_noop_candidate(),
        )


# --- nested AccountInfo bypass (independent-review remediation, Finding 1):
# a bypassed nested AccountInfo whose `equity` is a float/int subclass with
# an overridden __str__ must never let that overridden string reach
# Decimal(str(...)) -- bottom-up reconstruction of the nested AccountInfo
# must normalize `equity` back to a genuine primitive float first. json.dumps
# (used by PortfolioSnapshot's own account_snapshot_identity hash) reads the
# real underlying float value regardless of __str__/__repr__ overrides, so
# the identity self-check alone cannot catch this -- only bottom-up
# reconstruction of the nested AccountInfo can.


class _HostileEquityFloat(float):
    """Genuine float value 100000.0, but an overridden __str__/__repr__
    that would smuggle a wildly inflated string into Decimal(str(...)) if
    the nested AccountInfo were trusted as-is instead of reconstructed."""

    def __str__(self) -> str:
        return "999999999.00"

    def __repr__(self) -> str:
        return "999999999.00"


def _bad_portfolio_with_hostile_account_equity(hostile_equity: object) -> PortfolioSnapshot:
    honest = _DEFAULT_PORTFOLIO_SNAPSHOT
    bad_account = AccountInfo.model_construct(
        **(honest.account.__dict__ | {"equity": hostile_equity})
    )
    bad_portfolio = honest.model_copy(update={"account": bad_account})
    # The identity hash is computed over the real underlying numeric value
    # (json.dumps ignores __str__/__repr__ overrides), so a hostile-equity
    # bypass keeps a *matching* recomputed identity -- this is exactly what
    # makes the bypass dangerous: the self-consistency check alone cannot
    # catch it.
    assert bad_portfolio.account_snapshot_identity == honest.account_snapshot_identity
    return bad_portfolio


def test_nested_account_info_hostile_equity_bypass_with_matching_snapshot_is_rejected():
    """Reproduces the independent-review finding exactly: a
    model-constructed AccountInfo whose real underlying equity is
    100000.0 but whose __str__/__repr__ return an inflated value, paired
    with a SpyQqqOpenRiskSnapshot.account_equity crafted to match that
    same inflated string, would pass the equity cross-check (and silently
    inflate the cap, admitting a $2,000 candidate that strictly exceeds
    the real $1,500 cap) if the nested AccountInfo were trusted as-is
    instead of reconstructed bottom-up. Bottom-up reconstruction recovers
    the true equity, so the (now-disagreeing) attacker-supplied snapshot
    is instead rejected fail-closed rather than silently admitting the
    candidate."""
    claimed_str = "999999999.00"
    hostile_equity = _HostileEquityFloat(100_000.0)
    assert type(hostile_equity) is not float
    assert str(hostile_equity) == claimed_str
    bad_portfolio = _bad_portfolio_with_hostile_account_equity(hostile_equity)
    matching_snapshot = _snapshot(account_equity=Decimal(claimed_str))

    # $2,000 open risk strictly exceeds the real 1.5%-of-$100,000 = $1,500
    # cap -- if the hostile equity string were trusted instead, the cap
    # would be enormous and this candidate would be wrongly admitted.
    candidate = _evidence(
        symbol="SPY",
        quantity=Decimal("400"),
        stop_distance=Decimal("5.00"),
        open_risk_amount=Decimal("2000.00"),
    )

    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=bad_portfolio,
            snapshot=matching_snapshot,
            existing_positions=(),
            candidate=candidate,
        )


def test_nested_account_info_hostile_equity_bypass_under_cap_is_still_admissible():
    """The reconstruction defense must recover the *real* equity, not
    merely reject every hostile-equity bundle outright -- a candidate that
    genuinely fits under the real $1,500 cap must still be admitted."""
    bad_portfolio = _bad_portfolio_with_hostile_account_equity(_HostileEquityFloat(100_000.0))

    candidate = _evidence(
        symbol="SPY",
        quantity=Decimal("200"),
        stop_distance=Decimal("5.00"),
        open_risk_amount=Decimal("1000.00"),
    )

    result = _evaluate(
        risk_config=_risk_config(),
        portfolio_snapshot=bad_portfolio,
        snapshot=_snapshot(),
        existing_positions=(),
        candidate=candidate,
    )

    assert result.findings == ()


def test_unsafe_portfolio_snapshot_nested_account_extra_field_bypass_is_rejected():
    """A `model_copy(update=...)`-smuggled extra field on the nested
    AccountInfo (not merely a hostile-`__str__` equity) must also be
    caught by bottom-up reconstruction -- the same
    `_has_exact_declared_field_shape` defense already used for positions."""
    honest = _DEFAULT_PORTFOLIO_SNAPSHOT
    bad_account = honest.account.model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_account)
    bad_portfolio = honest.model_copy(update={"account": bad_account})

    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=bad_portfolio,
            snapshot=_snapshot(),
            existing_positions=(),
            candidate=_noop_candidate(),
        )


# --- unsafe bypasses must never reach capital math ---


def test_unsafe_risk_config_bypass_is_rejected():
    base = _risk_config()
    bad_config = RiskConfig.model_construct(**(base.model_dump() | {"kill_switch_enabled": False}))
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=bad_config,
            snapshot=_snapshot(),
            existing_positions=(),
            candidate=_noop_candidate(),
        )


def test_unsafe_risk_config_model_copy_extra_field_bypass_is_rejected():
    base = _risk_config()
    bad_config = base.model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_config)
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=bad_config,
            snapshot=_snapshot(),
            existing_positions=(),
            candidate=_noop_candidate(),
        )


def test_unsafe_existing_evidence_model_construct_bypass_is_rejected():
    bad_evidence = PositionStopRiskEvidence.model_construct(
        symbol="SPY",
        quantity=Decimal("100"),
        stop_distance=Decimal("5.00"),
        open_risk_amount=Decimal("1.00"),  # mismatched product
    )
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(),
            existing_positions=(bad_evidence,),
            candidate=_noop_candidate(),
        )


def test_unsafe_existing_evidence_model_copy_extra_field_bypass_is_rejected():
    bad_evidence = _evidence().model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_evidence)
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(),
            existing_positions=(bad_evidence,),
            candidate=_noop_candidate(),
        )


def test_unsafe_candidate_evidence_bypass_is_rejected():
    bad_evidence = PositionStopRiskEvidence.model_construct(
        symbol="QQQ",
        quantity=Decimal("100"),
        stop_distance=Decimal("5.00"),
        open_risk_amount=Decimal("999999.00"),
    )
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(),
            existing_positions=(),
            candidate=bad_evidence,
        )


def test_unsafe_snapshot_model_construct_bypass_is_rejected():
    good = _snapshot()
    bad_snapshot = SpyQqqOpenRiskSnapshot.model_construct(
        **(good.__dict__ | {"account_equity": Decimal("999999999.00")})
    )
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=bad_snapshot,
            existing_positions=(),
            candidate=_noop_candidate(),
        )


def test_unsafe_snapshot_model_copy_extra_field_bypass_is_rejected():
    bad_snapshot = _snapshot().model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_snapshot)
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=bad_snapshot,
            existing_positions=(),
            candidate=_noop_candidate(),
        )


def test_unsafe_snapshot_nested_entry_risk_model_construct_bypass_is_rejected():
    """A bypassed nested SpyQqqEntryRiskEvidence smuggled into an otherwise
    real snapshot must still fail the snapshot's own recomputed identity
    check on reconstruction, since it changes the entry's content without
    updating the snapshot's own recorded snapshot_identity."""
    bad_entry = SpyQqqEntryRiskEvidence.model_construct(
        entry_reservation_id="er-bad",
        symbol="SPY",
        state="RESERVED",
        original_risk_amount=Decimal("999999.00"),
        money_scale=2,
    )
    good = _snapshot()
    bad_snapshot = SpyQqqOpenRiskSnapshot.model_construct(
        **(good.__dict__ | {"active_entry_risk": (bad_entry,)})
    )
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=bad_snapshot,
            existing_positions=(),
            candidate=_noop_candidate(),
        )


def test_snapshot_with_duplicate_active_entry_risk_ids_smuggled_via_bypass_is_rejected():
    good_entry = _entry_risk(entry_reservation_id="er-1", symbol="SPY")
    good = _snapshot(active_entry_risk=(good_entry,))
    bad_snapshot = SpyQqqOpenRiskSnapshot.model_construct(
        **(good.__dict__ | {"active_entry_risk": (good_entry, good_entry)})
    )
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=bad_snapshot,
            existing_positions=(),
            candidate=_noop_candidate(),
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
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(account_equity=hostile),
            existing_positions=(),
            candidate=_noop_candidate(),
        )


@pytest.mark.parametrize("hostile", [Decimal("1E+1000000000"), Decimal("1E-1000000000")])
@pytest.mark.parametrize("field_name", ["quantity", "stop_distance", "open_risk_amount"])
def test_hostile_exponent_existing_evidence_field_is_rejected_before_exact_arithmetic(
    monkeypatch, field_name, hostile
):
    bad_evidence = _evidence().model_copy(update={field_name: hostile})
    _forbid_exact_arithmetic(monkeypatch)
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(),
            existing_positions=(bad_evidence,),
            candidate=_noop_candidate(),
        )


@pytest.mark.parametrize("hostile", [Decimal("1E+1000000000"), Decimal("1E-1000000000")])
@pytest.mark.parametrize("field_name", ["quantity", "stop_distance", "open_risk_amount"])
def test_hostile_exponent_candidate_evidence_field_is_rejected_before_exact_arithmetic(
    monkeypatch, field_name, hostile
):
    bad_evidence = _evidence(symbol="QQQ").model_copy(update={field_name: hostile})
    _forbid_exact_arithmetic(monkeypatch)
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(),
            existing_positions=(),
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
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(),
            existing_positions=(bad_evidence,),
            candidate=_noop_candidate(),
        )


def test_decimal_subclass_account_equity_is_rejected(monkeypatch):
    hostile_subclass = _HostileDecimalSubclass("1E+1000000000")
    assert type(hostile_subclass) is not Decimal
    _forbid_exact_arithmetic(monkeypatch)
    with pytest.raises(SpyQqqOpenRiskInputError):
        _evaluate(
            risk_config=_risk_config(),
            snapshot=_snapshot(account_equity=hostile_subclass),
            existing_positions=(),
            candidate=_noop_candidate(),
        )


# --- hostile ambient Decimal context ---


def test_evaluate_is_exact_under_low_precision_trapping_context():
    portfolio = _portfolio_snapshot_with_position("SPY", 123.456)
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.InvalidOperation] = True
        result = _evaluate(
            risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
            portfolio_snapshot=portfolio,
            snapshot=_snapshot_for(portfolio),
            existing_positions=(
                _evidence(
                    symbol="SPY",
                    open_risk_amount=Decimal("1234.56"),
                    quantity=Decimal("123.456"),
                    stop_distance=Decimal("10.00"),
                ),
            ),
            candidate=_noop_candidate(),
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
    portfolio = _portfolio_snapshot_with_position("SPY", 300.0)

    def _run() -> SpyQqqOpenRiskResult:
        return _evaluate(
            risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.5),
            portfolio_snapshot=portfolio,
            snapshot=_snapshot_for(portfolio),
            existing_positions=(
                _evidence(
                    symbol="SPY",
                    open_risk_amount=Decimal("1500.00"),
                    quantity=Decimal("300"),
                    stop_distance=Decimal("5.00"),
                ),
            ),
            candidate=_noop_candidate(),
        )

    baseline = _run()
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = rounding
        hostile = _run()
    assert hostile.findings == baseline.findings == ()


def test_evaluate_is_correct_with_every_decimal_trap_enabled():
    portfolio = _portfolio_snapshot_with_position("SPY", 220.0)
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
        result = _evaluate(
            risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=1.0),
            portfolio_snapshot=portfolio,
            snapshot=_snapshot_for(portfolio),
            existing_positions=(
                _evidence(
                    symbol="SPY",
                    open_risk_amount=Decimal("1100.00"),
                    quantity=Decimal("220"),
                    stop_distance=Decimal("5.00"),
                ),
            ),
            candidate=_noop_candidate(),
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
    result = _require(
        risk_config=_risk_config(),
        snapshot=_snapshot(),
        existing_positions=(),
        candidate=_noop_candidate(),
    )
    assert result.findings == ()


def test_require_raises_violation_error_with_result_attached():
    portfolio = _portfolio_snapshot_with_position("SPY", 100.0)
    with pytest.raises(SpyQqqOpenRiskViolationError) as excinfo:
        _require(
            risk_config=_risk_config(spy_qqq_combined_open_risk_max_pct=0.0),
            portfolio_snapshot=portfolio,
            snapshot=_snapshot_for(portfolio),
            existing_positions=(_evidence(symbol="SPY"),),
            candidate=_noop_candidate(),
        )
    assert (
        excinfo.value.result.findings[0].kind
        == SpyQqqOpenRiskFindingKind.SPY_QQQ_COMBINED_OPEN_RISK_CAP_EXCEEDED
    )
