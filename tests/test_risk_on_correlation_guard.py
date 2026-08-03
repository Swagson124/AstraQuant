"""Phase 7 policy-fast slice: pure risk-on correlation-rule evaluator.

evaluate_risk_on_correlation/require_risk_on_correlation decide only
whether a candidate's ENTER_LONG action for a symbol in
RiskConfig.risk_on_symbols must be blocked because SPY and QQQ are both
currently committed long -- a real broker Position, or an active
(non-terminal) entry-reservation obligation still pending fill.
Everything else (sizing, ATR, notional caps, open risk, daily loss,
drawdown, kill switch, orchestration, production invocation) is out of
scope.

Independent review remediation: this evaluator now consumes a coherent
``PortfolioSnapshot``/``ExposureLedgerSnapshot`` pair (bound by
``account_snapshot_identity``) instead of caller-assembled
``current_positions``/``active_entry_obligations`` tuples, so a caller can
no longer independently omit a real active reservation without a
structural mismatch/rejection.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from tradebot.core.config import RiskConfig
from tradebot.core.exposure_ledger import (
    EXPOSURE_LEDGER_SCHEMA_VERSION,
    EntryExposureObligation,
    ExposureLedgerSnapshot,
    compute_exposure_ledger_snapshot_identity,
)
from tradebot.core.models import AccountInfo, Position, SignalAction
from tradebot.core.portfolio_snapshot import (
    BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    AccountExclusivityEvidence,
    LocalPositionQuantity,
    PortfolioSnapshot,
    compute_account_snapshot_identity,
)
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
STARTED_AT = datetime(2026, 8, 2, 11, 59, tzinfo=UTC)
COMPLETED_AT = STARTED_AT + (EVALUATED_AT - STARTED_AT)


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


def _obligation(**overrides: object) -> EntryExposureObligation:
    values: dict[str, object] = {
        "entry_reservation_id": "res-1",
        "symbol": "SPY",
        "state": "RESERVED",
        "original_notional": Decimal("100.00"),
        "money_scale": 2,
        "validation_revision": 0,
        "claimed_client_order_id": None,
    }
    values.update(overrides)
    return EntryExposureObligation(**values)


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


def _exposure_ledger_snapshot(
    *,
    account_snapshot_identity: str,
    entry_obligations: tuple[EntryExposureObligation, ...] = (),
) -> ExposureLedgerSnapshot:
    entry_obligations = tuple(
        sorted(entry_obligations, key=lambda obligation: obligation.entry_reservation_id)
    )
    account_equity = Decimal("100000.00")
    gross_position_notional = Decimal("0")
    reserved_entry_notional = sum(
        (obligation.original_notional for obligation in entry_obligations), Decimal("0")
    )
    gross_committed_notional = gross_position_notional + reserved_entry_notional
    identity = compute_exposure_ledger_snapshot_identity(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity=account_snapshot_identity,
        account_currency="USD",
        account_equity=account_equity,
        positions=(),
        entry_obligations=entry_obligations,
        gross_position_notional=gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=EVALUATED_AT,
    )
    return ExposureLedgerSnapshot(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity=account_snapshot_identity,
        account_currency="USD",
        account_equity=account_equity,
        positions=(),
        entry_obligations=entry_obligations,
        gross_position_notional=gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=EVALUATED_AT,
        exposure_ledger_snapshot_identity=identity,
    )


_DEFAULT_EXPOSURE_LEDGER_SNAPSHOT = _exposure_ledger_snapshot(
    account_snapshot_identity=_DEFAULT_PORTFOLIO_SNAPSHOT.account_snapshot_identity
)


def _snapshots(
    *,
    positions: tuple[Position, ...] = (),
    entry_obligations: tuple[EntryExposureObligation, ...] = (),
) -> tuple[PortfolioSnapshot, ExposureLedgerSnapshot]:
    """Builds one mutually-agreeing (same account_snapshot_identity)
    PortfolioSnapshot/ExposureLedgerSnapshot pair from raw positions/
    obligations -- the pairing the new identity cross-check requires."""
    portfolio_snapshot = _portfolio_snapshot(positions=positions)
    exposure_ledger_snapshot = _exposure_ledger_snapshot(
        account_snapshot_identity=portfolio_snapshot.account_snapshot_identity,
        entry_obligations=entry_obligations,
    )
    return portfolio_snapshot, exposure_ledger_snapshot


def _evaluate(
    *,
    risk_config: RiskConfig,
    candidate_symbol: str,
    candidate_action: SignalAction,
    current_positions: tuple[Position, ...] = (),
    active_entry_obligations: tuple[EntryExposureObligation, ...] = (),
    portfolio_snapshot: PortfolioSnapshot | None = None,
    exposure_ledger_snapshot: ExposureLedgerSnapshot | None = None,
) -> RiskOnCorrelationResult:
    if portfolio_snapshot is None or exposure_ledger_snapshot is None:
        derived_portfolio, derived_ledger = _snapshots(
            positions=current_positions, entry_obligations=active_entry_obligations
        )
        if portfolio_snapshot is None:
            portfolio_snapshot = derived_portfolio
        if exposure_ledger_snapshot is None:
            exposure_ledger_snapshot = derived_ledger
    return evaluate_risk_on_correlation(
        risk_config=risk_config,
        portfolio_snapshot=portfolio_snapshot,
        exposure_ledger_snapshot=exposure_ledger_snapshot,
        candidate_symbol=candidate_symbol,
        candidate_action=candidate_action,
    )


def _require(
    *,
    risk_config: RiskConfig,
    candidate_symbol: str,
    candidate_action: SignalAction,
    current_positions: tuple[Position, ...] = (),
    active_entry_obligations: tuple[EntryExposureObligation, ...] = (),
    portfolio_snapshot: PortfolioSnapshot | None = None,
    exposure_ledger_snapshot: ExposureLedgerSnapshot | None = None,
) -> RiskOnCorrelationResult:
    if portfolio_snapshot is None or exposure_ledger_snapshot is None:
        derived_portfolio, derived_ledger = _snapshots(
            positions=current_positions, entry_obligations=active_entry_obligations
        )
        if portfolio_snapshot is None:
            portfolio_snapshot = derived_portfolio
        if exposure_ledger_snapshot is None:
            exposure_ledger_snapshot = derived_ledger
    return require_risk_on_correlation(
        risk_config=risk_config,
        portfolio_snapshot=portfolio_snapshot,
        exposure_ledger_snapshot=exposure_ledger_snapshot,
        candidate_symbol=candidate_symbol,
        candidate_action=candidate_action,
    )


# --- the core blocking case ---


def test_both_long_blocks_enter_long_on_default_risk_on_symbol():
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=_both_long(),
        active_entry_obligations=(),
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
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=_both_long(),
        active_entry_obligations=(),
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
        result = _evaluate(
            risk_config=_risk_config(),
            current_positions=_both_long(),
            active_entry_obligations=(),
            candidate_symbol=symbol,
            candidate_action=SignalAction.ENTER_LONG,
        )
        assert result.findings == ()


# --- no-op cases: not both long ---


def test_spy_flat_does_not_block():
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=(_position(symbol="QQQ", quantity=50.0),),
        active_entry_obligations=(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


def test_qqq_flat_does_not_block():
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=(_position(symbol="SPY", quantity=100.0),),
        active_entry_obligations=(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


def test_no_positions_at_all_does_not_block():
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=(),
        active_entry_obligations=(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


def test_spy_short_qqq_long_does_not_block():
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=(
            _position(symbol="SPY", quantity=-100.0),
            _position(symbol="QQQ", quantity=50.0),
        ),
        active_entry_obligations=(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


def test_both_short_does_not_block():
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=(
            _position(symbol="SPY", quantity=-100.0),
            _position(symbol="QQQ", quantity=-50.0),
        ),
        active_entry_obligations=(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


# --- shorts / exits: the rule only blocks additional LONG exposure ---


def test_both_long_does_not_block_enter_short():
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=_both_long(),
        active_entry_obligations=(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_SHORT,
    )
    assert result.findings == ()


def test_both_long_does_not_block_exit_long():
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=_both_long(),
        active_entry_obligations=(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.EXIT_LONG,
    )
    assert result.findings == ()


def test_both_long_does_not_block_exit_short():
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=_both_long(),
        active_entry_obligations=(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.EXIT_SHORT,
    )
    assert result.findings == ()


# --- configurable risk_on_symbols set ---


def test_expanded_risk_on_symbols_blocks_gld_too():
    config = _risk_config(risk_on_symbols=("BTC/USD", "GLD"))
    result = _evaluate(
        risk_config=config,
        current_positions=_both_long(),
        active_entry_obligations=(),
        candidate_symbol="GLD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert len(result.findings) == 1


def test_empty_risk_on_symbols_is_rejected_at_config_construction():
    """RiskConfig itself must never admit an empty risk_on_symbols -- that
    would silently disable the correlation rule entirely (Phase 7 policy-
    fast remediation, config hardening)."""
    with pytest.raises(ValidationError):
        _risk_config(risk_on_symbols=())


def test_bypassed_empty_risk_on_symbols_is_rejected_fail_closed_not_treated_as_noop():
    """Even a model_construct bypass smuggling an empty risk_on_symbols past
    ordinary validation must be rejected fail-closed by this evaluator's own
    canonical reconstruction -- never silently treated as "no risk-on
    symbols configured, so nothing to block"."""
    bypassed = RiskConfig.model_construct(**(_risk_config().model_dump() | {"risk_on_symbols": ()}))
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=bypassed,
            current_positions=_both_long(),
            active_entry_obligations=(),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


# --- conservative committed-long stance: active entry obligations ---


def test_spy_position_plus_qqq_pending_entry_obligation_blocks():
    """SPY broker-long plus an active, still-pending QQQ long entry
    reservation (no broker Position yet) must be treated as both being
    committed long -- a position alone is insufficient evidence."""
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=(_position(symbol="SPY", quantity=100.0),),
        active_entry_obligations=(_obligation(entry_reservation_id="res-qqq", symbol="QQQ"),),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert len(result.findings) == 1
    assert result.findings[0].kind == RiskOnCorrelationFindingKind.RISK_ON_CORRELATION_BLOCKED


def test_both_pending_entry_obligations_with_no_positions_at_all_blocks():
    """Neither SPY nor QQQ has a broker Position yet, but both have an
    active, still-pending long entry reservation -- this must still count
    as both being committed long."""
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=(),
        active_entry_obligations=(
            _obligation(entry_reservation_id="res-spy", symbol="SPY"),
            _obligation(entry_reservation_id="res-qqq", symbol="QQQ"),
        ),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert len(result.findings) == 1


@pytest.mark.parametrize(
    "state",
    ["RESERVED", "CLAIMED", "SUBMITTED", "PARTIALLY_FILLED", "UNCONFIRMED", "CANCELLATION_PENDING"],
)
def test_every_active_obligation_state_counts_as_committed_long(state):
    claimed_fields: dict[str, object] = {}
    if state != "RESERVED":
        claimed_fields = {"claimed_client_order_id": "coid-1"}
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=(_position(symbol="SPY", quantity=100.0),),
        active_entry_obligations=(
            _obligation(
                entry_reservation_id="res-qqq", symbol="QQQ", state=state, **claimed_fields
            ),
        ),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert len(result.findings) == 1


def test_obligation_for_unrelated_symbol_does_not_block():
    """An active entry obligation for a symbol other than SPY/QQQ (e.g. a
    pending BTC/USD entry itself) is irrelevant to this rule's stance
    determination -- a documented no-op, not an error."""
    result = _evaluate(
        risk_config=_risk_config(),
        current_positions=(_position(symbol="SPY", quantity=100.0),),
        active_entry_obligations=(_obligation(entry_reservation_id="res-btc", symbol="BTC/USD"),),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


def test_terminal_filled_obligation_is_rejected_fail_closed():
    """FILLED means a real Position now exists and must be supplied there
    instead -- a caller smuggling a terminal obligation in as if it were
    still active is rejected, not silently ignored or silently trusted."""
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            current_positions=(_position(symbol="SPY", quantity=100.0),),
            active_entry_obligations=(
                _obligation(
                    entry_reservation_id="res-qqq",
                    symbol="QQQ",
                    state="FILLED",
                    claimed_client_order_id="coid-1",
                ),
            ),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_terminal_released_obligation_is_rejected_fail_closed():
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            current_positions=(_position(symbol="SPY", quantity=100.0),),
            active_entry_obligations=(
                _obligation(entry_reservation_id="res-qqq", symbol="QQQ", state="RELEASED"),
            ),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_duplicate_claimed_client_order_id_in_active_entry_obligations_is_rejected():
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            current_positions=(),
            active_entry_obligations=(
                _obligation(
                    entry_reservation_id="res-1",
                    symbol="SPY",
                    state="CLAIMED",
                    claimed_client_order_id="coid-shared",
                ),
                _obligation(
                    entry_reservation_id="res-2",
                    symbol="QQQ",
                    state="CLAIMED",
                    claimed_client_order_id="coid-shared",
                ),
            ),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_unsafe_obligation_model_construct_bypass_is_rejected():
    bad_obligation = EntryExposureObligation.model_construct(
        entry_reservation_id="res-bad",
        symbol="QQQ",
        state="RESERVED",
        original_notional=object(),
        money_scale=2,
        validation_revision=0,
        claimed_client_order_id=None,
    )
    portfolio_snapshot, honest_ledger = _snapshots(
        positions=(_position(symbol="SPY", quantity=100.0),)
    )
    bad_ledger = ExposureLedgerSnapshot.model_construct(
        **{**honest_ledger.__dict__, "entry_obligations": (bad_obligation,)}
    )
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=portfolio_snapshot,
            exposure_ledger_snapshot=bad_ledger,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_unsafe_obligation_model_copy_extra_field_bypass_is_rejected():
    bad_obligation = _obligation(symbol="QQQ").model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_obligation)
    portfolio_snapshot, honest_ledger = _snapshots(
        positions=(_position(symbol="SPY", quantity=100.0),)
    )
    bad_ledger = honest_ledger.model_copy(update={"entry_obligations": (bad_obligation,)})
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=portfolio_snapshot,
            exposure_ledger_snapshot=bad_ledger,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_duplicate_entry_reservation_id_smuggled_via_bypass_is_rejected():
    """A genuine duplicate entry_reservation_id is already rejected by
    ExposureLedgerSnapshot's own construction-time validator -- proven here
    via a model_construct bypass that skips that validator entirely, so
    this module's own bottom-up reconstruction is what catches it."""
    good_obligation = _obligation(entry_reservation_id="res-dup", symbol="SPY")
    portfolio_snapshot, honest_ledger = _snapshots(positions=())
    bad_ledger = ExposureLedgerSnapshot.model_construct(
        **{**honest_ledger.__dict__, "entry_obligations": (good_obligation, good_obligation)}
    )
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=portfolio_snapshot,
            exposure_ledger_snapshot=bad_ledger,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


# --- completeness/identity cross-check (Independent review remediation) ---


def test_exposure_ledger_snapshot_account_snapshot_identity_disagreement_is_rejected():
    """A caller can no longer independently supply an exposure_ledger_snapshot
    bound to a different account read than portfolio_snapshot -- e.g.
    silently omitting a real active QQQ reservation while claiming it came
    from the same evidence."""
    portfolio_snapshot = _portfolio_snapshot(positions=_both_long())
    mismatched_ledger = _exposure_ledger_snapshot(account_snapshot_identity="c" * 64)
    with pytest.raises(RiskOnCorrelationInputError, match="account_snapshot_identity"):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=portfolio_snapshot,
            exposure_ledger_snapshot=mismatched_ledger,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_unsafe_portfolio_snapshot_model_copy_extra_field_bypass_is_rejected():
    bad_portfolio = _DEFAULT_PORTFOLIO_SNAPSHOT.model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_portfolio)
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=bad_portfolio,
            exposure_ledger_snapshot=_DEFAULT_EXPOSURE_LEDGER_SNAPSHOT,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_unsafe_portfolio_snapshot_nested_position_model_construct_bypass_is_rejected():
    honest_portfolio, honest_ledger = _snapshots(positions=(_position(symbol="SPY"),))
    bad_position = Position.model_construct(
        symbol="SPY", quantity=0.0, avg_entry_price=100.0, current_price=100.0
    )
    bad_portfolio = honest_portfolio.model_copy(update={"positions": (bad_position,)})
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=bad_portfolio,
            exposure_ledger_snapshot=honest_ledger,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_duplicate_symbol_in_portfolio_positions_is_rejected():
    """PortfolioSnapshot itself does not forbid a duplicate position
    symbol; this module's own reconstruction does."""
    honest_portfolio, honest_ledger = _snapshots(
        positions=(_position(symbol="SPY", quantity=10.0),)
    )
    duplicated = (
        _position(symbol="SPY", quantity=10.0),
        _position(symbol="SPY", quantity=20.0, avg_entry_price=401.0),
    )
    bad_portfolio = honest_portfolio.model_copy(update={"positions": duplicated})
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=bad_portfolio,
            exposure_ledger_snapshot=honest_ledger,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_matching_portfolio_and_ledger_evidence_is_admissible():
    """The positive case: portfolio_snapshot and exposure_ledger_snapshot
    agree on identity, and both are consumed normally."""
    portfolio_snapshot, exposure_ledger_snapshot = _snapshots(
        positions=_both_long(),
        entry_obligations=(_obligation(entry_reservation_id="res-1", symbol="BTC/USD"),),
    )
    result = _evaluate(
        risk_config=_risk_config(),
        portfolio_snapshot=portfolio_snapshot,
        exposure_ledger_snapshot=exposure_ledger_snapshot,
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert len(result.findings) == 1


# --- fail-closed input validation ---


def test_non_risk_config_is_rejected():
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config={"risk_on_symbols": ("BTC/USD",)},
            current_positions=(),
            active_entry_obligations=(),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_portfolio_snapshot_must_be_a_portfolio_snapshot_instance():
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config=_risk_config(),
            portfolio_snapshot={"positions": ()},
            exposure_ledger_snapshot=_DEFAULT_EXPOSURE_LEDGER_SNAPSHOT,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_exposure_ledger_snapshot_must_be_an_exposure_ledger_snapshot_instance():
    with pytest.raises(RiskOnCorrelationInputError):
        evaluate_risk_on_correlation(
            risk_config=_risk_config(),
            portfolio_snapshot=_DEFAULT_PORTFOLIO_SNAPSHOT,
            exposure_ledger_snapshot={"entry_obligations": ()},
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


@pytest.mark.parametrize("bad_symbol", ["", "   ", " BTC/USD", "BTC/USD ", 123, None])
def test_invalid_candidate_symbol_is_rejected(bad_symbol):
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            current_positions=_both_long(),
            active_entry_obligations=(),
            candidate_symbol=bad_symbol,
            candidate_action=SignalAction.ENTER_LONG,
        )


@pytest.mark.parametrize("bad_action", ["enter_long", "ENTER_LONG", 1, None])
def test_invalid_candidate_action_is_rejected(bad_action):
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            current_positions=_both_long(),
            active_entry_obligations=(),
            candidate_symbol="BTC/USD",
            candidate_action=bad_action,
        )


# --- unsafe bypasses must never reach the decision ---


def test_unsafe_risk_config_bypass_is_rejected():
    base = _risk_config()
    bad_config = RiskConfig.model_construct(**(base.model_dump() | {"kill_switch_enabled": False}))
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=bad_config,
            current_positions=_both_long(),
            active_entry_obligations=(),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_unsafe_risk_config_model_copy_extra_field_bypass_is_rejected():
    base = _risk_config()
    bad_config = base.model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_config)
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=bad_config,
            current_positions=_both_long(),
            active_entry_obligations=(),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_unsafe_position_model_construct_bypass_is_rejected():
    bad_position = Position.model_construct(
        symbol="SPY", quantity=0.0, avg_entry_price=100.0, current_price=100.0
    )
    honest_portfolio, honest_ledger = _snapshots(
        positions=(_position(symbol="QQQ", quantity=50.0),)
    )
    bad_portfolio = honest_portfolio.model_copy(
        update={"positions": (bad_position, _position(symbol="QQQ", quantity=50.0))}
    )
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=bad_portfolio,
            exposure_ledger_snapshot=honest_ledger,
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )


def test_unsafe_position_model_copy_extra_field_bypass_is_rejected():
    bad_position = _position().model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_position)
    honest_portfolio, honest_ledger = _snapshots(
        positions=(_position(symbol="QQQ", quantity=50.0),)
    )
    bad_portfolio = honest_portfolio.model_copy(
        update={"positions": (bad_position, _position(symbol="QQQ", quantity=50.0))}
    )
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=bad_portfolio,
            exposure_ledger_snapshot=honest_ledger,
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
    honest_portfolio, honest_ledger = _snapshots(
        positions=(_position(symbol="QQQ", quantity=50.0),)
    )
    bad_portfolio = honest_portfolio.model_copy(
        update={"positions": (bad_position, _position(symbol="QQQ", quantity=50.0))}
    )
    with pytest.raises(RiskOnCorrelationInputError):
        _evaluate(
            risk_config=_risk_config(),
            portfolio_snapshot=bad_portfolio,
            exposure_ledger_snapshot=honest_ledger,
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
    result = _require(
        risk_config=_risk_config(),
        current_positions=(),
        active_entry_obligations=(),
        candidate_symbol="BTC/USD",
        candidate_action=SignalAction.ENTER_LONG,
    )
    assert result.findings == ()


def test_require_raises_violation_error_with_result_attached():
    with pytest.raises(RiskOnCorrelationViolationError) as excinfo:
        _require(
            risk_config=_risk_config(),
            current_positions=_both_long(),
            active_entry_obligations=(),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )
    assert (
        excinfo.value.result.findings[0].kind
        == RiskOnCorrelationFindingKind.RISK_ON_CORRELATION_BLOCKED
    )


def test_require_blocks_using_pending_entry_obligation_evidence_too():
    with pytest.raises(RiskOnCorrelationViolationError):
        _require(
            risk_config=_risk_config(),
            current_positions=(_position(symbol="SPY", quantity=100.0),),
            active_entry_obligations=(_obligation(entry_reservation_id="res-qqq", symbol="QQQ"),),
            candidate_symbol="BTC/USD",
            candidate_action=SignalAction.ENTER_LONG,
        )
