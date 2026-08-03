"""Pure, zero-I/O tests for execution.coherent_risk_evidence_bundle.
CoherentRiskEvidenceBundle (Phase 7B Slice 14, Task 4). Every input DTO is
constructed directly by hand — no SQLite, no broker, no adapters."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from pydantic import ValidationError

from tradebot.core.config import DEFAULT_CONFIG_DIR, RiskConfig, load_risk_config
from tradebot.core.exposure_ledger import (
    EXPOSURE_LEDGER_SCHEMA_VERSION,
    EntryExposureObligation,
    ExposureLedgerSnapshot,
    SymbolExposure,
    compute_exposure_ledger_snapshot_identity,
)
from tradebot.core.identity import build_trigger_key_for_signal
from tradebot.core.models import (
    AccountInfo,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    SignalAction,
    TimeInForce,
)
from tradebot.core.portfolio_snapshot import (
    BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    AccountExclusivityEvidence,
    PortfolioSnapshot,
    compute_account_snapshot_identity,
)
from tradebot.core.spy_qqq_open_risk_evidence import (
    SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
    SpyQqqEntryRiskEvidence,
    SpyQqqOpenRiskSnapshot,
    compute_spy_qqq_open_risk_snapshot_identity,
)
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.coherent_risk_evidence_bundle import CoherentRiskEvidenceBundle
from tradebot.execution.risk_policy_adapter import PersistedRiskPolicyEvidence
from tradebot.execution.signal_envelope_adapter import PersistedSignalEnvelopeEvidence
from tradebot.risk.policy_authority import build_canonical_policy

TIMEFRAME = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN)
BAR_START = datetime(2026, 7, 20, 14, 15, tzinfo=UTC)
BAR_END = datetime(2026, 7, 20, 14, 30, tzinfo=UTC)
STRATEGY_ID = "spy_mean_reversion"
SYMBOL = "SPY"
ACTION = SignalAction.ENTER_LONG
TRIGGER_KEY = build_trigger_key_for_signal(STRATEGY_ID, SYMBOL, ACTION.value, BAR_END)

STARTED_AT = datetime(2026, 8, 2, 12, 0, tzinfo=UTC)
COMPLETED_AT = STARTED_AT + timedelta(seconds=1)
EVALUATED_AT = STARTED_AT + timedelta(seconds=2)


# --- pure fixture builders ---


def _account(**overrides) -> AccountInfo:
    defaults = dict(
        account_id="acct-1",
        is_active=True,
        is_trading_blocked=False,
        currency="USD",
        cash=100_000.0,
        equity=100_000.0,
        buying_power=100_000.0,
    )
    defaults.update(overrides)
    return AccountInfo(**defaults)


def _order(**overrides) -> Order:
    defaults = dict(
        client_order_id="tb-1",
        symbol=SYMBOL,
        side=OrderSide.BUY,
        quantity=10.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        status=OrderStatus.SUBMITTED,
        broker_order_id="broker-1",
    )
    defaults.update(overrides)
    return Order(**defaults)


def _portfolio_snapshot(**overrides) -> PortfolioSnapshot:
    account = overrides.pop("account", _account())
    nonterminal_orders = overrides.pop("nonterminal_orders", (_order(),))
    identity = compute_account_snapshot_identity(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=STARTED_AT,
        assembly_completed_at=COMPLETED_AT,
        is_coherent=True,
        retry_count=1,
        account=account,
        positions=(),
        broker_open_orders=(),
    )
    defaults = dict(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=STARTED_AT,
        assembly_completed_at=COMPLETED_AT,
        is_coherent=True,
        retry_count=1,
        account=account,
        positions=(),
        broker_open_orders=(),
        nonterminal_orders=nonterminal_orders,
        integrity_flags=(),
        account_exclusivity=AccountExclusivityEvidence(
            broker_open_client_order_ids=(),
            journal_known_broker_open_client_order_ids=(),
            local_positions=(),
        ),
        account_snapshot_identity=identity,
    )
    defaults.update(overrides)
    return PortfolioSnapshot(**defaults)


def _policy_evidence(**overrides) -> PersistedRiskPolicyEvidence:
    canonical = build_canonical_policy(load_risk_config(DEFAULT_CONFIG_DIR), evaluator_version=1)
    defaults = dict(
        trigger_key=TRIGGER_KEY,
        policy_hash=canonical.policy_hash,
        schema_version=canonical.schema_version,
        evaluator_version=canonical.evaluator_version,
        risk_config=canonical.risk_config,
        canonical_policy_json=canonical.canonical_policy_json,
        first_recorded_at=STARTED_AT,
    )
    defaults.update(overrides)
    return PersistedRiskPolicyEvidence(**defaults)


def _envelope_evidence(
    *, policy_hash: str | None = None, **overrides
) -> PersistedSignalEnvelopeEvidence:
    canonical = build_canonical_policy(load_risk_config(DEFAULT_CONFIG_DIR), evaluator_version=1)
    payload = {
        "schema_version": 1,
        "strategy_id": STRATEGY_ID,
        "symbol": SYMBOL,
        "timeframe": {
            "amount": TIMEFRAME.amount,
            "unit": TIMEFRAME.unit.value,
            "anchor": TIMEFRAME.anchor.value,
        },
        "action": ACTION.value,
        "decision_time": BAR_END.isoformat(),
        "reason": "unit test signal",
    }
    payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    payload_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
    defaults = dict(
        trigger_key=TRIGGER_KEY,
        trigger_id=f"trg-id-{TRIGGER_KEY}",
        trigger_type="strategy_signal",
        envelope_schema_version=1,
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        action=ACTION,
        decision_time=BAR_END,
        timeframe=TIMEFRAME,
        source_bar_identity="bar-" + "a" * 64,
        payload_json=payload_json,
        payload_hash=payload_hash,
        policy_hash=policy_hash or canonical.policy_hash,
        economic_expiry_at=BAR_END + timedelta(hours=1),
        trigger_created_at=BAR_END,
        recorded_at=BAR_END,
    )
    defaults.update(overrides)
    return PersistedSignalEnvelopeEvidence(**defaults)


def _obligation(**overrides) -> EntryExposureObligation:
    defaults = dict(
        entry_reservation_id="er-1",
        symbol=SYMBOL,
        state="RESERVED",
        original_notional=Decimal("1000.00"),
        money_scale=2,
        validation_revision=0,
        claimed_client_order_id=None,
    )
    defaults.update(overrides)
    return EntryExposureObligation(**defaults)


def _symbol_exposure(**overrides) -> SymbolExposure:
    defaults = dict(
        symbol=SYMBOL,
        position_notional=Decimal("0"),
        reserved_notional=Decimal("1000.00"),
        total_notional=Decimal("1000.00"),
    )
    defaults.update(overrides)
    return SymbolExposure(**defaults)


def _exposure_ledger_snapshot(
    *, account_snapshot_identity: str, **overrides
) -> ExposureLedgerSnapshot:
    positions = overrides.pop("positions", (_symbol_exposure(),))
    entry_obligations = overrides.pop("entry_obligations", (_obligation(),))
    computed_at = overrides.pop("computed_at", EVALUATED_AT)
    gross_position_notional = overrides.pop("gross_position_notional", Decimal("0"))
    reserved_entry_notional = overrides.pop("reserved_entry_notional", Decimal("1000.00"))
    gross_committed_notional = overrides.pop("gross_committed_notional", Decimal("1000.00"))
    identity = compute_exposure_ledger_snapshot_identity(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity=account_snapshot_identity,
        account_currency="USD",
        account_equity=Decimal("100000.00"),
        positions=positions,
        entry_obligations=entry_obligations,
        gross_position_notional=gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=computed_at,
    )
    return ExposureLedgerSnapshot(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity=account_snapshot_identity,
        account_currency="USD",
        account_equity=Decimal("100000.00"),
        positions=positions,
        entry_obligations=entry_obligations,
        gross_position_notional=gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=computed_at,
        exposure_ledger_snapshot_identity=identity,
    )


def _spy_qqq_entry_risk(**overrides) -> SpyQqqEntryRiskEvidence:
    defaults = dict(
        entry_reservation_id="er-1",
        symbol=SYMBOL,
        state="RESERVED",
        original_risk_amount=Decimal("450.00"),
        money_scale=2,
    )
    defaults.update(overrides)
    return SpyQqqEntryRiskEvidence(**defaults)


def _spy_qqq_open_risk_snapshot(
    *, account_snapshot_identity: str, **overrides
) -> SpyQqqOpenRiskSnapshot:
    account_equity = overrides.pop("account_equity", Decimal("100000.00"))
    active_entry_risk = overrides.pop("active_entry_risk", (_spy_qqq_entry_risk(),))
    computed_at = overrides.pop("computed_at", EVALUATED_AT)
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


def _mutually_agreeing_bundle_kwargs() -> dict:
    portfolio_snapshot = _portfolio_snapshot()
    return dict(
        trigger_key=TRIGGER_KEY,
        evaluated_at=EVALUATED_AT,
        portfolio_snapshot=portfolio_snapshot,
        policy_evidence=_policy_evidence(),
        envelope_evidence=_envelope_evidence(),
        exposure_ledger_snapshot=_exposure_ledger_snapshot(
            account_snapshot_identity=portfolio_snapshot.account_snapshot_identity
        ),
        spy_qqq_open_risk_snapshot=_spy_qqq_open_risk_snapshot(
            account_snapshot_identity=portfolio_snapshot.account_snapshot_identity
        ),
    )


# --- valid construction and top-level coherence checks ---


def test_valid_construction_with_all_four_pieces_mutually_agreeing():
    bundle = CoherentRiskEvidenceBundle(**_mutually_agreeing_bundle_kwargs())
    assert bundle.trigger_key == TRIGGER_KEY
    assert bundle.policy_evidence.trigger_key == TRIGGER_KEY
    assert bundle.envelope_evidence.trigger_key == TRIGGER_KEY
    assert (
        bundle.exposure_ledger_snapshot.account_snapshot_identity
        == bundle.portfolio_snapshot.account_snapshot_identity
    )


def test_rejects_policy_evidence_trigger_key_mismatch():
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["policy_evidence"] = _policy_evidence(trigger_key="different-trigger-key")
    with pytest.raises(ValidationError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_envelope_evidence_trigger_key_mismatch():
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["trigger_key"] = "different-trigger-key"
    with pytest.raises(ValidationError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_envelope_policy_hash_disagreement_with_policy_evidence():
    kwargs = _mutually_agreeing_bundle_kwargs()
    other_policy_hash = "b" * 64
    assert other_policy_hash != kwargs["policy_evidence"].policy_hash
    kwargs["envelope_evidence"] = _envelope_evidence(policy_hash=other_policy_hash)
    with pytest.raises(ValidationError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_exposure_ledger_account_snapshot_identity_mismatch():
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["exposure_ledger_snapshot"] = _exposure_ledger_snapshot(
        account_snapshot_identity="c" * 64
    )
    with pytest.raises(ValidationError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_exposure_ledger_computed_at_disagreement_with_evaluated_at():
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["exposure_ledger_snapshot"] = _exposure_ledger_snapshot(
        account_snapshot_identity=kwargs["portfolio_snapshot"].account_snapshot_identity,
        computed_at=EVALUATED_AT + timedelta(microseconds=1),
    )
    with pytest.raises(ValidationError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_naive_or_non_utc_evaluated_at():
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["evaluated_at"] = datetime(2026, 8, 2, 12, 0, 2)
    with pytest.raises(ValidationError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_spy_qqq_open_risk_account_snapshot_identity_mismatch():
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["spy_qqq_open_risk_snapshot"] = _spy_qqq_open_risk_snapshot(
        account_snapshot_identity="c" * 64
    )
    with pytest.raises(ValidationError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_spy_qqq_open_risk_computed_at_disagreement_with_evaluated_at():
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["spy_qqq_open_risk_snapshot"] = _spy_qqq_open_risk_snapshot(
        account_snapshot_identity=kwargs["portfolio_snapshot"].account_snapshot_identity,
        computed_at=EVALUATED_AT + timedelta(microseconds=1),
    )
    with pytest.raises(ValidationError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_frozen_and_extra_forbid():
    bundle = CoherentRiskEvidenceBundle(**_mutually_agreeing_bundle_kwargs())
    with pytest.raises(ValidationError):
        bundle.trigger_key = "other"
    with pytest.raises(ValidationError):
        CoherentRiskEvidenceBundle(**_mutually_agreeing_bundle_kwargs(), unexpected=True)


# --- nested-evidence bypass rejection (Task 4 recursive reconstruction) ---


def _honest_order_fields() -> dict:
    return _order().__dict__.copy()


def test_rejects_model_construct_bypassed_nested_order_side_via_portfolio_snapshot():
    honest = _portfolio_snapshot()
    bypassed_order = Order.model_construct(**{**_honest_order_fields(), "side": "buy"})
    tampered = PortfolioSnapshot.model_construct(
        **{**honest.__dict__, "nonterminal_orders": (bypassed_order,)}
    )
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["portfolio_snapshot"] = tampered
    with pytest.raises(ValueError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_model_copy_bypassed_nested_order_side_via_portfolio_snapshot():
    honest = _portfolio_snapshot()
    bypassed_order = _order().model_copy(update={"side": "buy"})
    tampered = honest.model_copy(update={"nonterminal_orders": (bypassed_order,)})
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["portfolio_snapshot"] = tampered
    with pytest.raises(ValueError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_model_construct_bypassed_nested_risk_config_via_policy_evidence():
    honest = _policy_evidence()
    honest_risk_config_fields = honest.risk_config.__dict__.copy()
    bypassed_risk_config = RiskConfig.model_construct(
        **{**honest_risk_config_fields, "kill_switch_enabled": 1}
    )
    tampered = PersistedRiskPolicyEvidence.model_construct(
        **{**honest.__dict__, "risk_config": bypassed_risk_config}
    )
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["policy_evidence"] = tampered
    with pytest.raises(ValueError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_model_copy_bypassed_nested_risk_config_via_policy_evidence():
    honest = _policy_evidence()
    bypassed_risk_config = honest.risk_config.model_copy(update={"kill_switch_enabled": 1})
    tampered = honest.model_copy(update={"risk_config": bypassed_risk_config})
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["policy_evidence"] = tampered
    with pytest.raises(ValueError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_model_construct_bypassed_nested_timeframe_via_envelope_evidence():
    honest = _envelope_evidence()
    bypassed_timeframe = Timeframe.model_construct(
        amount="15", unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN
    )
    tampered = PersistedSignalEnvelopeEvidence.model_construct(
        **{**honest.__dict__, "timeframe": bypassed_timeframe}
    )
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["envelope_evidence"] = tampered
    with pytest.raises(ValueError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_model_copy_bypassed_nested_timeframe_via_envelope_evidence():
    honest = _envelope_evidence()
    bypassed_timeframe = honest.timeframe.model_copy(update={"amount": "15"})
    tampered = honest.model_copy(update={"timeframe": bypassed_timeframe})
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["envelope_evidence"] = tampered
    with pytest.raises(ValueError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_model_construct_bypassed_nested_obligation_via_exposure_ledger_snapshot():
    portfolio_snapshot = _portfolio_snapshot()
    honest = _exposure_ledger_snapshot(
        account_snapshot_identity=portfolio_snapshot.account_snapshot_identity
    )
    honest_obligation_fields = honest.entry_obligations[0].__dict__.copy()
    bypassed_obligation = EntryExposureObligation.model_construct(
        **{**honest_obligation_fields, "validation_revision": True}
    )
    tampered = ExposureLedgerSnapshot.model_construct(
        **{**honest.__dict__, "entry_obligations": (bypassed_obligation,)}
    )
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["portfolio_snapshot"] = portfolio_snapshot
    kwargs["exposure_ledger_snapshot"] = tampered
    with pytest.raises(ValueError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_model_copy_bypassed_nested_obligation_via_exposure_ledger_snapshot():
    portfolio_snapshot = _portfolio_snapshot()
    honest = _exposure_ledger_snapshot(
        account_snapshot_identity=portfolio_snapshot.account_snapshot_identity
    )
    bypassed_obligation = honest.entry_obligations[0].model_copy(
        update={"validation_revision": True}
    )
    tampered = honest.model_copy(update={"entry_obligations": (bypassed_obligation,)})
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["portfolio_snapshot"] = portfolio_snapshot
    kwargs["exposure_ledger_snapshot"] = tampered
    with pytest.raises(ValueError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_model_construct_bypassed_nested_entry_risk_via_spy_qqq_open_risk_snapshot():
    portfolio_snapshot = _portfolio_snapshot()
    honest = _spy_qqq_open_risk_snapshot(
        account_snapshot_identity=portfolio_snapshot.account_snapshot_identity
    )
    honest_entry_fields = honest.active_entry_risk[0].__dict__.copy()
    bypassed_entry = SpyQqqEntryRiskEvidence.model_construct(
        **{**honest_entry_fields, "original_risk_amount": Decimal("-1.00")}
    )
    tampered = SpyQqqOpenRiskSnapshot.model_construct(
        **{**honest.__dict__, "active_entry_risk": (bypassed_entry,)}
    )
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["portfolio_snapshot"] = portfolio_snapshot
    kwargs["spy_qqq_open_risk_snapshot"] = tampered
    with pytest.raises(ValueError):
        CoherentRiskEvidenceBundle(**kwargs)


def test_rejects_model_copy_bypassed_nested_entry_risk_via_spy_qqq_open_risk_snapshot():
    portfolio_snapshot = _portfolio_snapshot()
    honest = _spy_qqq_open_risk_snapshot(
        account_snapshot_identity=portfolio_snapshot.account_snapshot_identity
    )
    bypassed_entry = honest.active_entry_risk[0].model_copy(
        update={"original_risk_amount": Decimal("-1.00")}
    )
    tampered = honest.model_copy(update={"active_entry_risk": (bypassed_entry,)})
    kwargs = _mutually_agreeing_bundle_kwargs()
    kwargs["portfolio_snapshot"] = portfolio_snapshot
    kwargs["spy_qqq_open_risk_snapshot"] = tampered
    with pytest.raises(ValueError):
        CoherentRiskEvidenceBundle(**kwargs)


# --- the exact insufficiency `model_validate(existing_instance)` alone has ---


def test_model_validate_alone_does_not_catch_a_bypassed_nested_order_field():
    """Documents exactly why CoherentRiskEvidenceBundle's recursive
    reconstruction exists: a single-level `model_validate` on an
    already-instance-typed value never revalidates that instance's own
    fields (pydantic's default revalidate_instances="never")."""
    honest = _portfolio_snapshot()
    bypassed_order = Order.model_construct(**{**_honest_order_fields(), "side": "buy"})
    tampered = PortfolioSnapshot.model_construct(
        **{**honest.__dict__, "nonterminal_orders": (bypassed_order,)}
    )
    # No exception: model_validate on an already-PortfolioSnapshot-typed
    # value does not revalidate its nested Order fields.
    result = PortfolioSnapshot.model_validate(tampered, strict=True)
    assert result is tampered
    assert result.nonterminal_orders[0].side == "buy"
