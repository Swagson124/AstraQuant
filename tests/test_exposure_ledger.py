"""Phase 7B Slice 10 exposure-ledger evidence, canonical identity, and the
pure fail-closed builder."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from pydantic import ValidationError

from tradebot.core.exposure_ledger import (
    EXPOSURE_LEDGER_SCHEMA_VERSION,
    EntryExposureObligation,
    ExposureLedgerSnapshot,
    SymbolExposure,
    compute_exposure_ledger_snapshot_identity,
)
from tradebot.core.models import (
    AccountInfo,
    Position,
)
from tradebot.core.portfolio_snapshot import (
    BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    AccountExclusivityEvidence,
    LocalPositionQuantity,
    PortfolioSnapshot,
    compute_account_snapshot_identity,
)
from tradebot.risk.account_exclusivity import AccountExclusivityViolationError
from tradebot.risk.broker_snapshot_authority import (
    MAX_BROKER_SNAPSHOT_AGE,
    BrokerSnapshotAuthorityViolationError,
)
from tradebot.risk.exposure_ledger import (
    ACTIVE_ENTRY_OBLIGATION_STATES,
    ExposureLedgerFindingKind,
    ExposureLedgerViolationError,
    build_exposure_ledger,
)

STARTED_AT = datetime(2026, 8, 1, 12, 0, tzinfo=UTC)
COMPLETED_AT = STARTED_AT + timedelta(seconds=1)
EVALUATED_AT = STARTED_AT + timedelta(seconds=2)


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


def _position(**overrides: object) -> Position:
    values: dict[str, object] = {
        "symbol": "SPY",
        "quantity": 10.0,
        "avg_entry_price": 450.0,
        "current_price": 455.0,
    }
    values.update(overrides)
    return Position(**values)


def _snapshot(
    *,
    account: AccountInfo | None = None,
    positions: tuple[Position, ...] = (),
    assembly_started_at: datetime = STARTED_AT,
    assembly_completed_at: datetime = COMPLETED_AT,
    is_coherent: bool = True,
) -> PortfolioSnapshot:
    resolved_account = account or _account()
    local_positions = tuple(
        LocalPositionQuantity(symbol=position.symbol, quantity=position.quantity)
        for position in sorted(positions, key=lambda position: position.symbol)
    )
    identity = compute_account_snapshot_identity(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=assembly_started_at,
        assembly_completed_at=assembly_completed_at,
        is_coherent=is_coherent,
        retry_count=1,
        account=resolved_account,
        positions=positions,
        broker_open_orders=(),
    )
    return PortfolioSnapshot(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=assembly_started_at,
        assembly_completed_at=assembly_completed_at,
        is_coherent=is_coherent,
        retry_count=1,
        account=resolved_account,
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


def _obligation(**overrides: object) -> EntryExposureObligation:
    values: dict[str, object] = {
        "entry_reservation_id": "er-1",
        "symbol": "SPY",
        "state": "RESERVED",
        "original_notional": Decimal("1000.00"),
        "money_scale": 2,
        "validation_revision": 0,
        "claimed_client_order_id": None,
    }
    values.update(overrides)
    return EntryExposureObligation(**values)


def _symbol_exposure(**overrides: object) -> SymbolExposure:
    values: dict[str, object] = {
        "symbol": "SPY",
        "position_notional": Decimal("4550.00"),
        "reserved_notional": Decimal("1000.00"),
        "total_notional": Decimal("5550.00"),
    }
    values.update(overrides)
    return SymbolExposure(**values)


def _identity(
    *,
    account_snapshot_identity: str = "a" * 64,
    account_currency: str = "USD",
    account_equity: Decimal = Decimal("100000.00"),
    positions: tuple[SymbolExposure, ...] = (),
    entry_obligations: tuple[EntryExposureObligation, ...] = (),
    gross_position_notional: Decimal = Decimal("0"),
    reserved_entry_notional: Decimal = Decimal("0"),
    gross_committed_notional: Decimal = Decimal("0"),
    computed_at: datetime = EVALUATED_AT,
) -> str:
    return compute_exposure_ledger_snapshot_identity(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity=account_snapshot_identity,
        account_currency=account_currency,
        account_equity=account_equity,
        positions=positions,
        entry_obligations=entry_obligations,
        gross_position_notional=gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=computed_at,
    )


def _ledger_snapshot(
    *,
    account_snapshot_identity: str = "a" * 64,
    account_currency: str = "USD",
    account_equity: Decimal = Decimal("100000.00"),
    positions: tuple[SymbolExposure, ...] = (),
    entry_obligations: tuple[EntryExposureObligation, ...] = (),
    gross_position_notional: Decimal = Decimal("0"),
    reserved_entry_notional: Decimal = Decimal("0"),
    gross_committed_notional: Decimal = Decimal("0"),
    computed_at: datetime = EVALUATED_AT,
    exposure_ledger_snapshot_identity: str | None = None,
) -> ExposureLedgerSnapshot:
    identity = exposure_ledger_snapshot_identity or _identity(
        account_snapshot_identity=account_snapshot_identity,
        account_currency=account_currency,
        account_equity=account_equity,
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
        account_currency=account_currency,
        account_equity=account_equity,
        positions=positions,
        entry_obligations=entry_obligations,
        gross_position_notional=gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=computed_at,
        exposure_ledger_snapshot_identity=identity,
    )


# --- Task 2: EntryExposureObligation ---


def test_entry_exposure_obligation_is_frozen_and_rejects_unknown_fields():
    obligation = _obligation()
    with pytest.raises(ValidationError):
        obligation.symbol = "QQQ"
    with pytest.raises(ValidationError):
        EntryExposureObligation(**obligation.model_dump(), unexpected=True)


@pytest.mark.parametrize(
    "value", [Decimal("-0.01"), Decimal("NaN"), Decimal("Infinity"), Decimal("-Infinity")]
)
def test_entry_exposure_obligation_rejects_nonfinite_or_negative_notional(value):
    with pytest.raises(ValidationError):
        _obligation(original_notional=value)


@pytest.mark.parametrize("value", [1000.0, "1000.00", 1000])
def test_entry_exposure_obligation_requires_actual_decimal_not_coerced(value):
    with pytest.raises(ValidationError):
        _obligation(original_notional=value)


def test_entry_exposure_obligation_rejects_unknown_state():
    with pytest.raises(ValidationError):
        _obligation(state="BOGUS")


def test_entry_exposure_obligation_accepts_every_known_reservation_state():
    for state in (
        "RESERVED",
        "CLAIMED",
        "SUBMITTED",
        "PARTIALLY_FILLED",
        "FILLED",
        "RELEASED",
        "UNCONFIRMED",
        "CANCELLATION_PENDING",
    ):
        assert _obligation(state=state).state == state


def test_entry_exposure_obligation_rejects_negative_money_scale_or_validation_revision():
    with pytest.raises(ValidationError):
        _obligation(money_scale=-1)
    with pytest.raises(ValidationError):
        _obligation(validation_revision=-1)


def test_entry_exposure_obligation_rejects_empty_claimed_client_order_id():
    with pytest.raises(ValidationError):
        _obligation(claimed_client_order_id="   ")


def test_entry_exposure_obligation_allows_none_claimed_client_order_id():
    assert _obligation(claimed_client_order_id=None).claimed_client_order_id is None


# --- Task 2: SymbolExposure ---


def test_symbol_exposure_requires_total_to_equal_exact_sum():
    with pytest.raises(ValidationError):
        _symbol_exposure(total_notional=Decimal("1.00"))


@pytest.mark.parametrize("field", ["position_notional", "reserved_notional", "total_notional"])
def test_symbol_exposure_rejects_negative_or_nonfinite(field):
    with pytest.raises(ValidationError):
        _symbol_exposure(**{field: Decimal("-1")})


# --- Task 2: ExposureLedgerSnapshot identity ---


def test_schema_version_is_exactly_one():
    assert EXPOSURE_LEDGER_SCHEMA_VERSION == 1


def test_identity_is_exact_lowercase_sha256_and_stable():
    identity = _identity()
    assert re.fullmatch(r"[0-9a-f]{64}", identity)
    assert identity == _identity()


def test_identity_changes_when_broker_snapshot_identity_changes():
    assert _identity(account_snapshot_identity="b" * 64) != _identity()


def test_identity_changes_when_account_currency_or_equity_changes():
    assert _identity(account_currency="EUR") != _identity()
    assert _identity(account_equity=Decimal("100000.01")) != _identity()


def test_identity_changes_when_computed_at_changes():
    assert _identity(computed_at=EVALUATED_AT + timedelta(microseconds=1)) != _identity()


SYMBOL_EXPOSURE_FIELD_ALTERNATIVES = {
    "symbol": "QQQ",
    "position_notional": Decimal("1.00"),
    "reserved_notional": Decimal("2.00"),
    "total_notional": Decimal("3.00"),
}


@pytest.mark.parametrize(("field", "replacement"), SYMBOL_EXPOSURE_FIELD_ALTERNATIVES.items())
def test_identity_changes_when_any_position_line_field_changes(field, replacement):
    assert set(SYMBOL_EXPOSURE_FIELD_ALTERNATIVES) == set(SymbolExposure.model_fields)
    baseline = (_symbol_exposure(),)
    changed_kwargs = dict(
        symbol="AAA" if field != "symbol" else replacement,
        position_notional=Decimal("1.00") if field != "position_notional" else replacement,
        reserved_notional=Decimal("2.00") if field != "reserved_notional" else replacement,
        total_notional=Decimal("3.00") if field != "total_notional" else replacement,
    )
    if field != "total_notional":
        changed_kwargs["total_notional"] = (
            changed_kwargs["position_notional"] + changed_kwargs["reserved_notional"]
        )
    changed = (SymbolExposure(**changed_kwargs),)
    assert _identity(positions=baseline) != _identity(positions=changed)


OBLIGATION_FIELD_ALTERNATIVES = {
    "entry_reservation_id": "er-2",
    "symbol": "QQQ",
    "state": "CLAIMED",
    "original_notional": Decimal("2000.00"),
    "money_scale": 4,
    "validation_revision": 1,
    "claimed_client_order_id": "co-1",
}


@pytest.mark.parametrize(("field", "replacement"), OBLIGATION_FIELD_ALTERNATIVES.items())
def test_identity_changes_when_any_obligation_field_changes(field, replacement):
    assert set(OBLIGATION_FIELD_ALTERNATIVES) == set(EntryExposureObligation.model_fields)
    changed = _obligation(**{field: replacement})
    assert _identity(entry_obligations=(_obligation(),)) != _identity(entry_obligations=(changed,))


def test_identity_changes_when_gross_totals_change():
    baseline = _identity()
    assert _identity(gross_position_notional=Decimal("1.00")) != baseline
    assert _identity(reserved_entry_notional=Decimal("1.00")) != baseline
    assert _identity(gross_committed_notional=Decimal("1.00")) != baseline


def test_identity_helper_rejects_unsupported_schema_version():
    with pytest.raises(ValueError, match="schema_version"):
        compute_exposure_ledger_snapshot_identity(
            schema_version=2,
            account_snapshot_identity="a" * 64,
            account_currency="USD",
            account_equity=Decimal("1"),
            positions=(),
            entry_obligations=(),
            gross_position_notional=Decimal("0"),
            reserved_entry_notional=Decimal("0"),
            gross_committed_notional=Decimal("0"),
            computed_at=EVALUATED_AT,
        )


def test_identity_helper_rejects_non_utc_computed_at():
    with pytest.raises(ValueError, match="UTC"):
        compute_exposure_ledger_snapshot_identity(
            schema_version=1,
            account_snapshot_identity="a" * 64,
            account_currency="USD",
            account_equity=Decimal("1"),
            positions=(),
            entry_obligations=(),
            gross_position_notional=Decimal("0"),
            reserved_entry_notional=Decimal("0"),
            gross_committed_notional=Decimal("0"),
            computed_at=datetime(2026, 8, 1, 12, 0),
        )


# --- Task 2: ordinary ExposureLedgerSnapshot construction ---


def test_snapshot_is_frozen_and_rejects_unknown_fields():
    snapshot = _ledger_snapshot()
    with pytest.raises(ValidationError):
        snapshot.account_currency = "EUR"
    with pytest.raises(ValidationError):
        ExposureLedgerSnapshot(**snapshot.model_dump(), unexpected=True)


def test_snapshot_rejects_unsupported_schema_version():
    values = _ledger_snapshot().model_dump()
    values["schema_version"] = 2
    with pytest.raises(ValidationError, match="schema_version"):
        ExposureLedgerSnapshot(**values)


def test_snapshot_rejects_identity_disagreement():
    values = _ledger_snapshot().model_dump()
    values["exposure_ledger_snapshot_identity"] = "0" * 64
    with pytest.raises(ValidationError, match="exposure_ledger_snapshot_identity"):
        ExposureLedgerSnapshot(**values)


def test_snapshot_rejects_duplicate_position_symbols():
    duplicated = (_symbol_exposure(), _symbol_exposure())
    with pytest.raises(ValidationError, match="unique"):
        _ledger_snapshot(positions=duplicated, gross_position_notional=Decimal("9100.00"))


def test_snapshot_rejects_unsorted_positions():
    a = _symbol_exposure(
        symbol="AAA",
        position_notional=Decimal("1.00"),
        reserved_notional=Decimal("0"),
        total_notional=Decimal("1.00"),
    )
    z = _symbol_exposure(
        symbol="ZZZ",
        position_notional=Decimal("1.00"),
        reserved_notional=Decimal("0"),
        total_notional=Decimal("1.00"),
    )
    with pytest.raises(ValidationError, match="sorted"):
        _ledger_snapshot(positions=(z, a), gross_position_notional=Decimal("2.00"))


def test_snapshot_rejects_duplicate_entry_reservation_ids():
    duplicated = (_obligation(), _obligation())
    with pytest.raises(ValidationError, match="unique"):
        _ledger_snapshot(entry_obligations=duplicated, reserved_entry_notional=Decimal("2000.00"))


def test_snapshot_rejects_unsorted_entry_obligations():
    first = _obligation(entry_reservation_id="er-1")
    second = _obligation(entry_reservation_id="er-2")
    with pytest.raises(ValidationError, match="sorted"):
        _ledger_snapshot(
            entry_obligations=(second, first), reserved_entry_notional=Decimal("2000.00")
        )


def test_snapshot_rejects_gross_totals_that_do_not_match_the_exact_sum():
    with pytest.raises(ValidationError, match="gross_position_notional"):
        _ledger_snapshot(
            positions=(_symbol_exposure(),),
            gross_position_notional=Decimal("1.00"),
        )
    with pytest.raises(ValidationError, match="reserved_entry_notional"):
        _ledger_snapshot(
            entry_obligations=(_obligation(),),
            reserved_entry_notional=Decimal("1.00"),
        )
    with pytest.raises(ValidationError, match="gross_committed_notional"):
        _ledger_snapshot(
            positions=(_symbol_exposure(),),
            gross_position_notional=Decimal("4550.00"),
            entry_obligations=(_obligation(),),
            reserved_entry_notional=Decimal("1000.00"),
            gross_committed_notional=Decimal("1.00"),
        )


# --- Task 3: pure fail-closed builder ---


def test_active_entry_obligation_states_is_exact_and_excludes_terminal_states():
    assert ACTIVE_ENTRY_OBLIGATION_STATES == frozenset(
        {
            "RESERVED",
            "CLAIMED",
            "SUBMITTED",
            "PARTIALLY_FILLED",
            "UNCONFIRMED",
            "CANCELLATION_PENDING",
        }
    )
    assert "FILLED" not in ACTIVE_ENTRY_OBLIGATION_STATES
    assert "RELEASED" not in ACTIVE_ENTRY_OBLIGATION_STATES


def test_builder_invokes_broker_snapshot_authority_and_rejects_stale_evidence():
    snapshot = _snapshot()
    with pytest.raises(BrokerSnapshotAuthorityViolationError):
        build_exposure_ledger(
            snapshot,
            (),
            evaluated_at=STARTED_AT + MAX_BROKER_SNAPSHOT_AGE + timedelta(microseconds=1),
        )


def test_builder_invokes_broker_snapshot_authority_and_rejects_future_evidence():
    future = EVALUATED_AT + timedelta(microseconds=1)
    snapshot = _snapshot(assembly_started_at=future, assembly_completed_at=future)
    with pytest.raises(BrokerSnapshotAuthorityViolationError):
        build_exposure_ledger(snapshot, (), evaluated_at=EVALUATED_AT)


def test_builder_invokes_broker_snapshot_authority_and_rejects_incoherent_evidence():
    snapshot = _snapshot(is_coherent=False)
    with pytest.raises(BrokerSnapshotAuthorityViolationError):
        build_exposure_ledger(snapshot, (), evaluated_at=EVALUATED_AT)


def test_builder_invokes_broker_snapshot_authority_and_rejects_tampered_identity():
    snapshot = _snapshot()
    tampered = PortfolioSnapshot.model_construct(
        **{**snapshot.__dict__, "account": _account(cash=1.0)}
    )
    with pytest.raises(BrokerSnapshotAuthorityViolationError):
        build_exposure_ledger(tampered, (), evaluated_at=EVALUATED_AT)


def test_builder_invokes_account_exclusivity_and_rejects_unsafe_snapshot():
    position = _position(symbol="SPY", quantity=10.0)
    snapshot = _snapshot(positions=(position,))
    # Break exclusivity: local evidence disagrees with the broker position.
    unsafe = snapshot.model_copy(
        update={
            "account_exclusivity": AccountExclusivityEvidence(
                broker_open_client_order_ids=(),
                journal_known_broker_open_client_order_ids=(),
                local_positions=(LocalPositionQuantity(symbol="SPY", quantity=5.0),),
            )
        }
    )
    with pytest.raises(AccountExclusivityViolationError):
        build_exposure_ledger(unsafe, (), evaluated_at=EVALUATED_AT)


def test_builder_rejects_non_usd_account_currency():
    snapshot = _snapshot(account=_account(currency="EUR"))
    with pytest.raises(ExposureLedgerViolationError) as raised:
        build_exposure_ledger(snapshot, (), evaluated_at=EVALUATED_AT)
    assert ExposureLedgerFindingKind.NON_USD_ACCOUNT_CURRENCY in {
        finding.kind for finding in raised.value.result.findings
    }


def test_builder_rejects_zero_equity():
    snapshot = _snapshot(account=_account(cash=0.0, equity=0.0, buying_power=0.0))
    with pytest.raises(ExposureLedgerViolationError) as raised:
        build_exposure_ledger(snapshot, (), evaluated_at=EVALUATED_AT)
    assert ExposureLedgerFindingKind.ZERO_ACCOUNT_EQUITY in {
        finding.kind for finding in raised.value.result.findings
    }


def test_builder_computes_broker_position_notional_as_abs_quantity_times_current_price():
    position = _position(symbol="SPY", quantity=10.0, avg_entry_price=450.0, current_price=455.5)
    snapshot = _snapshot(positions=(position,))
    result = build_exposure_ledger(snapshot, (), evaluated_at=EVALUATED_AT)
    assert result.gross_position_notional == Decimal("10") * Decimal("455.5")
    assert result.gross_committed_notional == result.gross_position_notional
    assert result.positions == (
        SymbolExposure(
            symbol="SPY",
            position_notional=Decimal("4555.0"),
            reserved_notional=Decimal("0"),
            total_notional=Decimal("4555.0"),
        ),
    )


def test_builder_counts_short_position_notional_in_gross_exposure():
    position = _position(symbol="SPY", quantity=-10.0, avg_entry_price=450.0, current_price=455.0)
    snapshot = _snapshot(positions=(position,))
    result = build_exposure_ledger(snapshot, (), evaluated_at=EVALUATED_AT)
    assert result.gross_position_notional == Decimal("4550.0")


def test_builder_adds_full_exact_original_notional_of_every_active_obligation():
    snapshot = _snapshot()
    obligations = (
        _obligation(
            entry_reservation_id="er-1", symbol="SPY", original_notional=Decimal("1000.00")
        ),
        _obligation(
            entry_reservation_id="er-2",
            symbol="QQQ",
            original_notional=Decimal("500.125"),
            money_scale=3,
        ),
    )
    result = build_exposure_ledger(snapshot, obligations, evaluated_at=EVALUATED_AT)
    assert result.reserved_entry_notional == Decimal("1500.125")
    assert result.gross_committed_notional == Decimal("1500.125")


def test_builder_rejects_terminal_obligation_states():
    snapshot = _snapshot()
    for state in ("FILLED", "RELEASED"):
        obligation = _obligation(state=state)
        with pytest.raises(ExposureLedgerViolationError) as raised:
            build_exposure_ledger(snapshot, (obligation,), evaluated_at=EVALUATED_AT)
        assert ExposureLedgerFindingKind.UNSUPPORTED_OBLIGATION_STATE in {
            finding.kind for finding in raised.value.result.findings
        }


def test_builder_rejects_duplicate_entry_reservation_ids():
    snapshot = _snapshot()
    duplicated = (_obligation(), _obligation())
    with pytest.raises(ExposureLedgerViolationError) as raised:
        build_exposure_ledger(snapshot, duplicated, evaluated_at=EVALUATED_AT)
    assert ExposureLedgerFindingKind.DUPLICATE_ENTRY_OBLIGATION in {
        finding.kind for finding in raised.value.result.findings
    }


def test_builder_rejects_unsafe_bypassed_obligation_as_malformed():
    snapshot = _snapshot()
    bypassed = EntryExposureObligation.model_construct(
        **{**_obligation().__dict__, "money_scale": 2.0}
    )
    with pytest.raises(ExposureLedgerViolationError) as raised:
        build_exposure_ledger(snapshot, (bypassed,), evaluated_at=EVALUATED_AT)
    assert ExposureLedgerFindingKind.MALFORMED_ENTRY_OBLIGATION in {
        finding.kind for finding in raised.value.result.findings
    }


def test_builder_canonicalizes_equivalent_input_order_to_one_identity():
    snapshot = _snapshot(
        positions=(
            _position(symbol="SPY"),
            _position(symbol="QQQ", avg_entry_price=350.0, current_price=355.0),
        )
    )
    obligations = (
        _obligation(entry_reservation_id="er-1", symbol="SPY"),
        _obligation(entry_reservation_id="er-2", symbol="QQQ", original_notional=Decimal("200.00")),
    )
    forward = build_exposure_ledger(snapshot, obligations, evaluated_at=EVALUATED_AT)
    reverse = build_exposure_ledger(
        snapshot, tuple(reversed(obligations)), evaluated_at=EVALUATED_AT
    )
    assert forward.exposure_ledger_snapshot_identity == reverse.exposure_ledger_snapshot_identity


def test_builder_output_identity_is_independently_recomputed_and_self_consistent():
    snapshot = _snapshot(positions=(_position(),))
    obligations = (_obligation(),)
    result = build_exposure_ledger(snapshot, obligations, evaluated_at=EVALUATED_AT)
    expected_identity = compute_exposure_ledger_snapshot_identity(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity=snapshot.account_snapshot_identity,
        account_currency=snapshot.account.currency,
        account_equity=Decimal(str(snapshot.account.equity)),
        positions=result.positions,
        entry_obligations=result.entry_obligations,
        gross_position_notional=result.gross_position_notional,
        reserved_entry_notional=result.reserved_entry_notional,
        gross_committed_notional=result.gross_committed_notional,
        computed_at=EVALUATED_AT,
    )
    assert result.exposure_ledger_snapshot_identity == expected_identity


def test_builder_supports_differing_persisted_money_scales_exactly():
    snapshot = _snapshot()
    obligations = (
        _obligation(
            entry_reservation_id="er-1",
            symbol="SPY",
            original_notional=Decimal("100.5"),
            money_scale=1,
        ),
        _obligation(
            entry_reservation_id="er-2",
            symbol="SPY",
            original_notional=Decimal("100.25"),
            money_scale=2,
        ),
    )
    result = build_exposure_ledger(snapshot, obligations, evaluated_at=EVALUATED_AT)
    assert result.reserved_entry_notional == Decimal("200.75")
