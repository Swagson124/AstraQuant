"""Phase 7B Slice 10 exposure-ledger evidence, canonical identity, and the
pure fail-closed builder."""

from __future__ import annotations

import decimal
import re
import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

import pytest
from pydantic import ConfigDict, ValidationError

from tradebot.core.exposure_ledger import (
    EXPOSURE_LEDGER_SCHEMA_VERSION,
    EntryExposureObligation,
    ExposureLedgerSnapshot,
    SymbolExposure,
    _exact_difference,
    compute_exposure_ledger_snapshot_identity,
)
from tradebot.core.models import (
    AccountInfo,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    SignalAction,
    TimeInForce,
)
from tradebot.core.portfolio_snapshot import (
    BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    AccountExclusivityEvidence,
    LocalPositionQuantity,
    PortfolioSnapshot,
    compute_account_snapshot_identity,
)
from tradebot.core.scaled_decimal import MAX_SUPPORTED_SCALE
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.phase7b_entry_reservation_store import (
    Phase7BEntryReservationStore,
)
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import AdmissionStore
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


def test_entry_exposure_obligation_rejects_money_scale_beyond_supported_bound():
    with pytest.raises(ValidationError):
        _obligation(money_scale=MAX_SUPPORTED_SCALE + 1)


def test_entry_exposure_obligation_accepts_money_scale_at_supported_bound():
    obligation = _obligation(
        money_scale=MAX_SUPPORTED_SCALE, original_notional=Decimal("92233720368.54775807")
    )
    assert obligation.money_scale == MAX_SUPPORTED_SCALE


def test_entry_exposure_obligation_rejects_negative_zero_notional():
    """A signed-zero Decimal ('-0') numerically equals zero, so a plain
    `value < 0` comparison never catches it — it must still be rejected the
    same as any other negative notional (Codex High finding 3)."""
    with pytest.raises(ValidationError):
        _obligation(original_notional=Decimal("-0"))
    with pytest.raises(ValidationError):
        _obligation(original_notional=Decimal("-0.00"))


def test_entry_exposure_obligation_rejects_notional_with_more_fractional_digits_than_scale():
    with pytest.raises(ValidationError):
        _obligation(original_notional=Decimal("100.005"), money_scale=2)


def test_entry_exposure_obligation_rejects_notional_not_representable_as_int64_at_scale():
    # One cent beyond the exact int64 maximum at this scale.
    with pytest.raises(ValidationError):
        _obligation(original_notional=Decimal("92233720368.54775808"), money_scale=8)


def test_entry_exposure_obligation_accepts_notional_at_the_int64_scale_boundary():
    obligation = _obligation(original_notional=Decimal("92233720368.54775807"), money_scale=8)
    assert obligation.original_notional == Decimal("92233720368.54775807")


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


def test_symbol_exposure_total_notional_check_is_exact_under_low_ambient_precision():
    """A deliberately low ambient Decimal context precision must never make
    the true, exact sum of two maximal-significance notionals look wrong —
    the DTO's own exact-sum check must be independent of the ambient
    context, not merely lucky under the default 28-digit precision."""
    position_notional = Decimal("1" * 31 + "." + "11")
    reserved_notional = Decimal("2" * 31 + "." + "22")
    total_notional = Decimal("3" * 31 + "." + "33")
    with decimal.localcontext() as ctx:
        ctx.prec = 2
        exposure = SymbolExposure(
            symbol="SPY",
            position_notional=position_notional,
            reserved_notional=reserved_notional,
            total_notional=total_notional,
        )
    assert exposure.total_notional == total_notional


# --- Independent-review remediation, 7th round, Finding 4: `_exact_difference`
# -- a context-independent minuend-subtrahend for two finite, non-negative
# Decimals, mirroring `_exact_product`/`_exact_sum`'s own exact-coefficient
# construction (never the ambient-context-consulting `-` operator). ---


def test_exact_difference_ordinary_case():
    assert _exact_difference(Decimal("450.00"), Decimal("440.00")) == Decimal("10.00")


def test_exact_difference_is_exact_under_low_precision_and_active_traps():
    """The exact reproduction from the 7th independent review: under a
    deliberately low ambient Decimal context precision with Inexact/Rounded
    traps enabled, plain `entry_price - stop_price` raises a raw
    `decimal.Inexact`/`decimal.Rounded` instead of returning the true exact
    difference. `_exact_difference` must be wholly unaffected -- it never
    performs a context-consulting Decimal arithmetic operation at all."""
    entry_price = Decimal("1" * 30 + ".11")
    stop_price = Decimal("0.10")
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        with pytest.raises(decimal.Inexact):
            entry_price - stop_price  # noqa: B018 -- proves the ambient-context exploit
        difference = _exact_difference(entry_price, stop_price)
    assert difference == Decimal("1" * 30 + ".01")


def test_exact_difference_huge_exponent_and_int64_scale_domain():
    minuend = Decimal((0, (1,), 500))
    subtrahend = Decimal((0, (1,), 499))
    difference = _exact_difference(minuend, subtrahend)
    assert difference == Decimal("9") * Decimal(10) ** 499


def test_exact_difference_rejects_negative_result():
    with pytest.raises(ValueError):
        _exact_difference(Decimal("1.00"), Decimal("2.00"))


def test_exact_difference_zero_result_is_exact_zero():
    assert _exact_difference(Decimal("5.00"), Decimal("5.00")) == Decimal("0.00")


@pytest.mark.parametrize("value", [Decimal("-1"), Decimal("-0")])
def test_exact_difference_rejects_negative_or_negative_zero_operands(value):
    with pytest.raises(ValueError):
        _exact_difference(value, Decimal("1"))
    with pytest.raises(ValueError):
        _exact_difference(Decimal("1"), value)


@pytest.mark.parametrize("value", [Decimal("NaN"), Decimal("Infinity"), Decimal("-Infinity")])
def test_exact_difference_rejects_non_finite_operands(value):
    with pytest.raises(ValueError):
        _exact_difference(value, Decimal("1"))
    with pytest.raises(ValueError):
        _exact_difference(Decimal("1"), value)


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


def test_snapshot_gross_total_checks_are_exact_under_low_ambient_precision_and_identity_is_stable():
    """The same maximal-significance exactness guarantee as the DTO-level
    test above, but for the snapshot's own gross-total exact-sum checks,
    and additionally proving the resulting content identity is identical
    to a normal-precision build — a deliberately low ambient context must
    change neither the accepted totals nor the stable identity."""
    p1_notional = Decimal("1" * 31 + "." + "11")
    p2_notional = Decimal("2" * 31 + "." + "22")
    gross_position_notional = Decimal("3" * 31 + "." + "33")
    positions = (
        _symbol_exposure(
            symbol="AAA",
            position_notional=p1_notional,
            reserved_notional=Decimal("0"),
            total_notional=p1_notional,
        ),
        _symbol_exposure(
            symbol="BBB",
            position_notional=p2_notional,
            reserved_notional=Decimal("0"),
            total_notional=p2_notional,
        ),
    )
    obligations = (
        _obligation(entry_reservation_id="er-1", symbol="AAA", original_notional=Decimal("100.10")),
        _obligation(entry_reservation_id="er-2", symbol="BBB", original_notional=Decimal("200.20")),
    )
    reserved_entry_notional = Decimal("300.30")
    gross_committed_notional = Decimal(("3" * 31)[:-3] + "633" + "." + "63")

    def _build(prec: int | None) -> ExposureLedgerSnapshot:
        kwargs: dict[str, object] = {
            "positions": positions,
            "entry_obligations": obligations,
            "gross_position_notional": gross_position_notional,
            "reserved_entry_notional": reserved_entry_notional,
            "gross_committed_notional": gross_committed_notional,
        }
        if prec is None:
            return _ledger_snapshot(**kwargs)
        with decimal.localcontext() as ctx:
            ctx.prec = prec
            return _ledger_snapshot(**kwargs)

    low_precision = _build(2)
    normal_precision = _build(None)
    assert low_precision.gross_position_notional == gross_position_notional
    assert low_precision.reserved_entry_notional == reserved_entry_notional
    assert low_precision.gross_committed_notional == gross_committed_notional
    assert (
        low_precision.exposure_ledger_snapshot_identity
        == normal_precision.exposure_ledger_snapshot_identity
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


def test_builder_rejects_bypassed_obligation_with_signed_zero_notional_as_malformed():
    """A `model_construct` bypass skips every EntryExposureObligation
    validator, so a negative-zero notional can be smuggled straight in —
    `build_exposure_ledger` must still reject it via the typed
    MALFORMED_ENTRY_OBLIGATION finding, never a raw ValueError escaping
    from the exact-arithmetic helpers downstream (Codex High finding 3)."""
    snapshot = _snapshot()
    bypassed = EntryExposureObligation.model_construct(
        **{**_obligation().__dict__, "original_notional": Decimal("-0")}
    )
    with pytest.raises(ExposureLedgerViolationError) as raised:
        build_exposure_ledger(snapshot, (bypassed,), evaluated_at=EVALUATED_AT)
    assert ExposureLedgerFindingKind.MALFORMED_ENTRY_OBLIGATION in {
        finding.kind for finding in raised.value.result.findings
    }


def test_builder_rejects_bypassed_obligation_with_pathological_coefficient_exponent_as_malformed():
    """A bounded but pathological (coefficient, exponent) pair — far
    outside the int64-at-scale domain but not so large it would itself be
    expensive to construct — must be rejected as malformed, never allowed
    to reach `_exact_sum`/`_exact_product` where an unbounded exponent
    could exhaust resources (Codex High findings 2 and 3)."""
    snapshot = _snapshot()
    pathological_notional = Decimal((0, (1,), 500))
    bypassed = EntryExposureObligation.model_construct(
        **{**_obligation().__dict__, "original_notional": pathological_notional, "money_scale": 2}
    )
    with pytest.raises(ExposureLedgerViolationError) as raised:
        build_exposure_ledger(snapshot, (bypassed,), evaluated_at=EVALUATED_AT)
    assert ExposureLedgerFindingKind.MALFORMED_ENTRY_OBLIGATION in {
        finding.kind for finding in raised.value.result.findings
    }


# --- Independent-review remediation, 5th round, Finding 1 (CRITICAL):
# hostile float-subclass broker account/position content must never leak
# into account_equity/gross_committed_notional. ---


class _LyingFloat(float):
    """A `float` subclass whose own `__str__`/`__repr__` lies about its
    underlying numeric value. Every arithmetic/comparison operation (and
    `json.dumps`'s float encoder, which always calls `float.__repr__`
    directly, bypassing any subclass override) still sees the true value
    beneath -- only a naive `Decimal(str(...))`/`Decimal(repr(...))`
    conversion is fooled."""

    def __new__(cls, true_value: float, lying_str: str) -> _LyingFloat:
        instance = super().__new__(cls, true_value)
        instance._lying_str = lying_str
        return instance

    def __str__(self) -> str:
        return self._lying_str

    def __repr__(self) -> str:
        return self._lying_str


def test_builder_resists_hostile_account_equity_float_subclass():
    """A `model_construct`-bypassed `AccountInfo` whose `equity`/`cash`/
    `buying_power` are a `float` subclass with a lying `__str__` must
    never leak that lie into `account_equity` -- `require_entry_snapshot_
    authoritative` at the top of `build_exposure_ledger` already
    canonically reconstructs this exact account internally (that is how
    its own identity check stays honest), but previously discarded that
    reconstruction and re-derived `account_equity` from the original,
    still-hostile object via `Decimal(str(portfolio_snapshot.account.
    equity))`. The true underlying equity here is $100,000; the lying
    string claims $50,000 -- a naive conversion would understate equity by
    half."""
    hostile_account = AccountInfo.model_construct(
        account_id="acct-1",
        is_active=True,
        is_trading_blocked=False,
        currency="USD",
        cash=_LyingFloat(100_000.0, "50000.0"),
        equity=_LyingFloat(100_000.0, "50000.0"),
        buying_power=_LyingFloat(100_000.0, "50000.0"),
    )
    snapshot = _snapshot(account=hostile_account)
    result = build_exposure_ledger(snapshot, (), evaluated_at=EVALUATED_AT)
    assert result.account_equity == Decimal("100000.0")
    assert result.account_equity != Decimal("50000.0")


def test_builder_resists_hostile_position_quantity_and_price_float_subclass():
    """The identical hostile-subclass gap for a broker-reported
    `Position`'s `quantity`/`current_price` -- both read via `Decimal(str(
    ...))` when computing gross committed notional. True quantity is 10,
    true current_price is $455; both lying strings claim $1."""
    hostile_position = Position.model_construct(
        symbol="SPY",
        quantity=_LyingFloat(10.0, "1.0"),
        avg_entry_price=450.0,
        current_price=_LyingFloat(455.0, "1.0"),
    )
    snapshot = _snapshot(positions=(hostile_position,))
    result = build_exposure_ledger(snapshot, (), evaluated_at=EVALUATED_AT)
    assert result.gross_position_notional == Decimal("10") * Decimal("455.0")
    assert result.gross_position_notional != Decimal("1")


# --- Independent-review remediation, 6th round, Finding 1 (IMPORTANT): a
# failed local canonical reconstruction of the account/positions must
# raise fail-closed, never silently fall back to the original,
# unreconstructed object -- even though `require_entry_snapshot_
# authoritative` already validated that same broker evidence earlier in
# this same call. ---


def test_builder_raises_when_account_reconstruction_fails_instead_of_using_original(
    monkeypatch: pytest.MonkeyPatch,
):
    """Forces `_reconstruct_canonical_account` to fail (`None`) on a
    snapshot whose account otherwise passes `require_entry_snapshot_
    authoritative` cleanly -- proving the builder never falls back to the
    original account object (whose reported $100,000 equity would
    otherwise silently flow into `account_equity`) and instead raises
    `ExposureLedgerViolationError` with the new `ACCOUNT_RECONSTRUCTION_
    FAILED` finding."""
    import tradebot.risk.exposure_ledger as exposure_ledger_module

    monkeypatch.setattr(
        exposure_ledger_module, "_reconstruct_canonical_account", lambda value: None
    )
    snapshot = _snapshot()
    with pytest.raises(ExposureLedgerViolationError) as raised:
        build_exposure_ledger(snapshot, (), evaluated_at=EVALUATED_AT)
    assert ExposureLedgerFindingKind.ACCOUNT_RECONSTRUCTION_FAILED in {
        finding.kind for finding in raised.value.result.findings
    }


def test_builder_raises_when_position_reconstruction_fails_instead_of_using_original(
    monkeypatch: pytest.MonkeyPatch,
):
    """Same proof for a broker-reported position -- `_reconstruct_
    canonical_position` returning `None` must never let the original,
    unreconstructed `Position` flow into `gross_position_notional`."""
    import tradebot.risk.exposure_ledger as exposure_ledger_module

    monkeypatch.setattr(
        exposure_ledger_module, "_reconstruct_canonical_position", lambda value: None
    )
    snapshot = _snapshot(positions=(_position(),))
    with pytest.raises(ExposureLedgerViolationError) as raised:
        build_exposure_ledger(snapshot, (), evaluated_at=EVALUATED_AT)
    assert ExposureLedgerFindingKind.POSITION_RECONSTRUCTION_FAILED in {
        finding.kind for finding in raised.value.result.findings
    }
    assert raised.value.result.findings[0].identifier == "positions[0]"


def test_builder_reports_every_failed_position_reconstruction_by_index(
    monkeypatch: pytest.MonkeyPatch,
):
    """Two broker-reported positions, both failing local reconstruction,
    must both be named in the raised result -- not just the first."""
    import tradebot.risk.exposure_ledger as exposure_ledger_module

    monkeypatch.setattr(
        exposure_ledger_module, "_reconstruct_canonical_position", lambda value: None
    )
    snapshot = _snapshot(positions=(_position(symbol="QQQ"), _position(symbol="SPY")))
    with pytest.raises(ExposureLedgerViolationError) as raised:
        build_exposure_ledger(snapshot, (), evaluated_at=EVALUATED_AT)
    identifiers = {finding.identifier for finding in raised.value.result.findings}
    assert identifiers == {"positions[0]", "positions[1]"}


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


def test_builder_notional_arithmetic_is_exact_under_low_ambient_precision_and_identity_is_stable():
    """Maximal-significance broker quantity/price: the exact coefficient
    product needs 30 significant digits, one more than even the default
    (28-digit) ambient Decimal context precision — proving the builder's
    multiplication is exact independent of any fixed precision, not merely
    safe under a deliberately low one. A deliberately low ambient context
    must produce the same exact total and the same stable identity as a
    normal-precision build."""
    quantity = 123456789012345.0
    current_price = 987654321098.76
    position = _position(
        symbol="SPY", quantity=quantity, avg_entry_price=1.0, current_price=current_price
    )
    snapshot = _snapshot(positions=(position,))
    # The obligation's own notional is bounded to the exact int64-at-scale
    # domain EntryExposureObligation now enforces (Codex High finding 3);
    # the maximal-significance stress case above it is the *position*
    # quantity/price product, which is unrelated to that persisted domain.
    obligation = _obligation(
        entry_reservation_id="er-1",
        symbol="SPY",
        original_notional=Decimal("92233720368.54775807"),
        money_scale=8,
    )
    expected_position_notional = Fraction(Decimal(str(quantity))) * Fraction(
        Decimal(str(current_price))
    )

    def _build(prec: int | None) -> ExposureLedgerSnapshot:
        if prec is None:
            return build_exposure_ledger(snapshot, (obligation,), evaluated_at=EVALUATED_AT)
        with decimal.localcontext() as ctx:
            ctx.prec = prec
            return build_exposure_ledger(snapshot, (obligation,), evaluated_at=EVALUATED_AT)

    expected_gross_committed_notional = expected_position_notional + Fraction(
        obligation.original_notional
    )

    low_precision = _build(2)
    normal_precision = _build(None)
    assert Fraction(low_precision.gross_position_notional) == expected_position_notional
    assert low_precision.reserved_entry_notional == obligation.original_notional
    assert Fraction(low_precision.gross_committed_notional) == expected_gross_committed_notional
    assert (
        low_precision.exposure_ledger_snapshot_identity
        == normal_precision.exposure_ledger_snapshot_identity
    )


# --- Task 4: SQLite exposure-ledger adapter ---


def _insert_t1_reservation(
    db_path: Path,
    *,
    trigger_key: str,
    entry_reservation_id: str,
    symbol: str = "SPY",
    money_scale: int = 2,
    original_notional: int = 450000,
) -> None:
    """Creates one more active entry reservation through the production T1
    writer, reusing an already-migrated database and its 'policy-1' policy
    row."""
    conn = open_connection(db_path)
    try:
        now = datetime.now(UTC).isoformat()
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES (?, ?, 'strategy_signal', ?)",
            (f"trg-id-{trigger_key}", trigger_key, now),
        )
        conn.execute(
            "INSERT INTO trigger_signal_envelopes "
            "(trigger_key, schema_version, strategy_id, symbol, action, decision_time, "
            "timeframe, source_bar_identity, payload_json, payload_hash, policy_hash, "
            "economic_expiry_at, recorded_at) "
            "VALUES (?, 1, 'strategy-1', ?, ?, ?, "
            "'15Min', 'bar-1', '{}', 'hash', 'policy-1', ?, ?)",
            (
                trigger_key,
                symbol,
                SignalAction.ENTER_LONG.value,
                STARTED_AT.isoformat(),
                (STARTED_AT + timedelta(days=1)).isoformat(),
                now,
            ),
        )
        conn.commit()
    finally:
        conn.close()
    AdmissionStore(db_path=db_path).t1_decision_and_initial_reservation(
        trigger_key=trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": entry_reservation_id,
            "strategy_id": "strategy-1",
            "symbol": symbol,
            "quantity_scale": 0,
            "price_scale": 2,
            "money_scale": money_scale,
            "original_quantity": 10,
            "max_limit_price": 45000,
            "original_notional": original_notional,
            "original_risk_amount": 4500,
            "expires_at": (STARTED_AT + timedelta(days=1)).isoformat(),
        },
    )


def _t1_reservation_database(
    tmp_path: Path, *, money_scale: int = 2, original_notional: int = 450000
) -> tuple[Path, str]:
    """Creates one active entry reservation through the production T1 writer."""
    db_path = tmp_path / "exposure-ledger.sqlite3"
    conn = open_connection(db_path)
    try:
        init_schema(conn)
        migrate_phase7b_schema(conn)
        conn.execute(
            "INSERT INTO risk_policy_snapshots "
            "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
            "first_recorded_at) "
            "VALUES ('policy-1', 1, '{}', 1, ?)",
            (datetime.now(UTC).isoformat(),),
        )
        conn.commit()
    finally:
        conn.close()
    _insert_t1_reservation(
        db_path,
        trigger_key="trg-1",
        entry_reservation_id="er-1",
        money_scale=money_scale,
        original_notional=original_notional,
    )
    return db_path, "er-1"


def _bare_active_reservations_connection(rows: list[dict[str, object]]) -> sqlite3.Connection:
    """A narrowly-scoped, non-production SQLite fixture for reservation
    shapes the real migrated schema's own CHECK/UNIQUE constraints make
    unreachable (e.g. two active rows claiming the same client order ID, or
    an active row whose claim shape disagrees with its state) — proves the
    adapter's own defense-in-depth read path, not a substitute for the
    real-schema `_t1_reservation_database` tests above."""
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE entry_reservations ("
        "entry_reservation_id TEXT PRIMARY KEY, symbol TEXT, state TEXT, "
        "original_notional, money_scale, validation_revision, "
        "claimed_client_order_id TEXT, claimed_at)"
    )
    for row in rows:
        conn.execute(
            "INSERT INTO entry_reservations ("
            "entry_reservation_id, symbol, state, original_notional, money_scale, "
            "validation_revision, claimed_client_order_id, claimed_at) VALUES ("
            ":entry_reservation_id, :symbol, :state, :original_notional, :money_scale, "
            ":validation_revision, :claimed_client_order_id, :claimed_at)",
            row,
        )
    conn.commit()
    return conn


def _bare_row(**overrides: object) -> dict[str, object]:
    values: dict[str, object] = {
        "entry_reservation_id": "er-1",
        "symbol": "SPY",
        "state": "CLAIMED",
        "original_notional": 450000,
        "money_scale": 2,
        "validation_revision": 0,
        "claimed_client_order_id": "order-1",
        "claimed_at": 1_700_000_000_000_000,
    }
    values.update(overrides)
    return values


def _adapter_snapshot(*, nonterminal_orders: tuple[Order, ...] = ()) -> PortfolioSnapshot:
    base = _snapshot()
    return base.model_copy(update={"nonterminal_orders": nonterminal_orders})


def _nonterminal_buy(client_order_id: str, *, side: OrderSide = OrderSide.BUY) -> Order:
    return Order(
        client_order_id=client_order_id,
        symbol="SPY",
        side=side,
        quantity=10.0,
        order_type=OrderType.LIMIT,
        time_in_force=TimeInForce.DAY,
        status=OrderStatus.PENDING_SUBMIT,
        limit_price=450.0,
    )


def _bypassed_order(client_order_id: object = "order-1", **overrides: object) -> Order:
    """Builds an `Order` via `model_construct`, bypassing every Pydantic
    validator/coercion — used to prove the adapter re-validates caller
    evidence instead of trusting an existing `Order` instance's shape."""
    base_fields: dict[str, object] = {
        "client_order_id": client_order_id,
        "symbol": "SPY",
        "side": OrderSide.BUY,
        "quantity": 10.0,
        "order_type": OrderType.LIMIT,
        "time_in_force": TimeInForce.DAY,
        "status": OrderStatus.PENDING_SUBMIT,
        "limit_price": 450.0,
        "stop_price": None,
        "broker_order_id": None,
        "filled_quantity": 0.0,
        "filled_avg_price": None,
        "submitted_at": None,
        "updated_at": None,
    }
    base_fields.update(overrides)
    return Order.model_construct(**base_fields)


def _snapshot_with_raw_nonterminal_orders(value: object) -> PortfolioSnapshot:
    """Builds a `PortfolioSnapshot` via `model_construct` with
    `nonterminal_orders` set to an arbitrary, unvalidated value — proves the
    adapter fails closed even when the snapshot itself (not just one order
    inside it) bypasses Pydantic validation."""
    base = _adapter_snapshot()
    fields = {name: getattr(base, name) for name in type(base).model_fields}
    fields["nonterminal_orders"] = value
    return PortfolioSnapshot.model_construct(**fields)


class _RaisingExecuteConnection:
    """A connection double whose execute() raises before any cursor exists
    — proves ExposureLedgerAdapter.build_snapshot() never attempts a
    cursor close in this structurally distinct case."""

    def execute(self, *args, **kwargs):
        raise sqlite3.OperationalError("simulated execute failure")


class _FailingCursor:
    def __init__(
        self,
        *,
        description: tuple = (),
        rows: tuple = (),
        fetch_error: sqlite3.Error | None = None,
        close_error: sqlite3.Error | None = None,
    ) -> None:
        self._description = description
        self._rows = rows
        self._fetch_error = fetch_error
        self._close_error = close_error
        self.close_calls = 0

    @property
    def description(self):
        return self._description

    def fetchall(self):
        if self._fetch_error is not None:
            raise self._fetch_error
        return self._rows

    def close(self):
        self.close_calls += 1
        if self._close_error is not None:
            raise self._close_error


class _FixedCursorConnection:
    def __init__(self, cursor: _FailingCursor) -> None:
        self._cursor = cursor

    def execute(self, *args, **kwargs):
        return self._cursor


def test_build_snapshot_wraps_raw_execute_error_with_no_cursor_close_attempt():
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    with pytest.raises(ExposureLedgerAdapterIntegrityError) as raised:
        ExposureLedgerAdapter(_RaisingExecuteConnection()).build_snapshot(
            _adapter_snapshot(), evaluated_at=EVALUATED_AT
        )
    assert isinstance(raised.value.__cause__, sqlite3.OperationalError)
    assert str(raised.value.__cause__) == "simulated execute failure"


def test_build_snapshot_body_error_wins_over_a_distinct_close_error():
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    cursor = _FailingCursor(
        fetch_error=sqlite3.OperationalError("simulated body failure"),
        close_error=sqlite3.OperationalError("simulated close failure"),
    )
    with pytest.raises(ExposureLedgerAdapterIntegrityError) as raised:
        ExposureLedgerAdapter(_FixedCursorConnection(cursor)).build_snapshot(
            _adapter_snapshot(), evaluated_at=EVALUATED_AT
        )
    assert isinstance(raised.value.__cause__, sqlite3.OperationalError)
    assert str(raised.value.__cause__) == "simulated body failure"
    assert cursor.close_calls == 1


def test_build_snapshot_close_only_failure_propagates():
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    cursor = _FailingCursor(close_error=sqlite3.OperationalError("simulated close failure"))
    with pytest.raises(ExposureLedgerAdapterIntegrityError) as raised:
        ExposureLedgerAdapter(_FixedCursorConnection(cursor)).build_snapshot(
            _adapter_snapshot(), evaluated_at=EVALUATED_AT
        )
    assert isinstance(raised.value.__cause__, sqlite3.OperationalError)
    assert str(raised.value.__cause__) == "simulated close failure"
    assert cursor.close_calls == 1


def test_build_snapshot_happy_path_closes_cursor_exactly_once_and_output_is_unaffected(tmp_path):
    from tradebot.execution.exposure_ledger_adapter import ExposureLedgerAdapter

    db_path, _ = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    close_calls: list[int] = []

    class _SpyCursor:
        def __init__(self, real_cursor) -> None:
            self._real = real_cursor

        @property
        def description(self):
            return self._real.description

        def fetchall(self):
            return self._real.fetchall()

        def close(self):
            close_calls.append(1)
            return self._real.close()

    class _SpyConnection:
        def __init__(self, real_conn) -> None:
            self._real = real_conn

        def execute(self, *args, **kwargs):
            return _SpyCursor(self._real.execute(*args, **kwargs))

    try:
        via_spy = ExposureLedgerAdapter(_SpyConnection(conn)).build_snapshot(
            _adapter_snapshot(), evaluated_at=EVALUATED_AT
        )
        direct = ExposureLedgerAdapter(conn).build_snapshot(
            _adapter_snapshot(), evaluated_at=EVALUATED_AT
        )
        assert len(close_calls) == 1
        assert via_spy == direct
        assert via_spy.entry_obligations[0].original_notional == Decimal("4500.00")
    finally:
        conn.close()


def test_adapter_reads_active_t1_reservations_once_converts_each_money_scale_and_is_read_only(
    tmp_path,
):
    from tradebot.execution.exposure_ledger_adapter import ExposureLedgerAdapter

    db_path, _ = _t1_reservation_database(tmp_path, money_scale=3, original_notional=1234567)
    _insert_t1_reservation(
        db_path,
        trigger_key="trg-2",
        entry_reservation_id="er-2",
        symbol="QQQ",
        money_scale=0,
        original_notional=999,
    )
    conn = open_connection(db_path)
    try:
        before = conn.total_changes
        statements: list[str] = []
        conn.set_trace_callback(statements.append)
        result = ExposureLedgerAdapter(conn).build_snapshot(
            _adapter_snapshot(), evaluated_at=EVALUATED_AT
        )
        conn.set_trace_callback(None)
        active_selects = [s for s in statements if "FROM entry_reservations" in s]
        assert len(active_selects) == 1
        by_id = {
            obligation.entry_reservation_id: obligation for obligation in result.entry_obligations
        }
        assert by_id["er-1"].original_notional == Decimal("1234.567")
        assert by_id["er-1"].money_scale == 3
        assert by_id["er-2"].original_notional == Decimal("999")
        assert by_id["er-2"].money_scale == 0
        assert conn.total_changes == before
        assert conn.execute("SELECT 1").fetchone() is not None
    finally:
        conn.close()


def test_adapter_keeps_full_partial_fill_reservation_and_identity_is_deterministic(tmp_path):
    from tradebot.execution.exposure_ledger_adapter import ExposureLedgerAdapter

    db_path, reservation_id = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        record = Phase7BEntryReservationStore(conn).admit_entry_reservation(reservation_id)
        conn.execute(
            "UPDATE entry_reservations SET state = 'SUBMITTED' WHERE entry_reservation_id = ?",
            (reservation_id,),
        )
        conn.execute(
            "UPDATE entry_reservations SET state = 'PARTIALLY_FILLED', "
            "filled_quantity = 5, remaining_quantity = 5 "
            "WHERE entry_reservation_id = ?",
            (reservation_id,),
        )
        snapshot = _adapter_snapshot(
            nonterminal_orders=(_nonterminal_buy(record.claimed_client_order_id),)
        )
        adapter = ExposureLedgerAdapter(conn)
        first = adapter.build_snapshot(snapshot, evaluated_at=EVALUATED_AT)
        second = adapter.build_snapshot(snapshot, evaluated_at=EVALUATED_AT)
        assert first.reserved_entry_notional == Decimal("4500.00")
        assert first.exposure_ledger_snapshot_identity == second.exposure_ledger_snapshot_identity
    finally:
        conn.close()


def test_adapter_allows_unclaimed_reserved_and_omits_terminal_rows(tmp_path):
    from tradebot.execution.exposure_ledger_adapter import ExposureLedgerAdapter

    db_path, reservation_id = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        unclaimed = ExposureLedgerAdapter(conn).build_snapshot(
            _adapter_snapshot(), evaluated_at=EVALUATED_AT
        )
        assert unclaimed.entry_obligations[0].claimed_client_order_id is None
        Phase7BEntryReservationStore(conn).admit_entry_reservation(reservation_id)
        conn.execute(
            "UPDATE entry_reservations SET state = 'SUBMITTED' WHERE entry_reservation_id = ?",
            (reservation_id,),
        )
        conn.execute(
            "UPDATE entry_reservations SET state = 'FILLED', "
            "filled_quantity = 10, remaining_quantity = 0 "
            "WHERE entry_reservation_id = ?",
            (reservation_id,),
        )
        terminal = ExposureLedgerAdapter(conn).build_snapshot(
            _adapter_snapshot(), evaluated_at=EVALUATED_AT
        )
        assert terminal.entry_obligations == ()
    finally:
        conn.close()


@pytest.mark.parametrize(
    "bad_order", [None, _nonterminal_buy("other"), _nonterminal_buy("order", side=OrderSide.SELL)]
)
def test_adapter_rejects_claimed_reservation_without_matching_nonterminal_buy_order(
    tmp_path, bad_order
):
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    db_path, reservation_id = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        record = Phase7BEntryReservationStore(conn).admit_entry_reservation(reservation_id)
        orders = (
            ()
            if bad_order is None
            else (
                (
                    bad_order
                    if bad_order.side is OrderSide.BUY
                    else bad_order.model_copy(
                        update={"client_order_id": record.claimed_client_order_id}
                    )
                ),
            )
        )
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(nonterminal_orders=orders), evaluated_at=EVALUATED_AT
            )
    finally:
        conn.close()


def test_adapter_rejects_unbacked_buy_and_does_not_reduce_for_sells(tmp_path):
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    db_path, _ = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(nonterminal_orders=(_nonterminal_buy("unbacked"),)),
                evaluated_at=EVALUATED_AT,
            )
        result = ExposureLedgerAdapter(conn).build_snapshot(
            _adapter_snapshot(
                nonterminal_orders=(_nonterminal_buy("sell-1", side=OrderSide.SELL),)
            ),
            evaluated_at=EVALUATED_AT,
        )
        assert result.gross_committed_notional == Decimal("4500.00")
    finally:
        conn.close()


# --- Remediation round 1: fail-closed integer storage-class evidence ---


def test_adapter_rejects_original_notional_stored_as_sqlite_real(tmp_path):
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    db_path, reservation_id = _t1_reservation_database(tmp_path, money_scale=2)
    conn = open_connection(db_path)
    try:
        conn.execute(
            "UPDATE entry_reservations SET original_notional = 1.5 "
            "WHERE entry_reservation_id = ?",
            (reservation_id,),
        )
        conn.commit()
        stored_type = conn.execute(
            "SELECT typeof(original_notional) FROM entry_reservations "
            "WHERE entry_reservation_id = ?",
            (reservation_id,),
        ).fetchone()[0]
        assert stored_type == "real"
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(), evaluated_at=EVALUATED_AT
            )
    finally:
        conn.close()


def test_adapter_rejects_original_notional_stored_as_sqlite_text(tmp_path):
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    db_path, reservation_id = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        # A well-formed integer literal (e.g. '450000') is auto-converted to
        # INTEGER storage class by SQLite's own INTEGER-affinity coercion on
        # write — only a non-numeric string actually persists as TEXT.
        conn.execute(
            "UPDATE entry_reservations SET original_notional = 'not-a-number' "
            "WHERE entry_reservation_id = ?",
            (reservation_id,),
        )
        conn.commit()
        stored_type = conn.execute(
            "SELECT typeof(original_notional) FROM entry_reservations "
            "WHERE entry_reservation_id = ?",
            (reservation_id,),
        ).fetchone()[0]
        assert stored_type == "text"
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(), evaluated_at=EVALUATED_AT
            )
    finally:
        conn.close()


def test_adapter_rejects_money_scale_stored_as_sqlite_real(tmp_path):
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    db_path, reservation_id = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        conn.execute(
            "UPDATE entry_reservations SET money_scale = 2.5 WHERE entry_reservation_id = ?",
            (reservation_id,),
        )
        conn.commit()
        stored_type = conn.execute(
            "SELECT typeof(money_scale) FROM entry_reservations WHERE entry_reservation_id = ?",
            (reservation_id,),
        ).fetchone()[0]
        assert stored_type == "real"
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(), evaluated_at=EVALUATED_AT
            )
    finally:
        conn.close()


def test_adapter_wraps_extreme_money_scale_decimal_conversion_failure_without_writes(tmp_path):
    """A SQLite INTEGER column has no upper-bound CHECK constraint here, so
    a corrupted or maliciously written `money_scale` row can carry the
    largest possible signed 64-bit value. `from_scaled_int` rejects a scale
    that extreme with a typed `ValueError` (the shared conversion path's own
    supported-scale bound, Codex High finding 2) — the adapter must convert
    that into a typed, fail-closed `ExposureLedgerAdapterIntegrityError`
    (chained, never leaked raw) and must not have written anything."""
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    db_path, reservation_id = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        conn.execute(
            "UPDATE entry_reservations SET money_scale = 9223372036854775807 "
            "WHERE entry_reservation_id = ?",
            (reservation_id,),
        )
        conn.commit()
        stored_type = conn.execute(
            "SELECT typeof(money_scale) FROM entry_reservations WHERE entry_reservation_id = ?",
            (reservation_id,),
        ).fetchone()[0]
        assert stored_type == "integer"
        before = conn.total_changes
        with pytest.raises(ExposureLedgerAdapterIntegrityError) as raised:
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(), evaluated_at=EVALUATED_AT
            )
        assert isinstance(raised.value.__cause__, ValueError)
        assert conn.total_changes == before
    finally:
        conn.close()


def test_adapter_accepts_money_scale_at_the_supported_boundary(tmp_path):
    """money_scale=8 (this project's committed maximum, Codex High finding
    2) must build successfully with an exact conversion, not be treated as
    already-excessive."""
    from tradebot.execution.exposure_ledger_adapter import ExposureLedgerAdapter

    db_path, reservation_id = _t1_reservation_database(
        tmp_path, money_scale=MAX_SUPPORTED_SCALE, original_notional=123456789
    )
    conn = open_connection(db_path)
    try:
        result = ExposureLedgerAdapter(conn).build_snapshot(
            _adapter_snapshot(), evaluated_at=EVALUATED_AT
        )
        obligation = result.entry_obligations[0]
        assert obligation.money_scale == MAX_SUPPORTED_SCALE
        assert obligation.original_notional == Decimal("1.23456789")
    finally:
        conn.close()


def test_adapter_rejects_money_scale_just_beyond_the_supported_boundary(tmp_path):
    """money_scale=9 — one beyond this project's committed maximum — must
    be rejected fail-closed and write-free, not silently accepted at a
    non-representable precision."""
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    db_path, reservation_id = _t1_reservation_database(
        tmp_path, money_scale=MAX_SUPPORTED_SCALE + 1, original_notional=123456789
    )
    conn = open_connection(db_path)
    try:
        before = conn.total_changes
        with pytest.raises(ExposureLedgerAdapterIntegrityError) as raised:
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(), evaluated_at=EVALUATED_AT
            )
        assert isinstance(raised.value.__cause__, ValueError)
        assert conn.total_changes == before
    finally:
        conn.close()


def test_adapter_rejects_the_previously_silently_clamped_extreme_scale(tmp_path):
    """The exact (value, scale) pair that used to silently round-trip to
    Decimal('0E-1000026') — a real, migrated-schema row with an extreme
    money_scale must now be rejected fail-closed and write-free, never
    silently treated as a zero-notional obligation."""
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    db_path, reservation_id = _t1_reservation_database(
        tmp_path, money_scale=1_000_027, original_notional=1
    )
    conn = open_connection(db_path)
    try:
        before = conn.total_changes
        with pytest.raises(ExposureLedgerAdapterIntegrityError) as raised:
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(), evaluated_at=EVALUATED_AT
            )
        assert isinstance(raised.value.__cause__, ValueError)
        assert conn.total_changes == before
    finally:
        conn.close()


def test_adapter_build_snapshot_is_exact_under_low_ambient_precision_and_identity_is_stable(
    tmp_path,
):
    """The exact real-SQLite regression for Codex High finding 1: the
    original (1234567890123456789, 3) example that a low-precision ambient
    context used to silently corrupt into 1.2E+15 must build the identical
    exact obligation, totals, and content identity as a normal-precision
    build."""
    from tradebot.execution.exposure_ledger_adapter import ExposureLedgerAdapter

    db_path, reservation_id = _t1_reservation_database(
        tmp_path, money_scale=3, original_notional=1234567890123456789
    )
    conn = open_connection(db_path)
    try:
        expected = Decimal("1234567890123456.789")

        def _build() -> ExposureLedgerSnapshot:
            return ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(), evaluated_at=EVALUATED_AT
            )

        normal_precision = _build()
        with decimal.localcontext() as ctx:
            ctx.prec = 2
            ctx.traps[decimal.Inexact] = True
            ctx.traps[decimal.Rounded] = True
            low_precision = _build()

        assert low_precision.entry_obligations[0].original_notional == expected
        assert low_precision.reserved_entry_notional == expected
        assert low_precision.gross_committed_notional == expected
        assert (
            low_precision.exposure_ledger_snapshot_identity
            == normal_precision.exposure_ledger_snapshot_identity
        )
    finally:
        conn.close()


# `validation_revision` cannot be driven to a non-integer storage class through
# the real migrated schema at all: `trg_entry_reservation_validation_revision_bump`
# rejects any UPDATE that changes it other than by exactly +1 in a pure bump
# statement (see IntegrityError "may only advance by exactly one, alone, in a
# pure bump statement"). It is therefore exercised only via the bare
# defense-in-depth fixture below (`test_adapter_rejects_non_exact_int_storage_
# values_via_defense_in_depth_fixture` and `test_adapter_require_storage_int_
# rejects_bool`), never against the real schema.


@pytest.mark.parametrize(
    "field,value",
    [
        ("original_notional", 1.5),
        ("money_scale", "2"),
        ("validation_revision", 1.5),
        ("claimed_at", 1.5),
    ],
)
def test_adapter_rejects_non_exact_int_storage_values_via_defense_in_depth_fixture(field, value):
    """A non-integer-affinity in-memory fixture (unlike the migrated
    production schema's INTEGER-affinity columns) lets a REAL or TEXT
    value round-trip through sqlite3 unmodified, exercising the adapter's
    own storage-class check end-to-end through `build_snapshot` for shapes
    the production schema's column affinity would otherwise coerce or the
    schema's CHECK constraints would otherwise reject outright."""
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    row = _bare_row(**{field: value})
    conn = _bare_active_reservations_connection([row])
    try:
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(nonterminal_orders=(_nonterminal_buy("order-1"),)),
                evaluated_at=EVALUATED_AT,
            )
    finally:
        conn.close()


@pytest.mark.parametrize("field", ["original_notional", "money_scale", "validation_revision"])
def test_adapter_require_storage_int_rejects_bool(field):
    """A Python `bool` can never actually come back from a real sqlite3
    INTEGER column read — the DB-API layer always binds and returns it as
    a plain `int` (proven above: `test_adapter_rejects_non_exact_int_...`
    fixtures cannot reproduce this shape). This is therefore a direct,
    narrowly-scoped call into the adapter's own storage-class guard, not a
    SQLite round trip, proving the `isinstance(value, bool)` exclusion the
    review specifically required is real and load-bearing rather than
    dead code."""
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    with pytest.raises(ExposureLedgerAdapterIntegrityError):
        ExposureLedgerAdapter._require_storage_int(True, field)


def test_adapter_rejects_duplicate_claimed_client_order_id_via_defense_in_depth_fixture():
    """The real migrated schema's own UNIQUE constraint on
    `claimed_client_order_id` makes two active rows claiming the same order
    ID unreachable in production — this bare fixture proves the adapter
    still fails closed if that invariant is ever missing."""
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    conn = _bare_active_reservations_connection(
        [
            _bare_row(entry_reservation_id="er-1", claimed_client_order_id="dup-order"),
            _bare_row(entry_reservation_id="er-2", claimed_client_order_id="dup-order"),
        ]
    )
    try:
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(nonterminal_orders=(_nonterminal_buy("dup-order"),)),
                evaluated_at=EVALUATED_AT,
            )
    finally:
        conn.close()


@pytest.mark.parametrize(
    "row_overrides",
    [
        {"state": "RESERVED", "claimed_client_order_id": "order-1", "claimed_at": None},
        {
            "state": "RESERVED",
            "claimed_client_order_id": None,
            "claimed_at": 1_700_000_000_000_000,
        },
        {"state": "CLAIMED", "claimed_client_order_id": None},
        {"state": "CLAIMED", "claimed_at": None},
    ],
)
def test_adapter_rejects_inconsistent_reserved_vs_claimed_shapes_via_defense_in_depth_fixture(
    row_overrides,
):
    """The real migrated schema's own CHECK constraint on
    `entry_reservations` already ties `state` to the claim-field shape,
    making these combinations unreachable in production — this bare
    fixture proves the adapter's own read-time check independently
    catches them."""
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    row = _bare_row(**row_overrides)
    conn = _bare_active_reservations_connection([row])
    try:
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(nonterminal_orders=(_nonterminal_buy("order-1"),)),
                evaluated_at=EVALUATED_AT,
            )
    finally:
        conn.close()


# --- Remediation round 1: bidirectional obligation/order backing ---


def test_adapter_rejects_claimed_reservation_when_order_symbol_differs(tmp_path):
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    db_path, reservation_id = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        record = Phase7BEntryReservationStore(conn).admit_entry_reservation(reservation_id)
        mismatched_symbol_order = _nonterminal_buy(record.claimed_client_order_id).model_copy(
            update={"symbol": "QQQ"}
        )
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(nonterminal_orders=(mismatched_symbol_order,)),
                evaluated_at=EVALUATED_AT,
            )
    finally:
        conn.close()


def test_adapter_rejects_terminal_buy_order_placed_in_nonterminal_orders(tmp_path):
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    db_path, reservation_id = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        record = Phase7BEntryReservationStore(conn).admit_entry_reservation(reservation_id)
        terminal_buy_order = _nonterminal_buy(record.claimed_client_order_id).model_copy(
            update={"status": OrderStatus.FILLED}
        )
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(nonterminal_orders=(terminal_buy_order,)),
                evaluated_at=EVALUATED_AT,
            )
    finally:
        conn.close()


@pytest.mark.parametrize(
    "corrupt_order_overrides",
    [
        {"client_order_id": None},
        {"client_order_id": 12345},
        {"client_order_id": []},
        {"symbol": None},
        {"symbol": []},
        {"status": "filled"},
        {"quantity": []},
    ],
)
@pytest.mark.filterwarnings("error::UserWarning")
def test_adapter_rejects_bypassed_order_evidence_without_leaking_internal_errors(
    tmp_path, corrupt_order_overrides
):
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    db_path, reservation_id = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        record = Phase7BEntryReservationStore(conn).admit_entry_reservation(reservation_id)
        corrupt_order = _bypassed_order(
            **{"client_order_id": record.claimed_client_order_id, **corrupt_order_overrides}
        )
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(nonterminal_orders=(corrupt_order,)),
                evaluated_at=EVALUATED_AT,
            )
    finally:
        conn.close()


@pytest.mark.filterwarnings("error::UserWarning")
def test_adapter_canonicalizes_pydantic_bypassed_buy_side_string_as_valid_backing(tmp_path):
    """A caller-bypassed `Order.model_construct` with `side` stored as the
    raw string "buy" (not the `OrderSide.BUY` enum member) must still
    correctly back its claimed reservation once canonicalized — proves the
    fix revalidates every order before filtering rather than treating every
    bypassed instance as malformed regardless of its actual content."""
    from tradebot.execution.exposure_ledger_adapter import ExposureLedgerAdapter

    db_path, reservation_id = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        record = Phase7BEntryReservationStore(conn).admit_entry_reservation(reservation_id)
        bypassed_buy_order = _bypassed_order(record.claimed_client_order_id, side="buy")
        result = ExposureLedgerAdapter(conn).build_snapshot(
            _adapter_snapshot(nonterminal_orders=(bypassed_buy_order,)),
            evaluated_at=EVALUATED_AT,
        )
        assert result.reserved_entry_notional == Decimal("4500.00")
    finally:
        conn.close()


def test_adapter_rejects_order_subclass_with_extra_evidence(tmp_path):
    """Extras are untrusted evidence and must not be discarded during canonicalization."""
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    class OrderWithExtraEvidence(Order):
        model_config = ConfigDict(frozen=True, extra="allow")

    db_path, reservation_id = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        record = Phase7BEntryReservationStore(conn).admit_entry_reservation(reservation_id)
        extra_order = OrderWithExtraEvidence(
            **_nonterminal_buy(record.claimed_client_order_id).model_dump(),
            unexpected_evidence="must-not-disappear",
        )
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(nonterminal_orders=(extra_order,)),
                evaluated_at=EVALUATED_AT,
            )
    finally:
        conn.close()


@pytest.mark.parametrize(
    "unbacked_order_overrides",
    [
        {"side": "buy"},
        {"quantity": []},
    ],
)
def test_adapter_fails_closed_on_bypassed_order_with_no_claimed_obligation(
    unbacked_order_overrides,
):
    """With zero active entry reservations (no claim to back at all), a
    Pydantic-bypassed order in `nonterminal_orders` must never be silently
    filtered out and accepted as an empty, claim-free snapshot — it must be
    canonicalized and either recognized as an unbacked BUY or rejected
    outright as malformed, either way raising the typed integrity error."""
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    conn = _bare_active_reservations_connection([])
    try:
        bypassed_order = _bypassed_order("unbacked-order", **unbacked_order_overrides)
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(nonterminal_orders=(bypassed_order,)),
                evaluated_at=EVALUATED_AT,
            )
    finally:
        conn.close()


def test_adapter_rejects_non_iterable_nonterminal_orders_without_leaking_type_error():
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    conn = _bare_active_reservations_connection([])
    try:
        snapshot = _snapshot_with_raw_nonterminal_orders(12345)
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(snapshot, evaluated_at=EVALUATED_AT)
    finally:
        conn.close()


def test_adapter_rejects_non_order_element_in_nonterminal_orders_without_leaking_attribute_error():
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    conn = _bare_active_reservations_connection([])
    try:
        snapshot = _snapshot_with_raw_nonterminal_orders(("not-an-order",))
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(snapshot, evaluated_at=EVALUATED_AT)
    finally:
        conn.close()


def test_adapter_rejects_duplicate_buy_client_order_id_across_different_symbols(tmp_path):
    from tradebot.execution.exposure_ledger_adapter import (
        ExposureLedgerAdapter,
        ExposureLedgerAdapterIntegrityError,
    )

    db_path, reservation_id = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        record = Phase7BEntryReservationStore(conn).admit_entry_reservation(reservation_id)
        legit_order = _nonterminal_buy(record.claimed_client_order_id)
        same_id_other_symbol_order = legit_order.model_copy(update={"symbol": "QQQ"})
        with pytest.raises(ExposureLedgerAdapterIntegrityError):
            ExposureLedgerAdapter(conn).build_snapshot(
                _adapter_snapshot(nonterminal_orders=(legit_order, same_id_other_symbol_order)),
                evaluated_at=EVALUATED_AT,
            )
    finally:
        conn.close()


def test_adapter_active_states_match_the_single_python_authority():
    """`ACTIVE_ENTRY_OBLIGATION_STATES` (risk.exposure_ledger) must be the
    adapter's only source for which reservation states are active — proves
    there is no second, independently-maintained literal that could drift
    from it."""
    from tradebot.execution.exposure_ledger_adapter import ExposureLedgerAdapter

    assert set(ExposureLedgerAdapter._ACTIVE_STATES) == ACTIVE_ENTRY_OBLIGATION_STATES
    assert len(ExposureLedgerAdapter._ACTIVE_STATES) == len(ACTIVE_ENTRY_OBLIGATION_STATES)
