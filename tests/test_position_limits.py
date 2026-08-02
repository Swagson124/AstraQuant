"""Phase 7B Slice 15: pure per-position and gross committed-notional cap
evaluator.

evaluate_position_limits/require_position_limits decide only whether a
candidate order's resulting committed notional (existing exact exposure
plus the candidate's own notional) would exceed the per-position or gross
exposure caps declared in RiskConfig, as a percentage of the already
broker-grounded ExposureLedgerSnapshot's account equity. Everything else
(sizing, ATR, SPY/QQQ open risk, correlation, daily loss, drawdown, kill
switch, orchestration, production invocation) is out of scope.
"""

from __future__ import annotations

import decimal
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from tradebot.core.config import RiskConfig
from tradebot.core.exposure_ledger import (
    EXPOSURE_LEDGER_SCHEMA_VERSION,
    EntryExposureObligation,
    ExposureLedgerSnapshot,
    SymbolExposure,
    compute_exposure_ledger_snapshot_identity,
)
from tradebot.risk.position_limits import (
    PositionLimitFinding,
    PositionLimitFindingKind,
    PositionLimitInputError,
    PositionLimitResult,
    PositionLimitViolationError,
    evaluate_position_limits,
    require_position_limits,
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


def _symbol_exposure(**overrides: object) -> SymbolExposure:
    values: dict[str, object] = {
        "symbol": "SPY",
        "position_notional": Decimal("20000.00"),
        "reserved_notional": Decimal("0"),
        "total_notional": Decimal("20000.00"),
    }
    values.update(overrides)
    return SymbolExposure(**values)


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
) -> ExposureLedgerSnapshot:
    identity = compute_exposure_ledger_snapshot_identity(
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


def _one_position_snapshot(*, notional: Decimal = Decimal("20000.00")) -> ExposureLedgerSnapshot:
    return _ledger_snapshot(
        positions=(
            _symbol_exposure(
                symbol="SPY",
                position_notional=notional,
                reserved_notional=Decimal("0"),
                total_notional=notional,
            ),
        ),
        gross_position_notional=notional,
        gross_committed_notional=notional,
    )


# --- admissible cases ---


def test_under_both_caps_yields_no_findings():
    snapshot = _one_position_snapshot()
    config = _risk_config(per_position_max_pct=25.0, gross_exposure_max_pct=100.0)

    result = evaluate_position_limits(
        snapshot=snapshot, risk_config=config, symbol="SPY", candidate_notional=Decimal("1000.00")
    )

    assert isinstance(result, PositionLimitResult)
    assert result.findings == ()


def test_exact_equality_at_both_caps_is_admissible():
    snapshot = _one_position_snapshot(notional=Decimal("20000.00"))
    config = _risk_config(per_position_max_pct=25.0, gross_exposure_max_pct=25.0)

    result = evaluate_position_limits(
        snapshot=snapshot, risk_config=config, symbol="SPY", candidate_notional=Decimal("5000.00")
    )

    assert result.findings == ()


def test_absent_symbol_is_treated_as_zero_existing_exposure():
    snapshot = _one_position_snapshot(notional=Decimal("90000.00"))
    config = _risk_config(per_position_max_pct=25.0, gross_exposure_max_pct=100.0)

    result = evaluate_position_limits(
        snapshot=snapshot, risk_config=config, symbol="QQQ", candidate_notional=Decimal("1000.00")
    )

    assert result.findings == ()


# --- breach cases ---


def test_per_position_cap_exceeded_only():
    snapshot = _one_position_snapshot(notional=Decimal("20000.00"))
    config = _risk_config(per_position_max_pct=25.0, gross_exposure_max_pct=100.0)

    result = evaluate_position_limits(
        snapshot=snapshot, risk_config=config, symbol="SPY", candidate_notional=Decimal("6000.00")
    )

    assert [finding.kind for finding in result.findings] == [
        PositionLimitFindingKind.PER_POSITION_CAP_EXCEEDED
    ]
    finding = result.findings[0]
    assert finding.symbol == "SPY"
    assert finding.candidate_notional == Decimal("6000.00")
    assert finding.resulting_notional == Decimal("26000.00")
    assert finding.cap_notional == Decimal("25000.00")


def test_gross_exposure_cap_exceeded_only():
    snapshot = _one_position_snapshot(notional=Decimal("20000.00"))
    config = _risk_config(per_position_max_pct=90.0, gross_exposure_max_pct=30.0)

    result = evaluate_position_limits(
        snapshot=snapshot, risk_config=config, symbol="SPY", candidate_notional=Decimal("15000.00")
    )

    assert [finding.kind for finding in result.findings] == [
        PositionLimitFindingKind.GROSS_EXPOSURE_CAP_EXCEEDED
    ]
    finding = result.findings[0]
    assert finding.resulting_notional == Decimal("35000.00")
    assert finding.cap_notional == Decimal("30000.00")


def test_both_caps_exceeded_in_stable_sorted_order():
    snapshot = _ledger_snapshot()
    config = _risk_config(per_position_max_pct=10.0, gross_exposure_max_pct=10.0)

    result = evaluate_position_limits(
        snapshot=snapshot, risk_config=config, symbol="QQQ", candidate_notional=Decimal("15000.00")
    )

    assert [finding.kind for finding in result.findings] == [
        PositionLimitFindingKind.GROSS_EXPOSURE_CAP_EXCEEDED,
        PositionLimitFindingKind.PER_POSITION_CAP_EXCEEDED,
    ]


def test_zero_cap_with_positive_candidate_notional_breaches_both():
    snapshot = _ledger_snapshot()
    config = _risk_config(per_position_max_pct=0.0, gross_exposure_max_pct=0.0)

    result = evaluate_position_limits(
        snapshot=snapshot, risk_config=config, symbol="SPY", candidate_notional=Decimal("0.01")
    )

    assert {finding.kind for finding in result.findings} == {
        PositionLimitFindingKind.PER_POSITION_CAP_EXCEEDED,
        PositionLimitFindingKind.GROSS_EXPOSURE_CAP_EXCEEDED,
    }
    assert all(finding.cap_notional == Decimal("0") for finding in result.findings)


# --- non-USD currency / non-positive equity: fail-closed before capital math ---


def test_non_usd_currency_snapshot_is_rejected():
    snapshot = _ledger_snapshot(account_currency="EUR")
    config = _risk_config(per_position_max_pct=25.0, gross_exposure_max_pct=100.0)

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=snapshot,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("1000.00"),
        )


def test_zero_equity_snapshot_is_rejected():
    snapshot = _ledger_snapshot(account_equity=Decimal("0"))
    config = _risk_config(per_position_max_pct=25.0, gross_exposure_max_pct=100.0)

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=snapshot,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


# --- unsafe nested DTO/config copies must never reach capital math ---


def test_unsafe_risk_config_bypass_is_rejected():
    base = _risk_config()
    bad_config = RiskConfig.model_construct(**(base.model_dump() | {"kill_switch_enabled": False}))
    snapshot = _one_position_snapshot()

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=snapshot,
            risk_config=bad_config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


def test_unsafe_nested_symbol_exposure_bypass_is_rejected():
    bad_position = SymbolExposure.model_construct(
        symbol="SPY",
        position_notional=Decimal("999999.00"),
        reserved_notional=Decimal("0"),
        total_notional=Decimal("1.00"),
    )
    valid = _one_position_snapshot()
    tampered = valid.model_copy(update={"positions": (bad_position,)})
    config = _risk_config()

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


def test_unsafe_nested_entry_obligation_bypass_is_rejected():
    bad_obligation = EntryExposureObligation.model_construct(
        **(_obligation().model_dump() | {"state": "NOT_A_REAL_STATE"})
    )
    valid = _ledger_snapshot(
        entry_obligations=(_obligation(),),
        reserved_entry_notional=Decimal("1000.00"),
        gross_committed_notional=Decimal("1000.00"),
    )
    tampered = valid.model_copy(update={"entry_obligations": (bad_obligation,)})
    config = _risk_config()

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


def test_unsafe_top_level_snapshot_bypass_is_rejected():
    valid = _one_position_snapshot()
    tampered = ExposureLedgerSnapshot.model_construct(
        **(valid.model_dump() | {"gross_committed_notional": Decimal("1.00")})
    )
    config = _risk_config()

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


def test_unsafe_risk_config_model_copy_extra_field_bypass_is_rejected():
    base = _risk_config()
    bad_config = base.model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_config)
    snapshot = _one_position_snapshot()

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=snapshot,
            risk_config=bad_config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


def test_unsafe_symbol_exposure_model_copy_extra_field_bypass_is_rejected():
    bad_position = _symbol_exposure().model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_position)
    valid = _one_position_snapshot()
    tampered = valid.model_copy(update={"positions": (bad_position,)})
    config = _risk_config()

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


def test_unsafe_entry_obligation_model_copy_extra_field_bypass_is_rejected():
    bad_obligation = _obligation().model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(bad_obligation)
    valid = _ledger_snapshot(
        entry_obligations=(_obligation(),),
        reserved_entry_notional=Decimal("1000.00"),
        gross_committed_notional=Decimal("1000.00"),
    )
    tampered = valid.model_copy(update={"entry_obligations": (bad_obligation,)})
    config = _risk_config()

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


def test_unsafe_top_level_snapshot_model_copy_extra_field_bypass_is_rejected():
    valid = _one_position_snapshot()
    tampered = valid.model_copy(update={"unexpected_field": "smuggled"})
    assert "unexpected_field" in vars(tampered)
    config = _risk_config()

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


def test_non_risk_config_and_non_snapshot_types_are_rejected():
    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=_one_position_snapshot(),
            risk_config={"per_position_max_pct": 25.0},
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )
    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot="not-a-snapshot",
            risk_config=_risk_config(),
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


# --- candidate_notional validation ---


@pytest.mark.parametrize(
    "candidate_notional",
    [
        1000,
        1000.0,
        "1000.00",
        None,
        Decimal("NaN"),
        Decimal("Infinity"),
        Decimal("-Infinity"),
        Decimal("-1"),
        Decimal("-0"),
        Decimal("0"),
        Decimal("0.00"),
    ],
)
def test_invalid_candidate_notional_raises_position_limit_input_error(candidate_notional):
    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=_one_position_snapshot(),
            risk_config=_risk_config(),
            symbol="SPY",
            candidate_notional=candidate_notional,
        )


# --- symbol validation ---


@pytest.mark.parametrize("symbol", ["", "   ", " SPY", "SPY ", " SPY ", 123, None])
def test_invalid_symbol_raises_position_limit_input_error(symbol):
    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=_one_position_snapshot(),
            risk_config=_risk_config(),
            symbol=symbol,
            candidate_notional=Decimal("100.00"),
        )


# --- hostile Decimal exponents must fail before exact arithmetic runs ---


def _forbid_exact_arithmetic(monkeypatch: pytest.MonkeyPatch) -> None:
    from tradebot.risk import position_limits as module

    def _boom(*args: object, **kwargs: object) -> None:
        # Deliberately not AssertionError: Pydantic validators convert a
        # raised AssertionError into a ValidationError, which this module's
        # own except (TypeError, ValidationError, ValueError) clauses would
        # then swallow into a PositionLimitInputError -- producing a
        # false-positive test pass even if exact arithmetic actually ran.
        # RuntimeError is not caught anywhere in the reconstruction path, so
        # it always escapes and fails the test if the sentinel is ever hit.
        raise RuntimeError("exact arithmetic must not run for hostile input")

    monkeypatch.setattr(module, "_exact_sum", _boom)
    monkeypatch.setattr(module, "_exact_product", _boom)


@pytest.mark.parametrize(
    "hostile_candidate_notional",
    [Decimal("1E+1000000000"), Decimal("1E-1000000000")],
)
def test_hostile_exponent_candidate_notional_is_rejected_before_exact_arithmetic(
    monkeypatch, hostile_candidate_notional
):
    _forbid_exact_arithmetic(monkeypatch)
    snapshot = _one_position_snapshot()
    config = _risk_config()

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=snapshot,
            risk_config=config,
            symbol="SPY",
            candidate_notional=hostile_candidate_notional,
        )


def test_hostile_exponent_account_equity_is_rejected_before_exact_arithmetic(monkeypatch):
    _forbid_exact_arithmetic(monkeypatch)
    snapshot = _ledger_snapshot(account_equity=Decimal("1E+100"))
    config = _risk_config()

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=snapshot,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


def test_hostile_exponent_existing_position_notional_is_rejected_before_exact_arithmetic(
    monkeypatch,
):
    snapshot = _one_position_snapshot(notional=Decimal("1E+100"))
    _forbid_exact_arithmetic(monkeypatch)
    config = _risk_config()

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=snapshot,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


def test_hostile_exponent_gross_committed_notional_is_rejected_before_exact_arithmetic(
    monkeypatch,
):
    snapshot = _one_position_snapshot(notional=Decimal("1E+100"))
    _forbid_exact_arithmetic(monkeypatch)
    config = _risk_config()

    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=snapshot,
            risk_config=config,
            symbol="QQQ",
            candidate_notional=Decimal("100.00"),
        )


# --- hostile exponents must fail before *core* validator arithmetic runs
# too, not merely this module's own _exact_sum/_exact_product aliases: an
# unsafe model_copy bypass on a nested SymbolExposure/EntryExposureObligation
# or the top-level snapshot still flows into
# SymbolExposure/EntryExposureObligation/ExposureLedgerSnapshot's own
# model_validator, which sums these fields with core.exposure_ledger's
# _exact_sum/_exact_product before this module's local bounded-money guards
# ever run inside those validators.


def _forbid_core_exact_arithmetic(monkeypatch: pytest.MonkeyPatch) -> None:
    from tradebot.core import exposure_ledger as core_exposure_ledger

    def _boom(*args: object, **kwargs: object) -> None:
        # See _forbid_exact_arithmetic: RuntimeError, not AssertionError, so
        # a false-positive PositionLimitInputError can never mask this
        # sentinel actually firing inside a core model_validator.
        raise RuntimeError("core validator exact arithmetic must not run for hostile input")

    monkeypatch.setattr(core_exposure_ledger, "_exact_sum", _boom)
    monkeypatch.setattr(core_exposure_ledger, "_exact_product", _boom)


_HOSTILE_EXPONENT_NOTIONALS = [Decimal("1E+1000000000"), Decimal("1E-1000000000")]


@pytest.mark.parametrize("hostile_notional", _HOSTILE_EXPONENT_NOTIONALS)
@pytest.mark.parametrize("field_name", ["position_notional", "reserved_notional", "total_notional"])
def test_hostile_exponent_nested_symbol_exposure_field_is_rejected_before_core_arithmetic(
    monkeypatch, field_name, hostile_notional
):
    bad_position = _symbol_exposure().model_copy(update={field_name: hostile_notional})
    valid = _one_position_snapshot()
    tampered = valid.model_copy(update={"positions": (bad_position,)})
    config = _risk_config()

    _forbid_exact_arithmetic(monkeypatch)
    _forbid_core_exact_arithmetic(monkeypatch)
    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


def test_hostile_exponent_zero_total_symbol_exposure_is_rejected_before_core_arithmetic(
    monkeypatch,
):
    """`position_notional`/`reserved_notional` carrying opposite hostile
    exponents but a coefficient of zero would still make
    `total_notional == position_notional + reserved_notional` hold exactly
    once summed -- the preflight must still reject the hostile exponents
    themselves, before that exact sum is ever attempted."""
    bad_position = _symbol_exposure(
        position_notional=Decimal("0"), reserved_notional=Decimal("0"), total_notional=Decimal("0")
    ).model_copy(
        update={
            "position_notional": Decimal("0E+1000000000"),
            "reserved_notional": Decimal("0E-1000000000"),
            "total_notional": Decimal("0"),
        }
    )
    valid = _one_position_snapshot()
    tampered = valid.model_copy(update={"positions": (bad_position,)})
    config = _risk_config()

    _forbid_exact_arithmetic(monkeypatch)
    _forbid_core_exact_arithmetic(monkeypatch)
    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


@pytest.mark.parametrize("hostile_notional", _HOSTILE_EXPONENT_NOTIONALS)
def test_hostile_exponent_nested_obligation_original_notional_is_rejected_before_core_arithmetic(
    monkeypatch, hostile_notional
):
    bad_obligation = _obligation().model_copy(update={"original_notional": hostile_notional})
    valid = _ledger_snapshot(
        entry_obligations=(_obligation(),),
        reserved_entry_notional=Decimal("1000.00"),
        gross_committed_notional=Decimal("1000.00"),
    )
    tampered = valid.model_copy(update={"entry_obligations": (bad_obligation,)})
    config = _risk_config()

    _forbid_exact_arithmetic(monkeypatch)
    _forbid_core_exact_arithmetic(monkeypatch)
    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


@pytest.mark.parametrize("hostile_notional", _HOSTILE_EXPONENT_NOTIONALS)
@pytest.mark.parametrize(
    "field_name",
    [
        "account_equity",
        "gross_position_notional",
        "reserved_entry_notional",
        "gross_committed_notional",
    ],
)
def test_hostile_exponent_top_level_snapshot_field_is_rejected_before_core_arithmetic(
    monkeypatch, field_name, hostile_notional
):
    valid = _one_position_snapshot()
    tampered = valid.model_copy(update={field_name: hostile_notional})
    config = _risk_config()

    _forbid_exact_arithmetic(monkeypatch)
    _forbid_core_exact_arithmetic(monkeypatch)
    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


def test_hostile_exponent_zero_gross_committed_notional_snapshot_is_rejected_before_core_arithmetic(
    monkeypatch,
):
    """`gross_position_notional`/`reserved_entry_notional` carrying
    opposite hostile exponents but a coefficient of zero would still make
    `gross_committed_notional == gross_position_notional +
    reserved_entry_notional` hold exactly once summed -- the preflight must
    still reject the hostile exponents themselves, before that exact sum is
    ever attempted."""
    valid = _ledger_snapshot()
    tampered = valid.model_copy(
        update={
            "gross_position_notional": Decimal("0E+1000000000"),
            "reserved_entry_notional": Decimal("0E-1000000000"),
            "gross_committed_notional": Decimal("0"),
        }
    )
    config = _risk_config()

    _forbid_exact_arithmetic(monkeypatch)
    _forbid_core_exact_arithmetic(monkeypatch)
    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


# --- a Decimal subclass with a hostile exponent must be rejected outright,
# not merely bounds-checked: strict Pydantic's isinstance-based Decimal
# check accepts a Decimal subclass and preserves its exponent, so the
# preflight must require type(value) is exactly Decimal rather than
# isinstance(value, Decimal).


class _HostileDecimalSubclass(Decimal):
    pass


_HOSTILE_EXPONENT_DECIMAL_SUBCLASSES = [
    _HostileDecimalSubclass("1E+1000000000"),
    _HostileDecimalSubclass("1E-1000000000"),
]


@pytest.mark.parametrize("hostile_subclass_notional", _HOSTILE_EXPONENT_DECIMAL_SUBCLASSES)
@pytest.mark.parametrize("field_name", ["position_notional", "reserved_notional", "total_notional"])
def test_decimal_subclass_nested_symbol_exposure_field_is_rejected_before_core_arithmetic(
    monkeypatch, field_name, hostile_subclass_notional
):
    assert type(hostile_subclass_notional) is not Decimal
    bad_position = _symbol_exposure().model_copy(update={field_name: hostile_subclass_notional})
    valid = _one_position_snapshot()
    tampered = valid.model_copy(update={"positions": (bad_position,)})
    config = _risk_config()

    _forbid_exact_arithmetic(monkeypatch)
    _forbid_core_exact_arithmetic(monkeypatch)
    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


@pytest.mark.parametrize("hostile_subclass_notional", _HOSTILE_EXPONENT_DECIMAL_SUBCLASSES)
def test_decimal_subclass_nested_obligation_original_notional_is_rejected_before_core_arithmetic(
    monkeypatch, hostile_subclass_notional
):
    assert type(hostile_subclass_notional) is not Decimal
    bad_obligation = _obligation().model_copy(
        update={"original_notional": hostile_subclass_notional}
    )
    valid = _ledger_snapshot(
        entry_obligations=(_obligation(),),
        reserved_entry_notional=Decimal("1000.00"),
        gross_committed_notional=Decimal("1000.00"),
    )
    tampered = valid.model_copy(update={"entry_obligations": (bad_obligation,)})
    config = _risk_config()

    _forbid_exact_arithmetic(monkeypatch)
    _forbid_core_exact_arithmetic(monkeypatch)
    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


@pytest.mark.parametrize("hostile_subclass_notional", _HOSTILE_EXPONENT_DECIMAL_SUBCLASSES)
@pytest.mark.parametrize(
    "field_name",
    [
        "account_equity",
        "gross_position_notional",
        "reserved_entry_notional",
        "gross_committed_notional",
    ],
)
def test_decimal_subclass_top_level_snapshot_field_is_rejected_before_core_arithmetic(
    monkeypatch, field_name, hostile_subclass_notional
):
    assert type(hostile_subclass_notional) is not Decimal
    valid = _one_position_snapshot()
    tampered = valid.model_copy(update={field_name: hostile_subclass_notional})
    config = _risk_config()

    _forbid_exact_arithmetic(monkeypatch)
    _forbid_core_exact_arithmetic(monkeypatch)
    with pytest.raises(PositionLimitInputError):
        evaluate_position_limits(
            snapshot=tampered,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("100.00"),
        )


# --- hostile ambient Decimal context ---


def test_evaluate_position_limits_is_exact_under_low_precision_trapping_context():
    snapshot = _one_position_snapshot(notional=Decimal("20000.00"))
    config = _risk_config(per_position_max_pct=25.0, gross_exposure_max_pct=100.0)

    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.InvalidOperation] = True
        result = evaluate_position_limits(
            snapshot=snapshot,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("5000.00"),
        )

    assert result.findings == ()


# --- PositionLimitFinding / PositionLimitResult DTO shape ---


def test_position_limit_finding_is_frozen_and_rejects_unknown_fields():
    finding = PositionLimitFinding(
        kind=PositionLimitFindingKind.PER_POSITION_CAP_EXCEEDED,
        symbol="SPY",
        candidate_notional=Decimal("1"),
        resulting_notional=Decimal("2"),
        cap_notional=Decimal("1"),
        detail="exceeded",
    )
    with pytest.raises(ValidationError):
        finding.symbol = "QQQ"
    with pytest.raises(ValidationError):
        PositionLimitFinding(**(finding.model_dump() | {"unexpected": True}))


def test_position_limit_result_is_frozen_and_rejects_unknown_fields():
    result = PositionLimitResult(findings=())
    with pytest.raises(ValidationError):
        result.findings = ()
    with pytest.raises(ValidationError):
        PositionLimitResult(**(result.model_dump() | {"unexpected": True}))


# --- require_position_limits ---


def test_require_position_limits_returns_admissible_result():
    snapshot = _one_position_snapshot()
    config = _risk_config(per_position_max_pct=25.0, gross_exposure_max_pct=100.0)

    result = require_position_limits(
        snapshot=snapshot, risk_config=config, symbol="SPY", candidate_notional=Decimal("1000.00")
    )

    assert result.findings == ()


def test_require_position_limits_raises_violation_error_with_result_attached():
    snapshot = _one_position_snapshot(notional=Decimal("20000.00"))
    config = _risk_config(per_position_max_pct=25.0, gross_exposure_max_pct=100.0)

    with pytest.raises(PositionLimitViolationError) as excinfo:
        require_position_limits(
            snapshot=snapshot,
            risk_config=config,
            symbol="SPY",
            candidate_notional=Decimal("6000.00"),
        )

    assert (
        excinfo.value.result.findings[0].kind == PositionLimitFindingKind.PER_POSITION_CAP_EXCEEDED
    )
