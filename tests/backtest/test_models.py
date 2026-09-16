"""Tests for tradebot.backtest.models: the Task 1 immutable records
(AdmittedOrderInstruction, ExecutionResult, EquityPoint, RoundTripTrade,
BacktestResult). Existing Bar/Signal/Order/Fill/Position are reused, not
duplicated (see tradebot.core.models).
"""

import math
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

# tradebot.execution.instruction_models is the Task 5C2 rebuild's single
# neutral AdmittedOrderInstruction home (see task-5c2-rebuild-brief.md, "One
# exact shared instruction type"): tradebot.backtest.models must re-export
# the exact same class object, never a copy. Imported defensively (not a
# bare top-level import) so that a missing module fails each dependent test
# individually at run time (pytest exit code 1) rather than aborting
# collection of this entire file (exit code 2) -- this module does not yet
# exist, which is the required RED for this packet.
try:
    from tradebot.execution.instruction_models import (
        AdmittedOrderInstruction as NeutralAdmittedOrderInstruction,
    )
except ImportError:
    NeutralAdmittedOrderInstruction = None

from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.models import (
    AdmittedOrderInstruction,
    BacktestResult,
    EquityPoint,
    ExecutionResult,
    RoundTripTrade,
)
from tradebot.core.models import Fill, OrderSide, OrderType, TimeInForce

NOW = datetime(2026, 6, 15, 14, 30, tzinfo=UTC)


def test_a5_legacy_activity_is_explicitly_unavailable():
    result = BacktestResult(
        config=BacktestConfig(), equity_curve=(), execution_results=(), round_trip_trades=()
    )
    assert "activity" in type(result).model_fields
    assert result.activity is None


class _HostileDecimalSubclass(Decimal):
    """A Decimal subclass — used to prove the shared CanonicalDecimal type
    rejects it outright rather than silently accepting its
    exponent/precision (see tradebot.backtest.config)."""


def _instruction(**overrides) -> dict:
    defaults = dict(
        instruction_id="instr-1",
        parent_instruction_id=None,
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        quantity=10.0,
        limit_price=None,
        stop_price=None,
        source_bar_end=NOW,
    )
    defaults.update(overrides)
    return defaults


# --- AdmittedOrderInstruction ---


def test_admitted_order_instruction_valid_market_order():
    instruction = AdmittedOrderInstruction(**_instruction())
    assert instruction.symbol == "SPY"
    assert instruction.quantity == 10.0


def test_admitted_order_instruction_frozen_rejects_mutation():
    instruction = AdmittedOrderInstruction(**_instruction())
    with pytest.raises(ValidationError):
        instruction.quantity = 20.0


def test_admitted_order_instruction_rejects_unknown_field():
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(**_instruction(), bogus=1)


def test_admitted_order_instruction_rejects_empty_instruction_id():
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(**_instruction(instruction_id="   "))


def test_admitted_order_instruction_rejects_empty_parent_instruction_id():
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(**_instruction(parent_instruction_id="  "))


def test_admitted_order_instruction_accepts_parent_instruction_id():
    instruction = AdmittedOrderInstruction(**_instruction(parent_instruction_id="instr-0"))
    assert instruction.parent_instruction_id == "instr-0"


def test_admitted_order_instruction_rejects_empty_strategy_id():
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(**_instruction(strategy_id=""))


def test_admitted_order_instruction_rejects_empty_symbol():
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(**_instruction(symbol=""))


@pytest.mark.parametrize("bad_value", [0.0, -1.0, math.inf, -math.inf, math.nan])
def test_admitted_order_instruction_rejects_invalid_quantity(bad_value):
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(**_instruction(quantity=bad_value))


def test_admitted_order_instruction_limit_order_requires_limit_price():
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(**_instruction(order_type=OrderType.LIMIT, limit_price=None))


def test_admitted_order_instruction_limit_order_with_limit_price_succeeds():
    instruction = AdmittedOrderInstruction(
        **_instruction(order_type=OrderType.LIMIT, limit_price=450.0)
    )
    assert instruction.limit_price == 450.0


def test_admitted_order_instruction_stop_order_requires_stop_price():
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(**_instruction(order_type=OrderType.STOP, stop_price=None))


def test_admitted_order_instruction_stop_limit_requires_both_prices():
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(
            **_instruction(order_type=OrderType.STOP_LIMIT, limit_price=440.0, stop_price=None)
        )
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(
            **_instruction(order_type=OrderType.STOP_LIMIT, limit_price=None, stop_price=440.0)
        )


@pytest.mark.parametrize("bad_value", [0.0, -1.0, math.inf, math.nan])
def test_admitted_order_instruction_rejects_invalid_limit_price(bad_value):
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(**_instruction(order_type=OrderType.LIMIT, limit_price=bad_value))


@pytest.mark.parametrize("bad_value", [0.0, -1.0, math.inf, math.nan])
def test_admitted_order_instruction_rejects_invalid_stop_price(bad_value):
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(**_instruction(order_type=OrderType.STOP, stop_price=bad_value))


def test_admitted_order_instruction_rejects_naive_source_bar_end():
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(**_instruction(source_bar_end=datetime(2026, 6, 15, 14, 30)))


def test_admitted_order_instruction_rejects_non_utc_source_bar_end():
    from datetime import timezone

    tz = timezone(timedelta(hours=-5))
    with pytest.raises(ValidationError):
        AdmittedOrderInstruction(
            **_instruction(source_bar_end=datetime(2026, 6, 15, 9, 30, tzinfo=tz))
        )


# --- ExecutionResult ---


def _fill(**overrides) -> Fill:
    defaults = dict(
        client_order_id="client-1",
        fill_id="fill-1",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        price=450.0,
        filled_at=NOW,
    )
    defaults.update(overrides)
    return Fill(**defaults)


def test_execution_result_valid():
    result = ExecutionResult(instruction_id="instr-1", fill=_fill(), commission=Decimal("0.50"))
    assert result.commission == Decimal("0.50")
    assert result.fill.fill_id == "fill-1"


def test_execution_result_frozen_rejects_mutation():
    result = ExecutionResult(instruction_id="instr-1", fill=_fill(), commission=Decimal("0"))
    with pytest.raises(ValidationError):
        result.commission = Decimal("1")


def test_execution_result_rejects_unknown_field():
    with pytest.raises(ValidationError):
        ExecutionResult(instruction_id="instr-1", fill=_fill(), commission=Decimal("0"), bogus=1)


def test_execution_result_rejects_empty_instruction_id():
    with pytest.raises(ValidationError):
        ExecutionResult(instruction_id=" ", fill=_fill(), commission=Decimal("0"))


def test_execution_result_rejects_negative_commission():
    with pytest.raises(ValidationError):
        ExecutionResult(instruction_id="instr-1", fill=_fill(), commission=Decimal("-0.01"))


@pytest.mark.parametrize("bad_value", [Decimal("Infinity"), Decimal("-Infinity"), Decimal("NaN")])
def test_execution_result_rejects_non_finite_commission(bad_value):
    with pytest.raises(ValidationError):
        ExecutionResult(instruction_id="instr-1", fill=_fill(), commission=bad_value)


def test_execution_result_accepts_zero_commission():
    result = ExecutionResult(instruction_id="instr-1", fill=_fill(), commission=Decimal("0"))
    assert result.commission == Decimal("0")


def test_execution_result_rejects_float_commission():
    with pytest.raises(ValidationError):
        ExecutionResult.model_validate(
            {"instruction_id": "instr-1", "fill": _fill(), "commission": 0.5}
        )


def test_execution_result_rejects_bool_commission():
    with pytest.raises(ValidationError):
        ExecutionResult.model_validate(
            {"instruction_id": "instr-1", "fill": _fill(), "commission": True}
        )


def test_execution_result_rejects_decimal_subclass_commission():
    with pytest.raises(ValidationError):
        ExecutionResult(
            instruction_id="instr-1", fill=_fill(), commission=_HostileDecimalSubclass("0.50")
        )


def test_execution_result_canonicalizes_hostile_exponent_zero_commission():
    result = ExecutionResult(
        instruction_id="instr-1", fill=_fill(), commission=Decimal("0E+999999999")
    )
    assert result.commission.as_tuple() == Decimal(0).as_tuple()


# --- EquityPoint ---


def test_equity_point_valid():
    point = EquityPoint(at=NOW, cash=Decimal("100000.00"), equity=Decimal("100500.00"))
    assert point.equity == Decimal("100500.00")


def test_equity_point_frozen_rejects_mutation():
    point = EquityPoint(at=NOW, cash=Decimal("1"), equity=Decimal("1"))
    with pytest.raises(ValidationError):
        point.cash = Decimal("2")


def test_equity_point_rejects_unknown_field():
    with pytest.raises(ValidationError):
        EquityPoint(at=NOW, cash=Decimal("1"), equity=Decimal("1"), bogus=1)


def test_equity_point_rejects_naive_at():
    with pytest.raises(ValidationError):
        EquityPoint(at=datetime(2026, 6, 15, 14, 30), cash=Decimal("1"), equity=Decimal("1"))


@pytest.mark.parametrize("bad_value", [Decimal("Infinity"), Decimal("-Infinity"), Decimal("NaN")])
def test_equity_point_rejects_non_finite_cash(bad_value):
    with pytest.raises(ValidationError):
        EquityPoint(at=NOW, cash=bad_value, equity=Decimal("1"))


@pytest.mark.parametrize("bad_value", [Decimal("Infinity"), Decimal("-Infinity"), Decimal("NaN")])
def test_equity_point_rejects_non_finite_equity(bad_value):
    with pytest.raises(ValidationError):
        EquityPoint(at=NOW, cash=Decimal("1"), equity=bad_value)


def test_equity_point_permits_negative_equity_as_a_plain_data_carrier():
    """EquityPoint is a data carrier, not the enforcement point for
    solvency invariants — that belongs to PortfolioLedger (Task 3)."""
    point = EquityPoint(at=NOW, cash=Decimal("-1.00"), equity=Decimal("-1.00"))
    assert point.cash == Decimal("-1.00")


def test_equity_point_rejects_float_cash():
    with pytest.raises(ValidationError):
        EquityPoint.model_validate({"at": NOW, "cash": 1.0, "equity": Decimal("1")})


def test_equity_point_rejects_bool_equity():
    with pytest.raises(ValidationError):
        EquityPoint.model_validate({"at": NOW, "cash": Decimal("1"), "equity": True})


def test_equity_point_rejects_decimal_subclass_cash():
    with pytest.raises(ValidationError):
        EquityPoint(at=NOW, cash=_HostileDecimalSubclass("1"), equity=Decimal("1"))


def test_equity_point_canonicalizes_signed_zero_cash():
    point = EquityPoint(at=NOW, cash=Decimal("-0"), equity=Decimal("1"))
    assert point.cash.as_tuple() == Decimal(0).as_tuple()


# --- RoundTripTrade ---


def _round_trip(**overrides) -> dict:
    defaults = dict(
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        entry_time=NOW,
        entry_price=450.0,
        entry_commission=Decimal("0"),
        exit_time=NOW + timedelta(minutes=15),
        exit_price=455.0,
        exit_commission=Decimal("0"),
        realized_pnl=Decimal("50.00"),
    )
    defaults.update(overrides)
    return defaults


def test_round_trip_trade_valid():
    trade = RoundTripTrade(**_round_trip())
    assert trade.realized_pnl == Decimal("50.00")


def test_round_trip_trade_frozen_rejects_mutation():
    trade = RoundTripTrade(**_round_trip())
    with pytest.raises(ValidationError):
        trade.realized_pnl = Decimal("0")


def test_round_trip_trade_rejects_unknown_field():
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(), bogus=1)


def test_round_trip_trade_rejects_empty_strategy_id():
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(strategy_id=""))


def test_round_trip_trade_rejects_empty_symbol():
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(symbol=""))


@pytest.mark.parametrize("bad_value", [0.0, -1.0, math.inf, math.nan])
def test_round_trip_trade_rejects_invalid_quantity(bad_value):
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(quantity=bad_value))


def test_round_trip_trade_rejects_exit_before_entry():
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(entry_time=NOW, exit_time=NOW - timedelta(minutes=1)))


def test_round_trip_trade_allows_exit_equal_to_entry():
    trade = RoundTripTrade(**_round_trip(entry_time=NOW, exit_time=NOW))
    assert trade.exit_time == trade.entry_time


def test_round_trip_trade_rejects_naive_entry_time():
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(entry_time=datetime(2026, 6, 15, 14, 30)))


def test_round_trip_trade_rejects_naive_exit_time():
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(exit_time=datetime(2026, 6, 15, 14, 45)))


@pytest.mark.parametrize("bad_value", [0.0, -1.0, math.inf, math.nan])
def test_round_trip_trade_rejects_invalid_entry_price(bad_value):
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(entry_price=bad_value))


@pytest.mark.parametrize("bad_value", [0.0, -1.0, math.inf, math.nan])
def test_round_trip_trade_rejects_invalid_exit_price(bad_value):
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(exit_price=bad_value))


def test_round_trip_trade_rejects_negative_entry_commission():
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(entry_commission=Decimal("-0.01")))


def test_round_trip_trade_rejects_negative_exit_commission():
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(exit_commission=Decimal("-0.01")))


def test_round_trip_trade_rejects_non_finite_realized_pnl():
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(realized_pnl=Decimal("Infinity")))


def test_round_trip_trade_allows_negative_realized_pnl():
    trade = RoundTripTrade(**_round_trip(realized_pnl=Decimal("-25.00")))
    assert trade.realized_pnl == Decimal("-25.00")


def test_round_trip_trade_rejects_float_realized_pnl():
    with pytest.raises(ValidationError):
        RoundTripTrade.model_validate(_round_trip() | {"realized_pnl": 50.0})


def test_round_trip_trade_rejects_bool_entry_commission():
    with pytest.raises(ValidationError):
        RoundTripTrade.model_validate(_round_trip() | {"entry_commission": True})


def test_round_trip_trade_rejects_decimal_subclass_exit_commission():
    with pytest.raises(ValidationError):
        RoundTripTrade(**_round_trip(exit_commission=_HostileDecimalSubclass("0")))


def test_round_trip_trade_canonicalizes_hostile_exponent_zero_realized_pnl():
    trade = RoundTripTrade(**_round_trip(realized_pnl=Decimal("0E+999999999")))
    assert trade.realized_pnl.as_tuple() == Decimal(0).as_tuple()


# --- BacktestResult ---


def test_backtest_result_valid_with_empty_history():
    result = BacktestResult(
        config=BacktestConfig(),
        equity_curve=(),
        execution_results=(),
        round_trip_trades=(),
    )
    assert result.equity_curve == ()


def test_backtest_result_frozen_rejects_mutation():
    result = BacktestResult(
        config=BacktestConfig(), equity_curve=(), execution_results=(), round_trip_trades=()
    )
    with pytest.raises(ValidationError):
        result.equity_curve = (EquityPoint(at=NOW, cash=Decimal("1"), equity=Decimal("1")),)


def test_backtest_result_rejects_unknown_field():
    with pytest.raises(ValidationError):
        BacktestResult(
            config=BacktestConfig(),
            equity_curve=(),
            execution_results=(),
            round_trip_trades=(),
            bogus=1,
        )


def test_backtest_result_accepts_nondecreasing_equity_curve():
    points = (
        EquityPoint(at=NOW, cash=Decimal("1"), equity=Decimal("1")),
        EquityPoint(at=NOW + timedelta(minutes=15), cash=Decimal("2"), equity=Decimal("2")),
    )
    result = BacktestResult(
        config=BacktestConfig(), equity_curve=points, execution_results=(), round_trip_trades=()
    )
    assert result.equity_curve == points


def test_backtest_result_accepts_equal_consecutive_equity_curve_timestamps():
    points = (
        EquityPoint(at=NOW, cash=Decimal("1"), equity=Decimal("1")),
        EquityPoint(at=NOW, cash=Decimal("2"), equity=Decimal("2")),
    )
    result = BacktestResult(
        config=BacktestConfig(), equity_curve=points, execution_results=(), round_trip_trades=()
    )
    assert len(result.equity_curve) == 2


def test_backtest_result_rejects_out_of_order_equity_curve():
    points = (
        EquityPoint(at=NOW, cash=Decimal("1"), equity=Decimal("1")),
        EquityPoint(at=NOW - timedelta(minutes=15), cash=Decimal("2"), equity=Decimal("2")),
    )
    with pytest.raises(ValidationError):
        BacktestResult(
            config=BacktestConfig(),
            equity_curve=points,
            execution_results=(),
            round_trip_trades=(),
        )


# --- CanonicalDecimal record fields: hostile ambient context / -O ---


def test_equity_point_decimal_fields_are_exact_under_low_precision_all_traps_context():
    import decimal

    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.InvalidOperation] = True
        ctx.traps[decimal.Overflow] = True
        ctx.traps[decimal.Underflow] = True
        point = EquityPoint(at=NOW, cash=Decimal("-0"), equity=Decimal("100000.12345678"))
        with pytest.raises(ValidationError):
            EquityPoint(at=NOW, cash=Decimal("1E+999999999"), equity=Decimal("1"))

    assert point.cash.as_tuple() == Decimal(0).as_tuple()
    assert point.equity == Decimal("100000.12345678")


def test_backtest_models_hostile_decimal_validation_survives_python_optimized_mode():
    import subprocess
    import sys
    import textwrap

    script = textwrap.dedent(f"""
        import sys
        sys.path.insert(0, {str(Path(__file__).resolve().parents[2] / "src")!r})
        from datetime import UTC, datetime
        from decimal import Decimal
        from pydantic import ValidationError
        from tradebot.backtest.models import EquityPoint

        now = datetime(2026, 6, 15, 14, 30, tzinfo=UTC)
        point = EquityPoint(at=now, cash=Decimal("-0"), equity=Decimal("1"))
        assert str(point.cash) == "0", point.cash

        for bad_value in (True, 1.5, Decimal("1E+999999999")):
            try:
                EquityPoint(at=now, cash=bad_value, equity=Decimal("1"))
            except ValidationError:
                pass
            else:
                raise SystemExit(f"hostile cash {{bad_value!r}} was accepted")

        print("OK")
        """)
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout


# --- Task 5C2 rebuild: tradebot.backtest.models.AdmittedOrderInstruction
# must be the exact same runtime object as
# tradebot.execution.instruction_models.AdmittedOrderInstruction -- a moved
# class, re-exported, never a second field-equivalent copy (task-5c2-
# rebuild-brief.md, "One exact shared instruction type"). ---


def test_backtest_models_reexports_the_exact_neutral_instruction_class():
    assert AdmittedOrderInstruction is NeutralAdmittedOrderInstruction


def test_neutral_admitted_order_instruction_constructs_and_validates_identically():
    instruction = NeutralAdmittedOrderInstruction(**_instruction())
    assert type(instruction) is AdmittedOrderInstruction
    with pytest.raises(ValidationError):
        NeutralAdmittedOrderInstruction(**_instruction(quantity=0))


def test_execution_instruction_models_module_defines_no_second_dto():
    """execution.instruction_models must own AdmittedOrderInstruction's
    real definition (not merely re-import it from tradebot.backtest), and
    must not also define a second, field-equivalent instruction class --
    otherwise the "one exact shared instruction type" requirement is only
    nominally satisfied."""
    import ast
    import inspect

    import tradebot.execution.instruction_models as neutral_module

    source = inspect.getsource(neutral_module)
    tree = ast.parse(source)
    class_defs = {node.name: node for node in ast.walk(tree) if isinstance(node, ast.ClassDef)}
    assert "AdmittedOrderInstruction" in class_defs, (
        "tradebot.execution.instruction_models must define "
        "AdmittedOrderInstruction itself, not merely alias it"
    )
    instruction_like = {name for name in class_defs if "Instruction" in name}
    assert instruction_like == {"AdmittedOrderInstruction"}, (
        f"unexpected extra instruction-shaped class(es) in "
        f"execution.instruction_models: {instruction_like - {'AdmittedOrderInstruction'}}"
    )


def test_backtest_models_no_longer_defines_admitted_order_instruction_locally():
    """tradebot.backtest.models must move (not copy) the class body out --
    a lingering local `class AdmittedOrderInstruction` definition would
    mean two independent classes happen to share a name, not one moved
    type re-exported under it."""
    import ast
    import inspect

    import tradebot.backtest.models as backtest_models_module

    tree = ast.parse(inspect.getsource(backtest_models_module))
    local_class_names = {node.name for node in tree.body if isinstance(node, ast.ClassDef)}
    assert "AdmittedOrderInstruction" not in local_class_names, (
        "tradebot.backtest.models must re-export AdmittedOrderInstruction via import, "
        "not define it locally"
    )
