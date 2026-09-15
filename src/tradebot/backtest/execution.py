"""SimulatedExecutionHandler: Phase 8's deterministic execution
substitution (Task 4).

Implements three structural protocols against one caller-owned
`PortfolioLedger` and one immutable `CompositeCostModel` -- never a broker
SDK, never network/SQLite/filesystem/environment I/O:

- `tradebot.execution.handler.ExecutionHandler` -- `on_bar`/`submit`/
  `cancel` plus the broker-shaped risk-evidence reads.
- `tradebot.execution.broker_evidence_adapter.BrokerEvidenceSource` --
  `get_account`/`get_positions`/`list_open_orders`, satisfied by the same
  three methods `ExecutionHandler` already requires.
- `tradebot.execution.oto_submitter.OtoOrderPort` -- `submit_oto`/
  `recover_oto`, reproducing Phase 7's OTO parent/held-child lifecycle
  without ever importing `tradebot.execution.oto_submitter.OtoSubmitter`
  or any admission store.

`OtoOrderPort.submit_oto` deliberately carries no strategy identity and no
scaled-integer precision (Phase 7's own admission layer owns both, out of
band). This handler closes that gap with two injected, immutable
authorities -- a `client_order_id -> strategy_id` resolver and per-symbol
quantity/price scale maps -- never by parsing either fact out of an
identifier.

Every reference price, quantity, cost output, `Fill`, `Order` transition,
and commission this module computes goes through
`tradebot.backtest.costs.CompositeCostModel` or an exact-Decimal helper
below -- never plain float or Decimal-context-consulting arithmetic -- so
every outcome is identical under a hostile ambient Decimal context and
under `python -O` (docs/superpowers/specs/2026-08-08-phase-8-backtesting-
design.md, "Simulated execution and costs").
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from types import MappingProxyType

from tradebot.backtest.costs import CompositeCostModel, _bps_fraction_of
from tradebot.backtest.models import AdmittedOrderInstruction, EquityPoint, ExecutionResult
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.core.exposure_ledger import (
    _exact_decimal_from_parts,
    _exact_difference,
    _exact_product,
    _exact_sum,
)
from tradebot.core.models import (
    AccountInfo,
    Bar,
    Fill,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    TimeInForce,
)
from tradebot.core.scaled_decimal import (
    MAX_SUPPORTED_SCALE,
    RoundingDirection,
    from_scaled_int,
    to_scaled_int,
)
from tradebot.execution.admission.models import ResolvedChildEvidence
from tradebot.execution.oto_submitter import OtoParentSubmissionResult
from tradebot.execution.replacement_models import (
    ReplacementOutcome,
    ReplacementReconciliationEvidence,
    ReplacementResult,
)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
"""The handler's own event clock before any bar has ever been processed.
`PortfolioLedger.account_info`/`.mark` only ever reject an `at`/`bar.end`
that precedes their own internally tracked clock, which starts at `None`
(unconditionally accepting) -- so this sentinel only has to be a valid,
safely-early UTC timestamp, never a value anything compares data against."""

_SUPPORTED_ORDER_TYPES = (OrderType.MARKET, OrderType.LIMIT, OrderType.STOP, OrderType.STOP_LIMIT)


def _require_canonical_string(name: str, value: object) -> str:
    """Reject anything but a genuine, non-empty, built-in `str` that is
    already its own stripped form (mirrors
    `tradebot.backtest.portfolio._require_canonical_string`)."""
    if (
        type(value) is not str
        or not value
        or value != value.strip()
        or len(value) > 128
        or any(character.isspace() or not character.isprintable() for character in value)
    ):
        raise ValueError(
            f"{name} must be a canonical non-empty identifier of at most 128 printable "
            f"non-whitespace characters, got {value!r}"
        )
    return value


def _require_exact_scale(name: str, value: Decimal, scale: int) -> None:
    """Cheaply reject a Decimal with more than `scale` fractional digits,
    reading its own (sign, digits, exponent) tuple directly (mirrors
    `tradebot.backtest.portfolio._require_exact_scale`)."""
    _sign, digits, exponent = value.as_tuple()
    if all(digit == 0 for digit in digits):
        return
    if -exponent > scale:
        raise ValueError(f"{name} must have at most {scale} fractional digits, got {value!r}")


def _positive_float_to_exact_decimal(name: str, value: object) -> Decimal:
    """Convert a genuine, finite, positive built-in `float` to an exact
    Decimal bounded to `MAX_SUPPORTED_SCALE` fractional digits (mirrors
    `tradebot.backtest.portfolio._float_to_scaled_units`'s own exactness
    discipline, stopping short of the scaled-integer conversion itself)."""
    if type(value) is not float:
        raise ValueError(f"{name} must be a built-in float, got {type(value).__name__}")
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite float, got {value!r}")
    decimal_value = Decimal(str(value))
    _require_exact_scale(name, decimal_value, MAX_SUPPORTED_SCALE)
    # Proves `value` fits the repository's signed-64-bit, MAX_SUPPORTED_SCALE
    # domain *at submission* -- a huge finite float (e.g. 1e100) must never
    # create an order that can only fail later, at fill/portfolio time (see
    # module docstring, Finding 7). The scaled int itself is discarded; only
    # `to_scaled_int`'s own bound check matters here.
    to_scaled_int(decimal_value, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR)
    return decimal_value


def _positive_float_to_bar_price_decimal(name: str, value: object) -> Decimal:
    """Bar OHLC is high-precision observational market data, not a
    submitted order field -- a real provider can and does report more
    than `MAX_SUPPORTED_SCALE` fractional digits (Task 8 acquisition
    evidence: a real Alpaca BTC/USD hourly close of 22136.884881415 has
    nine), and this must never be rejected merely for that. This only
    proves the value is a genuine positive finite float whose magnitude
    fits the signed-64-bit `MAX_SUPPORTED_SCALE`-scaled domain at all
    (overflow safety -- the same discard-only pattern
    `_positive_float_to_exact_decimal` uses for a submitted quantity/
    price) and returns it entirely unrounded, at full observed precision.
    A symbol's own price_scale is applied later, only at the point a
    value actually becomes a trigger/reference/fill price, in the
    direction that is never favorable to the trader for that order's side
    (see `_reference_price`)."""
    if type(value) is not float:
        raise ValueError(f"{name} must be a built-in float, got {type(value).__name__}")
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite float, got {value!r}")
    decimal_value = Decimal(str(value))
    to_scaled_int(decimal_value, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR)
    return decimal_value


def _bar_volume_capacity_units(name: str, value: object, quantity_scale: int) -> int:
    """Bar volume is liquidity capacity, not a submitted quantity: convert
    it directly to this symbol's own executable quantity-scale integer
    units, flooring -- conservative and deterministic, this can never
    grant more fill capacity than the bar actually reported, and never
    scales a coarser provider figure up into a finer domain.
    `to_scaled_int` itself proves the signed-64-bit bound and rejects a
    nonfinite value; every subsequent FIFO allocation this bar walks
    these integer units directly, converting back to Decimal only at the
    boundary where a fill is actually built (see `_plan_fill_one`)."""
    if type(value) is not float:
        raise ValueError(f"{name} must be a built-in float, got {type(value).__name__}")
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{name} must be a non-negative finite float, got {value!r}")
    decimal_value = Decimal(str(value))
    return to_scaled_int(decimal_value, quantity_scale, RoundingDirection.FLOOR)


def _require_supported_scale(name: str, value: object) -> int:
    if type(value) is not int or not (0 <= value <= MAX_SUPPORTED_SCALE):
        raise ValueError(
            f"{name} must be an exact int in [0, {MAX_SUPPORTED_SCALE}], got {value!r}"
        )
    return value


def _canonicalize_scale_map(name: str, mapping: object) -> Mapping[str, int]:
    """Defensively copy a caller-supplied symbol->scale mapping into a new,
    independently validated, immutable `MappingProxyType` -- the handler
    never trusts a caller-retained mutable dict, and never accepts a
    missing or out-of-domain scale (see module docstring)."""
    if not isinstance(mapping, Mapping):
        raise ValueError(f"{name} must be a mapping, got {type(mapping).__name__}")
    canonical: dict[str, int] = {}
    for key, value in mapping.items():
        symbol = _require_canonical_string(f"{name} key", key)
        canonical[symbol] = _require_supported_scale(f"{name}[{symbol!r}]", value)
    return MappingProxyType(canonical)


def _broker_order_id(client_order_id: str) -> str:
    return f"sim-broker-{client_order_id}"


def _oto_child_client_order_id(parent_client_order_id: str) -> str:
    return f"{parent_client_order_id}-oto-stop"


def _fill_id(client_order_id: str, cumulative_quantity: Decimal) -> str:
    """A stable, hash-derived fill ID bound to exactly this client ID and
    this new cumulative filled quantity -- deterministic across replays,
    unique across successive partial fills of the same order."""
    digest = hashlib.sha256(
        f"{client_order_id}\x1f{format(cumulative_quantity, 'f')}".encode()
    ).hexdigest()
    return f"sim-fill-{digest[:32]}"


def _reference_price(
    order: Order, bar: Bar, price_scale: int, *, activated: bool = False
) -> tuple[Decimal | None, bool]:
    """The pessimistic-cost-adjustment-free reference price for `order`
    against `bar`, or `None` if `order` does not trigger on this bar at
    all (docs/superpowers/specs/2026-08-08-phase-8-backtesting-design.md,
    "Simulated execution and costs"). Every trigger comparison below reads
    `bar`'s own full, unrounded observational precision -- a Decimal
    comparison never loses precision or needs a rounding direction, so
    high/low/open/close/limit/stop all compare exactly regardless of how
    many fractional digits a real provider reported. Only the value
    actually returned as a reference/fill price is quantized, to
    `price_scale`, in whichever direction is never favorable to the
    trader for `order.side` (CEIL for a BUY, FLOOR for a SELL -- the same
    convention `SimulatedExecutionHandler._plan_fill_one` already uses to
    requantize the cost-model-adjusted execution price)."""
    direction = RoundingDirection.CEIL if order.side is OrderSide.BUY else RoundingDirection.FLOOR

    def _pessimistic(value: Decimal) -> Decimal:
        return from_scaled_int(to_scaled_int(value, price_scale, direction), price_scale)

    open_ = Decimal(str(bar.open))
    if order.order_type is OrderType.MARKET:
        return _pessimistic(open_), False
    high = Decimal(str(bar.high))
    low = Decimal(str(bar.low))
    if order.order_type is OrderType.LIMIT:
        limit = Decimal(str(order.limit_price))
        if order.side is OrderSide.BUY:
            return (_pessimistic(min(limit, open_)) if low <= limit else None), False
        return (_pessimistic(max(limit, open_)) if high >= limit else None), False
    if order.order_type is OrderType.STOP:
        stop = Decimal(str(order.stop_price))
        if order.side is OrderSide.SELL:
            return (_pessimistic(min(stop, open_)) if low <= stop else None), False
        return (_pessimistic(max(stop, open_)) if high >= stop else None), False
    if order.order_type is OrderType.STOP_LIMIT:
        stop = Decimal(str(order.stop_price))
        limit = Decimal(str(order.limit_price))
        if activated:
            return (_pessimistic(max(limit, open_)) if high >= limit else None), True
        if open_ <= stop:
            return (_pessimistic(max(limit, open_)) if high >= limit else None), True
        if low <= stop:
            close_ = Decimal(str(bar.close))
            return (_pessimistic(max(limit, close_)) if close_ >= limit else None), True
        return None, False
    raise ValueError(f"_reference_price: unsupported order_type {order.order_type!r}")


def _order_identity_shape(order: Order) -> tuple[object, ...]:
    """The subset of `Order` fields that can never legitimately change once
    submitted -- everything except lifecycle (`status`, `filled_quantity`,
    `filled_avg_price`, `updated_at`). Comparing this shape, not full
    `Order` equality, is what lets a parent/child progress through its own
    real lifecycle (e.g. SUBMITTED -> FILLED) between two OTO evidence
    reconstructions without ever tripping the internal-consistency check
    below (Finding 4: mutation isolation / replay coherence)."""
    return (
        order.client_order_id,
        order.symbol,
        order.side,
        order.order_type,
        order.time_in_force,
        order.quantity,
        order.limit_price,
        order.stop_price,
        order.broker_order_id,
    )


@dataclass(frozen=True)
class _OtoRecord:
    """This handler's own immutable internal authority for one OTO
    submission -- never the caller-facing `OtoParentSubmissionResult`
    itself, which is a plain mutable object (Finding 4). A fresh
    `OtoParentSubmissionResult` is reconstructed from this record on every
    return -- initial submission, identical retry, and recovery -- so a
    caller mutating one returned object can never corrupt this handler's
    own idempotency/recovery evidence or any other object it has returned
    or will return."""

    strategy_id: str
    parent_client_order_id: str
    child_client_order_id: str
    parent_broker_order_id: str
    parent_status: str
    parent_filled_quantity: float
    child: ResolvedChildEvidence
    parent_shape: tuple[object, ...]
    child_shape: tuple[object, ...]


@dataclass(frozen=True)
class _FillPlan:
    """The entire precomputed outcome of one order triggering against one
    bar -- every value already validated/computed from local state only.
    `on_bar` collects one of these per triggering order, proves the whole
    batch (every fill plus the bar's own closing mark) via
    `PortfolioLedger.preflight_bar`, and only then commits every field here
    for real -- so a failure anywhere in that batch (a later order's
    rejected fill, or the closing mark itself) leaves every order,
    execution-result, and ledger surface exactly as it was (Finding 2:
    atomic bar rejection)."""

    client_order_id: str
    fill: Fill
    commission: Decimal
    strategy_id: str
    new_order: Order
    execution_result: ExecutionResult
    new_cumulative_qty: Decimal
    new_weighted_numerator_units: int
    new_cumulative_commission: Decimal
    activated_children: Mapping[str, Order]


def _replace_order(order: Order, **updates: object) -> Order:
    """Ordinary, re-validated `Order` state transition -- never
    `Order.model_copy(update=...)`, which bypasses `Order`'s own
    `_validate` model validator entirely. Every cancel, child cascade/
    activation, and partial/full fill transition in this module goes
    through this one helper (docs/superpowers/sdd/2026-08-08-phase-8-
    backtesting/task-4-brief.md, Finding 9)."""
    return Order(**{**order.model_dump(warnings=False), **updates})


class SimulatedExecutionHandler:
    """See module docstring. Constructed once per backtest run against a
    caller-owned `PortfolioLedger`; every method is deterministic and,
    where the spec requires it, idempotent under an identical replay."""

    def __init__(
        self,
        ledger: PortfolioLedger,
        cost_model: CompositeCostModel,
        strategy_resolver: Callable[[str], str],
        quantity_scales: Mapping[str, int],
        price_scales: Mapping[str, int],
    ) -> None:
        if type(ledger) is not PortfolioLedger:
            raise ValueError(
                f"SimulatedExecutionHandler: ledger must be a PortfolioLedger, got {ledger!r}"
            )
        if type(cost_model) is not CompositeCostModel:
            raise ValueError(
                "SimulatedExecutionHandler: cost_model must be a CompositeCostModel, got "
                f"{cost_model!r}"
            )
        if not callable(strategy_resolver):
            raise ValueError("SimulatedExecutionHandler: strategy_resolver must be callable")

        self._ledger = ledger
        self._cost_model = cost_model
        self._strategy_resolver = strategy_resolver
        self._quantity_scales = _canonicalize_scale_map("quantity_scales", quantity_scales)
        self._price_scales = _canonicalize_scale_map("price_scales", price_scales)

        self._orders: dict[str, Order] = {}
        self._instructions: dict[str, AdmittedOrderInstruction] = {}
        self._strategy_id_by_client_id: dict[str, str] = {}
        self._source_end_by_client_id: dict[str, datetime] = {}
        self._order_quantity_decimal: dict[str, Decimal] = {}
        self._filled_quantity_decimal: dict[str, Decimal] = {}
        self._weighted_price_numerator_units: dict[str, int] = {}
        """Per client_order_id, the running sum of `execution_price_units *
        fillable_qty_units` across every fill applied so far -- both
        already scaled to `MAX_SUPPORTED_SCALE`, so this numerator is
        implicitly double-scaled, matching `PortfolioLedger.positions`'s
        own weighted-average technique exactly. `filled_avg_price` is
        computed from this via one plain integer floor division, never a
        context-consulting Decimal division (Finding 3)."""
        self._cumulative_commission_decimal: dict[str, Decimal] = {}
        """Per client_order_id, the cost model's own total commission for
        the order's cumulative filled quantity so far -- each fill charges
        only the exact difference from this running total, never a fresh
        per-order/minimum commission per partial fill (Finding 1)."""
        self._children_by_parent: dict[str, list[str]] = {}
        self._submission_order: list[str] = []
        self._orders_by_symbol: dict[str, list[str]] = {}
        self._oto_by_parent: dict[str, _OtoRecord] = {}
        self._stop_limit_activated: dict[str, bool] = {}
        self._replacement_target_by_client_id: dict[str, str] = {}
        self._last_bar_by_symbol: dict[str, Bar] = {}
        self._execution_results: list[ExecutionResult] = []
        self._equity_curve: list[EquityPoint] = []
        self._clock: datetime | None = None

    # --- risk evidence (ExecutionHandler / BrokerEvidenceSource) ---

    def get_account(self) -> AccountInfo:
        return self._ledger.account_info(self._current_clock())

    def get_positions(self) -> list[Position]:
        return list(self._ledger.positions())

    def list_open_orders(self) -> list[Order]:
        return [
            self._orders[client_order_id]
            for client_order_id in self._submission_order
            if not self._orders[client_order_id].status.is_terminal
        ]

    def get_order(self, client_order_id: str) -> Order | None:
        return self._orders.get(client_order_id)

    @property
    def execution_results(self) -> tuple[ExecutionResult, ...]:
        return tuple(self._execution_results)

    @property
    def equity_curve(self) -> tuple[EquityPoint, ...]:
        return tuple(self._equity_curve)

    @property
    def latest_equity_point(self) -> EquityPoint | None:
        return self._equity_curve[-1] if self._equity_curve else None

    def _current_clock(self) -> datetime:
        return self._clock if self._clock is not None else _EPOCH

    # --- ordinary submission (ExecutionHandler) ---

    def submit(self, instruction: AdmittedOrderInstruction) -> Order:
        if type(instruction) is not AdmittedOrderInstruction:
            raise ValueError(
                "SimulatedExecutionHandler.submit: instruction must be an "
                f"AdmittedOrderInstruction, got {instruction!r}"
            )
        instruction = AdmittedOrderInstruction.model_validate(
            instruction.model_dump(warnings=False)
        )
        client_order_id = _require_canonical_string(
            "AdmittedOrderInstruction.instruction_id", instruction.instruction_id
        )
        _require_canonical_string("AdmittedOrderInstruction.strategy_id", instruction.strategy_id)
        _require_canonical_string("AdmittedOrderInstruction.symbol", instruction.symbol)

        existing_instruction = self._instructions.get(client_order_id)
        if existing_instruction is not None:
            if existing_instruction == instruction:
                return self._orders[client_order_id]
            raise ValueError(f"submit: conflicting retry for instruction_id {client_order_id!r}")
        if client_order_id in self._orders:
            raise ValueError(
                f"submit: ambiguous shape -- instruction_id {client_order_id!r} is already used "
                "by a different submission path"
            )

        if instruction.order_type not in _SUPPORTED_ORDER_TYPES:
            raise ValueError(f"submit: unsupported order_type {instruction.order_type!r}")

        # Fail-closed order shape (Finding 3): each supported order_type
        # permits exactly its own required price field and no other --
        # never a MARKET carrying a silently-ignored limit_price, nor a
        # LIMIT/STOP carrying the other type's price field.
        if instruction.order_type is OrderType.MARKET:
            if instruction.limit_price is not None or instruction.stop_price is not None:
                raise ValueError(
                    "submit: a MARKET order must not carry a limit_price or stop_price"
                )
        elif instruction.order_type is OrderType.LIMIT:
            if instruction.limit_price is None or instruction.stop_price is not None:
                raise ValueError(
                    "submit: a LIMIT order requires exactly limit_price and no stop_price"
                )
        elif instruction.order_type is OrderType.STOP:
            if instruction.stop_price is None or instruction.limit_price is not None:
                raise ValueError(
                    "submit: a STOP order requires exactly stop_price and no limit_price"
                )
        elif instruction.order_type is OrderType.STOP_LIMIT:
            if instruction.stop_price is None or instruction.limit_price is None:
                raise ValueError(
                    "submit: a STOP_LIMIT order requires exactly stop_price and limit_price"
                )
            if instruction.side is not OrderSide.SELL:
                raise ValueError("submit: STOP_LIMIT is only implemented for SELL")

        quantity_decimal = _positive_float_to_exact_decimal(
            "AdmittedOrderInstruction.quantity", instruction.quantity
        )
        limit_decimal = (
            _positive_float_to_exact_decimal(
                "AdmittedOrderInstruction.limit_price", instruction.limit_price
            )
            if instruction.limit_price is not None
            else None
        )
        stop_decimal = (
            _positive_float_to_exact_decimal(
                "AdmittedOrderInstruction.stop_price", instruction.stop_price
            )
            if instruction.stop_price is not None
            else None
        )

        # Finding (Phase 9 REVISE): the checks just above only bound every
        # value to the generic MAX_SUPPORTED_SCALE(8) domain -- exactly like
        # `submit_oto` used to before its own remediation. This symbol's own
        # (typically coarser) quantity_scale/price_scale evidence must be
        # required and enforced here too, before any state mutation below,
        # so an off-symbol-scale value (e.g. SPY dust beyond its own
        # quantity_scale) is rejected at submission -- never silently
        # accepted and left to surprise a later fill/portfolio boundary.
        quantity_scale = self._quantity_scales.get(instruction.symbol)
        if quantity_scale is None:
            raise ValueError(
                f"submit: missing quantity_scale evidence for symbol {instruction.symbol!r}"
            )
        _require_exact_scale("submit.quantity", quantity_decimal, quantity_scale)
        if limit_decimal is not None or stop_decimal is not None:
            price_scale = self._price_scales.get(instruction.symbol)
            if price_scale is None:
                raise ValueError(
                    f"submit: missing price_scale evidence for symbol {instruction.symbol!r}"
                )
            if limit_decimal is not None:
                _require_exact_scale("submit.limit_price", limit_decimal, price_scale)
            if stop_decimal is not None:
                _require_exact_scale("submit.stop_price", stop_decimal, price_scale)

        parent_order: Order | None = None
        if instruction.parent_instruction_id is not None:
            parent_client_order_id = _require_canonical_string(
                "AdmittedOrderInstruction.parent_instruction_id",
                instruction.parent_instruction_id,
            )
            parent_order = self._orders.get(parent_client_order_id)
            if parent_order is None:
                raise ValueError(
                    "submit: impossible parent link -- parent_instruction_id "
                    f"{parent_client_order_id!r} is not a known order"
                )
            # Direct child binding: a parent-linked child must be an exact
            # protective shape -- BUY parent, SELL STOP child, same
            # strategy/symbol/quantity -- rejected before any mutation
            # (Finding 5). A parent that can no longer ever reach the fill
            # condition that would activate this child (e.g. already
            # CANCELED) is an impossible link too -- only a still-viable
            # BUY lifecycle may receive a new protective child (Finding 3).
            if parent_order.status not in (
                OrderStatus.SUBMITTED,
                OrderStatus.PARTIALLY_FILLED,
                OrderStatus.FILLED,
            ):
                raise ValueError(
                    "submit: a parent-linked child requires a viable BUY parent lifecycle, got "
                    f"parent status {parent_order.status!r}"
                )
            if parent_order.side is not OrderSide.BUY:
                raise ValueError(
                    "submit: a parent-linked child requires a BUY parent order, got parent "
                    f"side {parent_order.side!r}"
                )
            if instruction.side is not OrderSide.SELL:
                raise ValueError(
                    f"submit: a parent-linked child must be a SELL order, got {instruction.side!r}"
                )
            if instruction.order_type not in (OrderType.STOP, OrderType.STOP_LIMIT):
                raise ValueError(
                    "submit: a parent-linked child must be a STOP or STOP_LIMIT order, got "
                    f"{instruction.order_type!r}"
                )
            if instruction.symbol != parent_order.symbol:
                raise ValueError(
                    "submit: a parent-linked child must share its parent's symbol: child="
                    f"{instruction.symbol!r} parent={parent_order.symbol!r}"
                )
            parent_strategy_id = self._strategy_id_by_client_id[parent_client_order_id]
            if instruction.strategy_id != parent_strategy_id:
                raise ValueError(
                    "submit: a parent-linked child must share its parent's strategy_id: child="
                    f"{instruction.strategy_id!r} parent={parent_strategy_id!r}"
                )
            parent_quantity_decimal = self._order_quantity_decimal[parent_client_order_id]
            if quantity_decimal != parent_quantity_decimal:
                raise ValueError(
                    "submit: a parent-linked child must match its parent's exact quantity: "
                    f"child={quantity_decimal!r} parent={parent_quantity_decimal!r}"
                )

        initial_status = (
            OrderStatus.HELD
            if parent_order is not None and parent_order.status is not OrderStatus.FILLED
            else OrderStatus.SUBMITTED
        )
        now = self._current_clock()

        order = Order(
            client_order_id=client_order_id,
            symbol=instruction.symbol,
            side=instruction.side,
            quantity=instruction.quantity,
            order_type=instruction.order_type,
            time_in_force=instruction.time_in_force,
            status=initial_status,
            limit_price=instruction.limit_price,
            stop_price=instruction.stop_price,
            broker_order_id=_broker_order_id(client_order_id),
            filled_quantity=0.0,
            submitted_at=now,
            updated_at=now,
        )

        self._instructions[client_order_id] = instruction
        self._orders[client_order_id] = order
        self._strategy_id_by_client_id[client_order_id] = instruction.strategy_id
        self._source_end_by_client_id[client_order_id] = instruction.source_bar_end
        self._order_quantity_decimal[client_order_id] = quantity_decimal
        self._filled_quantity_decimal[client_order_id] = Decimal(0)
        self._weighted_price_numerator_units[client_order_id] = 0
        self._cumulative_commission_decimal[client_order_id] = Decimal(0)
        self._submission_order.append(client_order_id)
        self._orders_by_symbol.setdefault(instruction.symbol, []).append(client_order_id)
        if instruction.parent_instruction_id is not None:
            self._children_by_parent.setdefault(instruction.parent_instruction_id, []).append(
                client_order_id
            )
        if instruction.order_type is OrderType.STOP_LIMIT:
            self._stop_limit_activated[client_order_id] = False

        return order

    def cancel(self, client_order_id: str) -> Order:
        client_order_id = _require_canonical_string("cancel.client_order_id", client_order_id)
        order = self._orders.get(client_order_id)
        if order is None:
            raise ValueError(f"cancel: unknown client_order_id {client_order_id!r}")
        if order.status.is_terminal:
            raise ValueError(
                f"cancel: order {client_order_id!r} is already terminal ({order.status!r})"
            )
        now = self._current_clock()
        updated = _replace_order(order, status=OrderStatus.CANCELED, updated_at=now)
        child_updates: dict[str, Order] = {}
        for child_id in self._children_by_parent.get(client_order_id, ()):
            child = self._orders[child_id]
            if child.status is OrderStatus.HELD:
                child_updates[child_id] = _replace_order(
                    child, status=OrderStatus.CANCELED, updated_at=now
                )

        # Every transition above is already validated; commit only now,
        # never partially (Finding 9).
        self._orders[client_order_id] = updated
        for child_id, canceled_child in child_updates.items():
            self._orders[child_id] = canceled_child
        return updated

    def _validated_execution_bookkeeping(self, client_order_id: str, order: Order) -> Decimal:
        """Authenticate one stored order against every exact fill accumulator."""
        quantity = self._order_quantity_decimal.get(client_order_id)
        filled = self._filled_quantity_decimal.get(client_order_id)
        weighted_units = self._weighted_price_numerator_units.get(client_order_id)
        commission = self._cumulative_commission_decimal.get(client_order_id)
        source_end = self._source_end_by_client_id.get(client_order_id)
        if (
            type(quantity) is not Decimal
            or type(filled) is not Decimal
            or type(weighted_units) is not int
            or type(commission) is not Decimal
            or type(order.quantity) is not float
            or type(order.filled_quantity) is not float
            or type(order.status) is not OrderStatus
            or type(source_end) is not datetime
            or source_end.tzinfo is None
            or source_end.utcoffset() != UTC.utcoffset(source_end)
            or (order.submitted_at is not None and type(order.submitted_at) is not datetime)
            or (order.updated_at is not None and type(order.updated_at) is not datetime)
        ):
            raise ValueError("replace_protection: OTO fill bookkeeping has non-exact storage types")
        now = self._current_clock()
        for timestamp_name, timestamp in (
            ("source", source_end),
            ("submitted_at", order.submitted_at),
            ("updated_at", order.updated_at),
        ):
            if timestamp is None:
                continue
            if (
                type(timestamp) is not datetime
                or timestamp.tzinfo is None
                or timestamp.utcoffset() != UTC.utcoffset(timestamp)
                or timestamp > now
            ):
                raise ValueError(
                    "replace_protection: OTO timestamp evidence is non-UTC or follows the "
                    f"handler clock ({timestamp_name})"
                )
        if (
            order.submitted_at is not None
            and order.updated_at is not None
            and order.updated_at < order.submitted_at
        ):
            raise ValueError("replace_protection: OTO updated_at precedes submitted_at")
        if quantity != Decimal(str(order.quantity)) or filled != Decimal(
            str(order.filled_quantity)
        ):
            raise ValueError("replace_protection: OTO fill bookkeeping disagrees with stored order")
        if (
            order.status
            in (
                OrderStatus.PENDING_SUBMIT,
                OrderStatus.SUBMITTED,
                OrderStatus.HELD,
            )
            and filled != 0
        ):
            raise ValueError("replace_protection: live OTO order has nonzero fill evidence")
        if order.status is OrderStatus.PARTIALLY_FILLED and not (0 < filled < quantity):
            raise ValueError("replace_protection: partial OTO lifecycle evidence is inconsistent")
        if order.status is OrderStatus.FILLED and filled != quantity:
            raise ValueError("replace_protection: filled OTO lifecycle evidence is inconsistent")
        if filled == quantity and order.status is not OrderStatus.FILLED:
            raise ValueError("replace_protection: full OTO fill must have FILLED lifecycle status")
        if order.status is OrderStatus.REJECTED and filled != 0:
            raise ValueError("replace_protection: rejected OTO order has fill evidence")
        if filled == 0:
            if weighted_units != 0 or commission != 0 or order.filled_avg_price is not None:
                raise ValueError("replace_protection: unfilled OTO has nonzero fill bookkeeping")
            return quantity

        filled_units = to_scaled_int(filled, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR)
        if weighted_units <= 0 or type(order.filled_avg_price) is not float:
            raise ValueError("replace_protection: filled OTO lacks weighted-price evidence")
        avg_decimal = Decimal(str(order.filled_avg_price))
        # `order.filled_avg_price` is the public, price_scale-floored value
        # `_plan_fill_one` derives (Phase 9 remediation, producer/consumer
        # boundary with `ExecutionLifecycleStore`) -- reconstructed here the
        # identical way, from the same exact `weighted_units`/`filled_units`
        # MAX_SUPPORTED_SCALE accumulators, never at MAX_SUPPORTED_SCALE
        # itself.
        price_scale = self._price_scales.get(order.symbol)
        if price_scale is None:
            raise ValueError(
                f"replace_protection: missing price_scale evidence for symbol {order.symbol!r}"
            )
        reconstructed_avg = from_scaled_int(
            (weighted_units * 10**price_scale) // (filled_units * 10**MAX_SUPPORTED_SCALE),
            price_scale,
        )
        # Codex Ultra follow-up remediation: `commission` is this order's
        # raw, uncapped, unquantized cumulative commission (see
        # `_plan_fill_one`'s own Finding 1 remediation) -- it must never be
        # compared against `CompositeCostModel.commission`'s minimum-
        # applied, MAX_SUPPORTED_SCALE-CEIL-quantized result, which is also
        # driven by `avg_decimal`, a *floored* average price. Both
        # divergences are real: the minimum floor and CEIL quantization
        # never apply to the raw accumulator at all, and a multi-price
        # order's floored average silently misprices the notional a
        # one-shot recomputation would use. Reconstructed here instead,
        # `expected_raw_commission` mirrors `_plan_fill_one`'s own exact
        # formula directly -- `weighted_units` is this order's exact
        # cumulative notional numerator (each fill's own
        # MAX_SUPPORTED_SCALE-exact price/quantity scaled-int product,
        # summed -- see `_plan_fill_one`), never re-derived through the
        # lossy average, so this reconstruction is exact regardless of how
        # many distinct prices this order filled at.
        schedule = self._cost_model.commission_schedule
        exact_cumulative_notional = _exact_decimal_from_parts(
            weighted_units, -2 * MAX_SUPPORTED_SCALE
        )
        expected_raw_commission = _exact_sum(
            (
                schedule.per_order,
                _exact_product(schedule.per_unit, filled),
                _bps_fraction_of(exact_cumulative_notional, schedule.commission_bps),
            )
        )
        if reconstructed_avg != avg_decimal or commission != expected_raw_commission:
            raise ValueError("replace_protection: OTO weighted-price/commission evidence conflicts")
        return quantity

    def replace_protection(
        self, *, target_client_order_id: str, replacement: AdmittedOrderInstruction
    ) -> ReplacementResult:
        """Phase 8 Task 5C: one atomic in-memory replacement of a still-live
        protective-stop order -- never a separate cancel step followed by a
        separate submit step (see the dedicated architecture test). Every
        field of `replacement` is validated before any mutation, mirroring
        `submit`'s own hardened shape checks for a non-parent-linked order
        -- a protective-exit replacement is never itself an OTO child."""
        target_client_order_id = _require_canonical_string(
            "replace_protection.target_client_order_id", target_client_order_id
        )
        if type(replacement) is not AdmittedOrderInstruction:
            raise ValueError(
                "SimulatedExecutionHandler.replace_protection: replacement must be an "
                f"AdmittedOrderInstruction, got {replacement!r}"
            )
        replacement = AdmittedOrderInstruction.model_validate(
            replacement.model_dump(warnings=False)
        )
        if replacement.parent_instruction_id is not None:
            raise ValueError(
                "replace_protection: replacement must not itself be an OTO child "
                "(parent_instruction_id must be None)"
            )
        replacement_client_order_id = _require_canonical_string(
            "AdmittedOrderInstruction.instruction_id", replacement.instruction_id
        )
        if replacement_client_order_id == target_client_order_id:
            raise ValueError(
                "replace_protection: replacement.instruction_id must differ from "
                "target_client_order_id"
            )
        _require_canonical_string("AdmittedOrderInstruction.strategy_id", replacement.strategy_id)
        _require_canonical_string("AdmittedOrderInstruction.symbol", replacement.symbol)

        target = self._orders.get(target_client_order_id)
        if target is None:
            raise ValueError(
                f"replace_protection: unknown target_client_order_id {target_client_order_id!r}"
            )

        # Authenticate one and only one immutable OTO authority before any
        # lifecycle classification.  Ordinary submit() also maintains the
        # parent/child index, so that index alone is never proof of a
        # protective OTO obligation.
        matching_records = [
            (parent_id, record)
            for parent_id, record in self._oto_by_parent.items()
            if record.child_client_order_id == target_client_order_id
        ]
        if len(matching_records) != 1:
            raise ValueError(
                "replace_protection: target must have exactly one handler-owned OTO record"
            )
        parent_id, oto_record = matching_records[0]
        if (
            parent_id != oto_record.parent_client_order_id
            or self._children_by_parent.get(parent_id) != [target_client_order_id]
            or target_client_order_id in self._instructions
            or parent_id in self._instructions
        ):
            raise ValueError("replace_protection: internal OTO identity indexes are inconsistent")
        # Revalidates both stored Order immutable shapes against the OTO
        # record.  It intentionally permits legitimate lifecycle changes.
        self._reconstruct_oto_result(oto_record)
        child_evidence = oto_record.child
        target_quantity_decimal = self._validated_execution_bookkeeping(
            target_client_order_id, target
        )
        parent = self._orders[parent_id]
        self._validated_execution_bookkeeping(parent_id, parent)
        parent_quantity_decimal = self._order_quantity_decimal[parent_id]
        parent_filled_decimal = self._filled_quantity_decimal[parent_id]
        partial_entry_parent = (
            parent.status in (OrderStatus.PARTIALLY_FILLED, OrderStatus.CANCELED)
            and Decimal(0) < parent_filled_decimal < parent_quantity_decimal
        )
        if (
            target.status
            in (
                OrderStatus.SUBMITTED,
                OrderStatus.PARTIALLY_FILLED,
                OrderStatus.FILLED,
            )
            and parent.status is not OrderStatus.FILLED
            and not partial_entry_parent
        ):
            raise ValueError(
                "replace_protection: live/filled OTO child requires an authenticated filled or "
                "partial-entry parent"
            )
        if target.status is OrderStatus.HELD and parent.status is OrderStatus.FILLED:
            raise ValueError(
                "replace_protection: HELD OTO child conflicts with an already FILLED parent"
            )
        quantity_scale = self._quantity_scales.get(target.symbol)
        price_scale = self._price_scales.get(target.symbol)
        if (
            child_evidence.child_client_order_id != target_client_order_id
            or child_evidence.broker_child_order_id != target.broker_order_id
            or child_evidence.symbol != target.symbol
            or child_evidence.side != "sell"
            or child_evidence.order_type not in {"stop", "stop_limit"}
            or child_evidence.time_in_force != target.time_in_force.value
            or target.side is not OrderSide.SELL
            or target.order_type
            is not (OrderType.STOP if child_evidence.order_type == "stop" else OrderType.STOP_LIMIT)
            or child_evidence.status != "held"
            or quantity_scale != child_evidence.quantity_scale
            or price_scale != child_evidence.price_scale
            or Decimal(str(target.quantity)) != target_quantity_decimal
            or (
                partial_entry_parent
                and (
                    target_quantity_decimal != parent_filled_decimal
                    or to_scaled_int(
                        parent_quantity_decimal,
                        child_evidence.quantity_scale,
                        RoundingDirection.FLOOR,
                    )
                    != child_evidence.quantity
                )
            )
            or (
                not partial_entry_parent
                and to_scaled_int(
                    target_quantity_decimal,
                    child_evidence.quantity_scale,
                    RoundingDirection.FLOOR,
                )
                != child_evidence.quantity
            )
            or to_scaled_int(
                Decimal(str(target.stop_price)),
                child_evidence.price_scale,
                RoundingDirection.CEIL,
            )
            != child_evidence.stop_price
            or (
                child_evidence.order_type == "stop_limit"
                and (
                    child_evidence.limit_price is None
                    or target.limit_price is None
                    or to_scaled_int(
                        Decimal(str(target.limit_price)),
                        child_evidence.price_scale,
                        RoundingDirection.FLOOR,
                    )
                    != child_evidence.limit_price
                )
            )
            or self._strategy_id_by_client_id.get(target_client_order_id) != oto_record.strategy_id
            or self._strategy_id_by_client_id.get(parent_id) != oto_record.strategy_id
            or self._source_end_by_client_id.get(target_client_order_id) != target.submitted_at
            or self._source_end_by_client_id.get(parent_id) != parent.submitted_at
            or self._submission_order.count(target_client_order_id) != 1
            or self._submission_order.count(parent_id) != 1
            or self._orders_by_symbol.get(target.symbol, []).count(target_client_order_id) != 1
            or self._orders_by_symbol.get(target.symbol, []).count(parent_id) != 1
            or sum(ids.count(target_client_order_id) for ids in self._orders_by_symbol.values())
            != 1
            or sum(ids.count(parent_id) for ids in self._orders_by_symbol.values()) != 1
            or sum(ids.count(target_client_order_id) for ids in self._children_by_parent.values())
            != 1
        ):
            raise ValueError("replace_protection: stored target disagrees with its OTO authority")

        # Fully validate the requested replacement against the immutable OTO
        # authority before deciding CONFIRMED, FILLED_INSTEAD,
        # REJECTED_NO_CHANGE, or AMBIGUOUS.
        if replacement.side is not OrderSide.SELL:
            raise ValueError(
                "replace_protection: replacement must be a standalone SELL exit order, got "
                f"side {replacement.side!r}"
            )
        if replacement.order_type is not OrderType.MARKET:
            raise ValueError(
                "replace_protection: replacement must be a standalone SELL MARKET order, got "
                f"order_type {replacement.order_type!r}"
            )
        if replacement.limit_price is not None or replacement.stop_price is not None:
            raise ValueError(
                "replace_protection: a MARKET replacement must not carry a limit_price or "
                "stop_price"
            )
        if replacement.symbol != child_evidence.symbol:
            raise ValueError(
                "replace_protection: replacement must match its target's exact symbol: "
                f"replacement={replacement.symbol!r} target={child_evidence.symbol!r}"
            )
        if replacement.time_in_force is not target.time_in_force:
            raise ValueError(
                "replace_protection: replacement must match its target's exact time_in_force: "
                f"replacement={replacement.time_in_force!r} target={target.time_in_force!r}"
            )
        target_strategy_id = oto_record.strategy_id
        if replacement.strategy_id != target_strategy_id:
            raise ValueError(
                "replace_protection: replacement must match its target's exact strategy_id: "
                f"replacement={replacement.strategy_id!r} target={target_strategy_id!r}"
            )

        quantity_decimal = _positive_float_to_exact_decimal(
            "AdmittedOrderInstruction.quantity", replacement.quantity
        )
        target_quantity_decimal = self._order_quantity_decimal[target_client_order_id]
        if quantity_decimal != target_quantity_decimal:
            raise ValueError(
                "replace_protection: replacement must match its target's exact quantity: "
                f"replacement={quantity_decimal!r} target={target_quantity_decimal!r}"
            )

        now = self._current_clock()
        existing_replacement_order = self._orders.get(replacement_client_order_id)
        existing_replacement_instruction = self._instructions.get(replacement_client_order_id)
        replacement_owner = self._replacement_target_by_client_id.get(replacement_client_order_id)
        if (
            replacement_owner == target_client_order_id
            and target.status is OrderStatus.CANCELED
            and parent.status is not OrderStatus.FILLED
            and not partial_entry_parent
        ):
            raise ValueError(
                "replace_protection: confirmed replacement replay requires its OTO parent "
                "to remain FILLED"
            )
        if (
            replacement_client_order_id in self._children_by_parent
            or any(
                replacement_client_order_id in child_ids
                for child_ids in self._children_by_parent.values()
            )
            or replacement_client_order_id in self._oto_by_parent
            or any(
                replacement_client_order_id
                in (record.parent_client_order_id, record.child_client_order_id)
                for record in self._oto_by_parent.values()
            )
        ):
            raise ValueError(
                "replace_protection: replacement identity is not standalone from parent/OTO "
                "indexes"
            )
        if existing_replacement_order is None and (
            existing_replacement_instruction is not None or replacement_owner is not None
        ):
            raise ValueError(
                "replace_protection: replacement identity has corrupt internal evidence"
            )
        if existing_replacement_order is not None:
            exact_order_shape = (
                existing_replacement_order.client_order_id == replacement_client_order_id
                and existing_replacement_order.symbol == replacement.symbol
                and existing_replacement_order.side is OrderSide.SELL
                and existing_replacement_order.order_type is OrderType.MARKET
                and existing_replacement_order.time_in_force is replacement.time_in_force
                and Decimal(str(existing_replacement_order.quantity)) == quantity_decimal
                and existing_replacement_order.limit_price is None
                and existing_replacement_order.stop_price is None
                and existing_replacement_order.broker_order_id
                == _broker_order_id(replacement_client_order_id)
                and existing_replacement_order.status is OrderStatus.SUBMITTED
                and existing_replacement_order.filled_quantity == 0.0
                and existing_replacement_order.filled_avg_price is None
            )
            authenticated_replay = (
                replacement_owner == target_client_order_id
                and existing_replacement_instruction == replacement
                and exact_order_shape
                and target.status is OrderStatus.CANCELED
            )
            if authenticated_replay:
                if (
                    self._submission_order.count(replacement_client_order_id) != 1
                    or sum(
                        ids.count(replacement_client_order_id)
                        for ids in self._orders_by_symbol.values()
                    )
                    != 1
                    or self._orders_by_symbol.get(replacement.symbol, []).count(
                        replacement_client_order_id
                    )
                    != 1
                    or self._strategy_id_by_client_id.get(replacement_client_order_id)
                    != replacement.strategy_id
                    or self._source_end_by_client_id.get(replacement_client_order_id)
                    != replacement.source_bar_end
                    or type(self._order_quantity_decimal.get(replacement_client_order_id))
                    is not Decimal
                    or self._order_quantity_decimal[replacement_client_order_id] != quantity_decimal
                    or type(self._filled_quantity_decimal.get(replacement_client_order_id))
                    is not Decimal
                    or self._filled_quantity_decimal[replacement_client_order_id] != Decimal(0)
                    or type(self._weighted_price_numerator_units.get(replacement_client_order_id))
                    is not int
                    or self._weighted_price_numerator_units[replacement_client_order_id] != 0
                    or type(self._cumulative_commission_decimal.get(replacement_client_order_id))
                    is not Decimal
                    or self._cumulative_commission_decimal[replacement_client_order_id]
                    != Decimal(0)
                ):
                    raise ValueError(
                        "replace_protection: confirmed replacement internal index is corrupt"
                    )
                return ReplacementResult(
                    outcome=ReplacementOutcome.CONFIRMED,
                    target_order=target,
                    replacement_order=existing_replacement_order,
                    observed_at=now,
                    reconciliation_evidence=ReplacementReconciliationEvidence(
                        reason="exact_replay_of_already_confirmed_replacement",
                        target_client_order_id=target_client_order_id,
                        target_status=target.status,
                        replacement_client_order_id=replacement_client_order_id,
                        replacement_status=existing_replacement_order.status,
                    ),
                )
            return ReplacementResult(
                outcome=ReplacementOutcome.AMBIGUOUS,
                target_order=target,
                replacement_order=existing_replacement_order,
                observed_at=now,
                reconciliation_evidence=ReplacementReconciliationEvidence(
                    reason="replacement_identity_conflict",
                    target_client_order_id=target_client_order_id,
                    target_status=target.status,
                    replacement_client_order_id=replacement_client_order_id,
                    replacement_status=existing_replacement_order.status,
                ),
            )

        if (
            replacement_client_order_id in self._submission_order
            or any(
                replacement_client_order_id in order_ids
                for order_ids in self._orders_by_symbol.values()
            )
            or replacement_client_order_id in self._strategy_id_by_client_id
            or replacement_client_order_id in self._source_end_by_client_id
            or replacement_client_order_id in self._order_quantity_decimal
            or replacement_client_order_id in self._filled_quantity_decimal
            or replacement_client_order_id in self._weighted_price_numerator_units
            or replacement_client_order_id in self._cumulative_commission_decimal
        ):
            raise ValueError(
                "replace_protection: unused replacement identity has stale internal index evidence"
            )

        if target.status is OrderStatus.FILLED:
            return ReplacementResult(
                outcome=ReplacementOutcome.FILLED_INSTEAD,
                target_order=target,
                replacement_order=None,
                observed_at=now,
                reconciliation_evidence=ReplacementReconciliationEvidence(
                    reason="target_already_filled",
                    target_client_order_id=target_client_order_id,
                    target_status=target.status,
                ),
            )

        if target.status is not OrderStatus.SUBMITTED:
            return ReplacementResult(
                outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
                target_order=target,
                replacement_order=None,
                observed_at=now,
                reconciliation_evidence=ReplacementReconciliationEvidence(
                    reason="target_not_live",
                    target_client_order_id=target_client_order_id,
                    target_status=target.status,
                ),
            )

        replacement_order = Order(
            client_order_id=replacement_client_order_id,
            symbol=replacement.symbol,
            side=replacement.side,
            quantity=replacement.quantity,
            order_type=replacement.order_type,
            time_in_force=replacement.time_in_force,
            status=OrderStatus.SUBMITTED,
            limit_price=replacement.limit_price,
            stop_price=replacement.stop_price,
            broker_order_id=_broker_order_id(replacement_client_order_id),
            filled_quantity=0.0,
            submitted_at=now,
            updated_at=now,
        )
        canceled_target = _replace_order(target, status=OrderStatus.CANCELED, updated_at=now)
        confirmed_result = ReplacementResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=canceled_target,
            replacement_order=replacement_order,
            observed_at=now,
            reconciliation_evidence=ReplacementReconciliationEvidence(
                reason="target_canceled_replacement_submitted",
                target_client_order_id=target_client_order_id,
                target_status=canceled_target.status,
                replacement_client_order_id=replacement_client_order_id,
                replacement_status=replacement_order.status,
            ),
        )

        # Commit only now, atomically -- never an intermediate
        # canceled-without-replacement state (module contract, enforced by
        # the dedicated architecture test).
        self._orders[target_client_order_id] = canceled_target
        if parent.status is OrderStatus.PARTIALLY_FILLED:
            self._orders[parent_id] = _replace_order(
                parent, status=OrderStatus.CANCELED, updated_at=now
            )
        self._orders[replacement_client_order_id] = replacement_order
        self._instructions[replacement_client_order_id] = replacement
        self._replacement_target_by_client_id[replacement_client_order_id] = target_client_order_id
        self._strategy_id_by_client_id[replacement_client_order_id] = replacement.strategy_id
        self._source_end_by_client_id[replacement_client_order_id] = replacement.source_bar_end
        self._order_quantity_decimal[replacement_client_order_id] = quantity_decimal
        self._filled_quantity_decimal[replacement_client_order_id] = Decimal(0)
        self._weighted_price_numerator_units[replacement_client_order_id] = 0
        self._cumulative_commission_decimal[replacement_client_order_id] = Decimal(0)
        self._submission_order.append(replacement_client_order_id)
        self._orders_by_symbol.setdefault(replacement.symbol, []).append(
            replacement_client_order_id
        )

        return confirmed_result

    # --- OTO submission (OtoOrderPort) ---

    def submit_oto(
        self,
        *,
        client_order_id: str,
        symbol: str,
        quantity: float,
        limit_price: float,
        time_in_force: str,
        stop_price: float,
        child_order_type: str,
        child_limit_price: float | None,
    ) -> OtoParentSubmissionResult:
        client_order_id = _require_canonical_string("submit_oto.client_order_id", client_order_id)
        symbol = _require_canonical_string("submit_oto.symbol", symbol)
        tif = TimeInForce(time_in_force)
        child_order_type = _require_canonical_string(
            "submit_oto.child_order_type", child_order_type
        )
        if child_order_type not in {"stop", "stop_limit"}:
            raise ValueError("submit_oto: child_order_type must be 'stop' or 'stop_limit'")

        quantity_decimal = _positive_float_to_exact_decimal("submit_oto.quantity", quantity)
        limit_decimal = _positive_float_to_exact_decimal("submit_oto.limit_price", limit_price)
        stop_decimal = _positive_float_to_exact_decimal("submit_oto.stop_price", stop_price)
        if stop_decimal >= limit_decimal:
            raise ValueError(
                f"submit_oto: stop_price ({stop_decimal!r}) must be strictly less than "
                f"limit_price ({limit_decimal!r})"
            )
        child_limit_decimal: Decimal | None = None
        if child_order_type == "stop":
            if child_limit_price is not None:
                raise ValueError("submit_oto: STOP child must not carry child_limit_price")
        else:
            if child_limit_price is None:
                raise ValueError("submit_oto: STOP_LIMIT child requires child_limit_price")
            child_limit_decimal = _positive_float_to_exact_decimal(
                "submit_oto.child_limit_price", child_limit_price
            )
            if child_limit_decimal >= stop_decimal:
                raise ValueError(
                    "submit_oto: STOP_LIMIT child_limit_price must be strictly below stop_price"
                )

        strategy_id = _require_canonical_string(
            "submit_oto strategy_resolver result", self._strategy_resolver(client_order_id)
        )

        existing = self._oto_by_parent.get(client_order_id)
        if existing is not None:
            replay_matches = (
                existing.strategy_id == strategy_id
                and existing.child.symbol == symbol
                and existing.child.time_in_force == time_in_force
                and existing.child.order_type == child_order_type
                and self._order_quantity_decimal[client_order_id] == quantity_decimal
                and Decimal(str(self._orders[client_order_id].limit_price)) == limit_decimal
                and Decimal(str(self._orders[existing.child_client_order_id].stop_price))
                == stop_decimal
                and (
                    (child_limit_decimal is None and existing.child.limit_price is None)
                    or (
                        child_limit_decimal is not None
                        and existing.child.limit_price
                        == to_scaled_int(
                            child_limit_decimal,
                            existing.child.price_scale,
                            RoundingDirection.FLOOR,
                        )
                    )
                )
            )
            if not replay_matches:
                raise ValueError(
                    f"submit_oto: conflicting retry for client_order_id {client_order_id!r}"
                )
            return self._reconstruct_oto_result(existing)

        if client_order_id in self._orders:
            raise ValueError(
                f"submit_oto: ambiguous shape -- client_order_id {client_order_id!r} is already "
                "used by a different submission path"
            )

        quantity_scale = self._quantity_scales.get(symbol)
        if quantity_scale is None:
            raise ValueError(f"submit_oto: missing quantity_scale evidence for symbol {symbol!r}")
        price_scale = self._price_scales.get(symbol)
        if price_scale is None:
            raise ValueError(f"submit_oto: missing price_scale evidence for symbol {symbol!r}")

        _require_exact_scale("submit_oto.quantity", quantity_decimal, quantity_scale)
        _require_exact_scale("submit_oto.limit_price", limit_decimal, price_scale)
        _require_exact_scale("submit_oto.stop_price", stop_decimal, price_scale)
        if child_limit_decimal is not None:
            _require_exact_scale("submit_oto.child_limit_price", child_limit_decimal, price_scale)

        quantity_units = to_scaled_int(quantity_decimal, quantity_scale, RoundingDirection.FLOOR)
        stop_units = to_scaled_int(stop_decimal, price_scale, RoundingDirection.CEIL)
        child_limit_units = (
            None
            if child_limit_decimal is None
            else to_scaled_int(child_limit_decimal, price_scale, RoundingDirection.FLOOR)
        )

        child_client_order_id = _oto_child_client_order_id(client_order_id)
        if child_client_order_id in self._orders:
            raise ValueError(
                f"submit_oto: derived child client_order_id {child_client_order_id!r} collides "
                "with an existing order"
            )

        now = self._current_clock()

        parent_order = Order(
            client_order_id=client_order_id,
            symbol=symbol,
            side=OrderSide.BUY,
            quantity=quantity,
            order_type=OrderType.LIMIT,
            time_in_force=tif,
            status=OrderStatus.SUBMITTED,
            limit_price=limit_price,
            broker_order_id=_broker_order_id(client_order_id),
            filled_quantity=0.0,
            submitted_at=now,
            updated_at=now,
        )
        child_order = Order(
            client_order_id=child_client_order_id,
            symbol=symbol,
            side=OrderSide.SELL,
            quantity=quantity,
            order_type=(OrderType.STOP if child_order_type == "stop" else OrderType.STOP_LIMIT),
            time_in_force=tif,
            status=OrderStatus.HELD,
            stop_price=stop_price,
            limit_price=child_limit_price,
            broker_order_id=_broker_order_id(child_client_order_id),
            filled_quantity=0.0,
            submitted_at=now,
            updated_at=now,
        )

        child_evidence = ResolvedChildEvidence(
            child_client_order_id=child_client_order_id,
            broker_child_order_id=_broker_order_id(child_client_order_id),
            symbol=symbol,
            side="sell",
            quantity=quantity_units,
            quantity_scale=quantity_scale,
            stop_price=stop_units,
            price_scale=price_scale,
            order_type=child_order_type,
            limit_price=child_limit_units,
            time_in_force=time_in_force,
            status="held",
            evidence=(
                "SimulatedExecutionHandler.submit_oto deterministic evidence for "
                f"client_order_id={client_order_id!r}"
            ),
        )
        for pending_client_order_id, order in (
            (client_order_id, parent_order),
            (child_client_order_id, child_order),
        ):
            self._orders[pending_client_order_id] = order
            self._strategy_id_by_client_id[pending_client_order_id] = strategy_id
            self._source_end_by_client_id[pending_client_order_id] = now
            self._order_quantity_decimal[pending_client_order_id] = quantity_decimal
            self._filled_quantity_decimal[pending_client_order_id] = Decimal(0)
            self._weighted_price_numerator_units[pending_client_order_id] = 0
            self._cumulative_commission_decimal[pending_client_order_id] = Decimal(0)
            self._submission_order.append(pending_client_order_id)
            self._orders_by_symbol.setdefault(symbol, []).append(pending_client_order_id)

        self._children_by_parent.setdefault(client_order_id, []).append(child_client_order_id)
        if child_order_type == "stop_limit":
            self._stop_limit_activated[child_client_order_id] = False
        record = _OtoRecord(
            strategy_id=strategy_id,
            parent_client_order_id=client_order_id,
            child_client_order_id=child_client_order_id,
            parent_broker_order_id=_broker_order_id(client_order_id),
            parent_status="submitted",
            parent_filled_quantity=0.0,
            child=child_evidence,
            parent_shape=_order_identity_shape(parent_order),
            child_shape=_order_identity_shape(child_order),
        )
        self._oto_by_parent[client_order_id] = record

        return self._reconstruct_oto_result(record)

    def _reconstruct_oto_result(self, record: _OtoRecord) -> OtoParentSubmissionResult:
        """Build a brand-new `OtoParentSubmissionResult` from this
        handler's own immutable `_OtoRecord`, after independently
        revalidating the record's parent/child identity, broker ID,
        symbol/side/type/TIF/scales/quantity/stop shape against the
        *actual* stored `Order`s (Finding 4) -- never returning (or ever
        having returned) the same object twice, and never trusting a
        caller-mutable value as this handler's own authority. Conflicting
        or corrupt internal evidence fails closed here rather than ever
        silently self-healing.

        Parent lifecycle fields are the immutable broker-response snapshot
        recorded at submission time. That exact pair is what Phase 7 T2b
        ingests and must receive again on an idempotent retry, even if later
        bars have legitimately advanced the simulator's current order state."""
        actual_parent = self._orders.get(record.parent_client_order_id)
        actual_child = self._orders.get(record.child_client_order_id)
        actual_child_shape = None if actual_child is None else _order_identity_shape(actual_child)
        child_shape_without_quantity = (
            None if actual_child_shape is None else actual_child_shape[:5] + actual_child_shape[6:]
        )
        recorded_child_shape_without_quantity = record.child_shape[:5] + record.child_shape[6:]
        expected_live_child_quantity = (
            None
            if actual_parent is None
            else (
                record.child_shape[5]
                if actual_child is not None and actual_child.status is OrderStatus.HELD
                else actual_parent.filled_quantity
            )
        )
        if (
            actual_parent is None
            or actual_child is None
            or _order_identity_shape(actual_parent) != record.parent_shape
            or child_shape_without_quantity != recorded_child_shape_without_quantity
            or actual_child.quantity != expected_live_child_quantity
        ):
            raise ValueError(
                "submit_oto: internal OTO parent evidence for client_order_id "
                f"{record.parent_client_order_id!r} is inconsistent with its stored orders"
            )
        return OtoParentSubmissionResult(
            broker_order_id=record.parent_broker_order_id,
            status=record.parent_status,
            filled_quantity=record.parent_filled_quantity,
            child=ResolvedChildEvidence.model_validate(record.child.model_dump()),
        )

    def recover_oto(self, *, client_order_id: str) -> OtoParentSubmissionResult | None:
        client_order_id = _require_canonical_string("recover_oto.client_order_id", client_order_id)
        existing = self._oto_by_parent.get(client_order_id)
        if existing is None:
            return None
        return self._reconstruct_oto_result(existing)

    # --- bar advancement (ExecutionHandler) ---

    def on_bar(self, bar: Bar) -> tuple[ExecutionResult, ...]:
        if type(bar) is not Bar:
            raise ValueError(f"on_bar: bar must be a Bar, got {bar!r}")
        bar = Bar.model_validate(bar.model_dump(warnings=False))

        prior = self._last_bar_by_symbol.get(bar.symbol)
        if prior is not None:
            if bar == prior:
                return ()
            if bar.end <= prior.end:
                raise ValueError(
                    f"on_bar: non-monotonic or conflicting replay for symbol {bar.symbol!r}: "
                    f"bar.end {bar.end!r} does not advance past the prior processed bar.end "
                    f"{prior.end!r}"
                )

        # Bar OHLC is high-precision observational market data (Task 8
        # acquisition evidence) -- accepted at full provider precision,
        # only proven finite/positive/overflow-safe here, before any order
        # is ever evaluated against this bar (Finding 3). Each symbol's own
        # price_scale is applied later, only where a value actually becomes
        # a trigger/reference/fill price (see _reference_price).
        _positive_float_to_bar_price_decimal("bar.open", bar.open)
        _positive_float_to_bar_price_decimal("bar.high", bar.high)
        _positive_float_to_bar_price_decimal("bar.low", bar.low)
        _positive_float_to_bar_price_decimal("bar.close", bar.close)

        # Volume capacity is conservatively floored to this symbol's own
        # executable quantity_scale -- never a global scale -- and walked
        # as plain integer units for the rest of this call (Finding 3).
        quantity_scale = self._quantity_scales.get(bar.symbol)
        if quantity_scale is None:
            raise ValueError(f"on_bar: missing quantity_scale evidence for symbol {bar.symbol!r}")
        remaining_volume_units = _bar_volume_capacity_units(
            "bar.volume", bar.volume, quantity_scale
        )

        # PortfolioLedger.mark (outside this module's own scope) requires
        # bar.close to fit its own generic MAX_SUPPORTED_SCALE-exact
        # domain -- unlike this handler's trigger/reference/fill logic,
        # which reads `bar`'s full observational precision directly, that
        # boundary cannot accept a real provider's finer close. Only
        # `close` is ever read by PortfolioLedger, but flooring it alone
        # can floor it *below* an unfloored `low` that shared its full-
        # precision value (or push it past an unfloored `high`), and
        # `mark`'s own `Bar.model_validate` then rejects a bar that was
        # always valid at the caller's full precision. `to_scaled_int`'s
        # FLOOR direction is monotonic non-decreasing, so flooring every
        # OHLC field the same way preserves every ordering relation the
        # caller's own bar already proved (Bar's validator) -- this is
        # solely for the two ledger calls below; `bar` itself -- the
        # object every trigger decision above already used, and the one
        # stored/compared/returned everywhere else in this method -- is
        # never touched (Bar market observations must remain unchanged).
        def _floor_price_to_ledger_scale(value: float) -> float:
            units = to_scaled_int(Decimal(str(value)), MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR)
            return float(from_scaled_int(units, MAX_SUPPORTED_SCALE))

        ledger_bar = bar.model_copy(
            update={
                "open": _floor_price_to_ledger_scale(bar.open),
                "high": _floor_price_to_ledger_scale(bar.high),
                "low": _floor_price_to_ledger_scale(bar.low),
                "close": _floor_price_to_ledger_scale(bar.close),
            }
        )

        # Phase 1 -- plan only: every order this bar might fill is
        # evaluated against a *local* working copy of order state (never
        # `self._orders` itself), so a strictly earlier parent's
        # activation of a HELD child mid-loop (Finding 4) is visible to
        # later iterations without mutating this handler. Nothing here
        # calls the ledger, and nothing here is committed yet (Finding 2:
        # atomic bar rejection).
        pending_orders = dict(self._orders)
        pending_order_quantity = dict(self._order_quantity_decimal)
        pending_filled_quantity = dict(self._filled_quantity_decimal)
        pending_weighted_numerator_units = dict(self._weighted_price_numerator_units)
        pending_cumulative_commission = dict(self._cumulative_commission_decimal)
        pending_stop_limit_activated = dict(self._stop_limit_activated)
        fill_plans: list[_FillPlan] = []

        for client_order_id in self._orders_by_symbol.get(bar.symbol, []):
            if remaining_volume_units <= 0:
                break
            current_status = pending_orders[client_order_id].status
            if current_status not in (OrderStatus.SUBMITTED, OrderStatus.PARTIALLY_FILLED):
                continue
            plan, consumed_units, activated = self._plan_fill_one(
                client_order_id,
                bar,
                remaining_volume_units,
                quantity_scale,
                pending_orders=pending_orders,
                pending_order_quantity=pending_order_quantity,
                pending_filled_quantity=pending_filled_quantity,
                pending_weighted_numerator_units=pending_weighted_numerator_units,
                pending_cumulative_commission=pending_cumulative_commission,
                activated=pending_stop_limit_activated.get(client_order_id, False),
            )
            pending_stop_limit_activated[client_order_id] = activated
            if plan is not None:
                fill_plans.append(plan)
                pending_orders[client_order_id] = plan.new_order
                pending_filled_quantity[client_order_id] = plan.new_cumulative_qty
                pending_weighted_numerator_units[client_order_id] = (
                    plan.new_weighted_numerator_units
                )
                pending_cumulative_commission[client_order_id] = plan.new_cumulative_commission
                for child_id, activated_order in plan.activated_children.items():
                    pending_orders[child_id] = activated_order
                    pending_order_quantity[child_id] = Decimal(str(activated_order.quantity))
                remaining_volume_units -= consumed_units

        # Phase 2 -- prove the whole batch, then commit. `preflight_bar`
        # replays every planned fill plus this bar's own closing mark
        # against a scratch copy of the ledger's current state; if any of
        # that would fail (oversell/cash/overflow on any fill, or the mark
        # itself, including equity overflow that only arises from these
        # fills), this raises here with nothing below ever having run.
        self._ledger.preflight_bar(
            [(plan.fill, plan.commission, plan.strategy_id) for plan in fill_plans], ledger_bar
        )
        self._stop_limit_activated.update(pending_stop_limit_activated)

        for plan in fill_plans:
            self._ledger.apply_fill(plan.fill, plan.commission, strategy_id=plan.strategy_id)
            self._filled_quantity_decimal[plan.client_order_id] = plan.new_cumulative_qty
            self._weighted_price_numerator_units[plan.client_order_id] = (
                plan.new_weighted_numerator_units
            )
            self._cumulative_commission_decimal[plan.client_order_id] = (
                plan.new_cumulative_commission
            )
            self._orders[plan.client_order_id] = plan.new_order
            self._execution_results.append(plan.execution_result)
            for child_id, activated_order in plan.activated_children.items():
                self._orders[child_id] = activated_order
                self._order_quantity_decimal[child_id] = Decimal(str(activated_order.quantity))

        equity_point = self._ledger.mark(ledger_bar)
        self._equity_curve.append(equity_point)
        self._last_bar_by_symbol[bar.symbol] = bar
        if self._clock is None or bar.end > self._clock:
            self._clock = bar.end

        return tuple(plan.execution_result for plan in fill_plans)

    def _plan_fill_one(
        self,
        client_order_id: str,
        bar: Bar,
        remaining_volume_units: int,
        quantity_scale: int,
        *,
        pending_orders: dict[str, Order],
        pending_order_quantity: dict[str, Decimal],
        pending_filled_quantity: dict[str, Decimal],
        pending_weighted_numerator_units: dict[str, int],
        pending_cumulative_commission: dict[str, Decimal],
        activated: bool,
    ) -> tuple[_FillPlan | None, int, bool]:
        """Evaluate one pending order against `bar`; if it triggers and
        `remaining_volume_units` (this symbol's own quantity_scale integer
        liquidity units) allows it, compute the entire prospective plan --
        Fill/ExecutionResult, cumulative quantity/commission/weighted-
        price-numerator, the fully reconstructed and re-validated `Order`,
        and any child activation this fill would cause -- from local and
        `pending_*` values only. Touches no ledger and mutates nothing on
        `self`; `on_bar` proves every such plan for the whole bar via
        `PortfolioLedger.preflight_bar` before committing any of them
        (Finding 2). Returns `(None, 0, activated)` if this order did not
        trigger, had nothing left to fill, or no volume was available.
        The returned int is this fill's own consumed liquidity, in the
        same quantity_scale integer units, rounded CEIL from the exact
        `fillable_qty` -- conservative, so `on_bar`'s running
        `remaining_volume_units` can never be left overstated relative to
        what this fill actually consumed."""
        order = pending_orders[client_order_id]
        source_end = self._source_end_by_client_id[client_order_id]
        if not (bar.start >= source_end and bar.end > source_end):
            return None, 0, activated

        price_scale = self._price_scales.get(order.symbol)
        if price_scale is None:
            raise ValueError(f"_plan_fill_one: missing price_scale evidence for {order.symbol!r}")

        reference_price, activated = _reference_price(order, bar, price_scale, activated=activated)
        if reference_price is None:
            return None, 0, activated

        remaining_order_qty = _exact_difference(
            pending_order_quantity[client_order_id],
            pending_filled_quantity[client_order_id],
        )
        if remaining_order_qty <= 0:
            return None, 0, activated
        remaining_volume_decimal = from_scaled_int(remaining_volume_units, quantity_scale)
        fillable_qty = min(remaining_order_qty, remaining_volume_decimal)
        if fillable_qty <= 0:
            return None, 0, activated

        execution_price = self._cost_model.execution_price(order.side, reference_price)
        # Task 9 remediation: CompositeCostModel.execution_price quantizes
        # pessimistically to the generic MAX_SUPPORTED_SCALE (8) -- correct
        # for its own module's documented contract, but a real nonzero
        # bps-based spread/slippage adjustment against a real reference
        # price essentially never lands back on this symbol's own
        # (typically coarser) admission-layer price_scale exactly.
        # ExecutionLifecycleStore.ingest_execution_batch requires
        # fills.price be exact at that same price_scale (never
        # MAX_SUPPORTED_SCALE) -- this repository's own persisted-order-
        # price domain -- so every real nonzero-cost fill must be
        # re-quantized down to it here, in the identical pessimistic
        # direction the cost model itself already used (CEIL for a BUY,
        # FLOOR for a SELL), before it becomes a Fill/weighted-average
        # input. A no-op whenever `reference_price` was already exact at
        # price_scale (every existing zero-cost caller's own convention).
        cost_direction = (
            RoundingDirection.CEIL if order.side is OrderSide.BUY else RoundingDirection.FLOOR
        )
        execution_price = from_scaled_int(
            to_scaled_int(execution_price, price_scale, cost_direction), price_scale
        )
        if order.order_type is OrderType.LIMIT and order.limit_price is not None:
            # A real LIMIT order never fills worse than its own limit --
            # this repository's own documented "price improvement" invariant
            # (e.g. protective_exit_handoff_store.py's own parent-entry
            # authority: a BUY fill may only ever be at or below its limit).
            # `reference_price` already respects this (`_reference_price`'s
            # own `min(limit, open_)` for a BUY); a real nonzero cost
            # adjustment can otherwise push `execution_price` past it, which
            # a real limit order can never actually do -- capped here at the
            # limit itself, never rejected, since the limit price is still a
            # genuine, fillable execution price for this order. Defensive:
            # submission already requires order.limit_price to be exact at
            # this symbol's own price_scale (Phase 9 REVISE), so this
            # re-quantization is normally a no-op -- but the cap must never
            # itself become the path that reintroduces an off-scale value
            # into a Fill, so it re-derives its own price_scale-exact bound
            # here rather than trusting the stored float directly. FLOOR for
            # a BUY / CEIL for a SELL never loosens the cap past the real
            # limit -- it can only tighten it.
            limit_price_exact = from_scaled_int(
                to_scaled_int(
                    Decimal(str(order.limit_price)),
                    price_scale,
                    (
                        RoundingDirection.FLOOR
                        if order.side is OrderSide.BUY
                        else RoundingDirection.CEIL
                    ),
                ),
                price_scale,
            )
            if order.side is OrderSide.BUY and execution_price > limit_price_exact:
                execution_price = limit_price_exact
            elif order.side is OrderSide.SELL and execution_price < limit_price_exact:
                execution_price = limit_price_exact
        if execution_price <= 0:
            raise ValueError(
                f"_plan_fill_one: execution_price must be positive after price_scale "
                f"quantization, got {execution_price!r} for side={order.side!r} "
                f"symbol={order.symbol!r} price_scale={price_scale!r}"
            )
        if order.order_type is OrderType.STOP_LIMIT and execution_price < Decimal(
            str(order.limit_price)
        ):
            return None, 0, activated

        # Finding 1 (Phase 9 remediation): commission is charged per
        # *order*, not per partial fill -- but never by repricing an
        # earlier fill's already-charged quantity at a later fill's price.
        # `pending_cumulative_commission` holds this order's raw, uncapped,
        # unquantized running total of per_order (once) + per_unit *
        # cumulative quantity + commission_bps-notional -- each fill adds
        # only its own exact contribution (this fill's own quantity and
        # price, never the cumulative quantity repriced at this fill's
        # price), so a price change between fills can never mis-charge an
        # earlier fill's already-settled notional. The order-level minimum
        # floor and pessimistic (CEIL) MAX_SUPPORTED_SCALE quantization are
        # then applied identically to the prior and new raw totals -- a
        # pure function of the raw total alone -- so their difference is
        # this fill's exact incremental charge, and telescopes exactly to
        # `CommissionSchedule.commission`'s own one-shot result whenever
        # every fill of an order shares one execution price (same-price
        # parity, including commission_bps == 0).
        new_cumulative_qty = _exact_sum((pending_filled_quantity[client_order_id], fillable_qty))
        schedule = self._cost_model.commission_schedule
        is_first_fill = pending_filled_quantity[client_order_id] <= 0
        per_unit_component = _exact_product(schedule.per_unit, fillable_qty)
        fill_notional = _exact_product(fillable_qty, execution_price)
        bps_component = _bps_fraction_of(fill_notional, schedule.commission_bps)
        raw_incremental_components = [per_unit_component, bps_component]
        if is_first_fill:
            raw_incremental_components.append(schedule.per_order)
        raw_incremental_commission = _exact_sum(raw_incremental_components)

        prior_raw_commission = pending_cumulative_commission[client_order_id]
        new_raw_commission = _exact_sum((prior_raw_commission, raw_incremental_commission))

        def _charged(raw_commission: Decimal) -> Decimal:
            floored = raw_commission if raw_commission > schedule.minimum else schedule.minimum
            return from_scaled_int(
                to_scaled_int(floored, MAX_SUPPORTED_SCALE, RoundingDirection.CEIL),
                MAX_SUPPORTED_SCALE,
            )

        # The minimum floor only ever binds an order that has actually been
        # charged at least one real fill -- an order with no prior fill yet
        # (`is_first_fill`) has truly charged exact zero so far, never the
        # schedule's own minimum (that floor is `CommissionSchedule.
        # commission`'s per-call contract, not a standing charge owed before
        # any fill exists).
        charged_prior = Decimal(0) if is_first_fill else _charged(prior_raw_commission)
        charged_new = _charged(new_raw_commission)
        incremental_commission = _exact_difference(charged_new, charged_prior)
        new_cumulative_commission = new_raw_commission

        # Finding 2: a next-bar fill's Fill.filled_at and this order's own
        # transition time are bar.start (the bar-open reference price
        # this fill actually executes at), never bar.end (which remains
        # exclusively the mark/close timestamp `on_bar`'s own
        # `PortfolioLedger.mark` call uses).
        fill = Fill(
            client_order_id=client_order_id,
            fill_id=_fill_id(client_order_id, new_cumulative_qty),
            symbol=bar.symbol,
            side=order.side,
            quantity=float(fillable_qty),
            price=float(execution_price),
            filled_at=bar.start,
        )
        execution_result = ExecutionResult(
            instruction_id=client_order_id, fill=fill, commission=incremental_commission
        )
        strategy_id = self._strategy_id_by_client_id[client_order_id]

        # Exact, context-independent weighted-average price: both operands
        # are already MAX_SUPPORTED_SCALE-exact (execution_price via
        # CompositeCostModel's own pessimistic quantization, fillable_qty
        # via this handler's own submission-time bound), so `to_scaled_int`
        # never loses precision here; the one integer floor division below
        # can never raise under a hostile ambient Decimal context (Finding
        # 3), unlike the Decimal `/` operator this replaces. This internal
        # numerator/denominator pair stays at MAX_SUPPORTED_SCALE across
        # fills (carried in `pending_weighted_numerator_units`) regardless
        # of this symbol's own price_scale -- only the public
        # `Order.filled_avg_price` derived from it below is ever floored to
        # price_scale.
        price_units = to_scaled_int(execution_price, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR)
        fillable_qty_units = to_scaled_int(
            fillable_qty, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR
        )
        new_weighted_numerator_units = (
            pending_weighted_numerator_units[client_order_id] + price_units * fillable_qty_units
        )
        new_cumulative_qty_units = to_scaled_int(
            new_cumulative_qty, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR
        )
        # `ExecutionLifecycleStore.ingest_execution_batch` requires the
        # public `Order.filled_avg_price` to be exact at this symbol's own
        # (typically coarser) price_scale -- never MAX_SUPPORTED_SCALE
        # (Phase 9 remediation, producer/consumer boundary). Re-deriving it
        # here as one exact integer floor division -- scaling the
        # MAX_SUPPORTED_SCALE numerator up by 10**price_scale before
        # dividing by the MAX_SUPPORTED_SCALE-scaled denominator -- is
        # mathematically identical to floor(numerator/denominator *
        # 10**price_scale), matching the store's own
        # weighted-fill-price-units // cumulative-fill-quantity-units floor
        # (computed from the same exact per-fill price/quantity evidence),
        # with no float/Decimal division anywhere in either path.
        avg_price_units = (new_weighted_numerator_units * 10**price_scale) // (
            new_cumulative_qty_units * 10**MAX_SUPPORTED_SCALE
        )
        avg_price = from_scaled_int(avg_price_units, price_scale)

        is_fully_filled = new_cumulative_qty == pending_order_quantity[client_order_id]
        new_status = OrderStatus.FILLED if is_fully_filled else OrderStatus.PARTIALLY_FILLED
        new_order = _replace_order(
            order,
            status=new_status,
            filled_quantity=float(new_cumulative_qty),
            filled_avg_price=float(avg_price),
            updated_at=bar.start,
        )

        activated_children: dict[str, Order] = {}
        if client_order_id in self._children_by_parent and (
            is_fully_filled or client_order_id in self._oto_by_parent
        ):
            for child_id in self._children_by_parent.get(client_order_id, ()):
                child = pending_orders[child_id]
                child_filled = pending_filled_quantity[child_id]
                if child.status in (OrderStatus.HELD, OrderStatus.SUBMITTED) and child_filled == 0:
                    child_quantity = (
                        float(new_cumulative_qty)
                        if client_order_id in self._oto_by_parent
                        else child.quantity
                    )
                    activated_children[child_id] = _replace_order(
                        child,
                        quantity=child_quantity,
                        status=OrderStatus.SUBMITTED,
                        updated_at=bar.start,
                    )
        else:
            for parent_id, child_ids in self._children_by_parent.items():
                if client_order_id not in child_ids:
                    continue
                parent = pending_orders[parent_id]
                if parent.status is OrderStatus.PARTIALLY_FILLED:
                    activated_children[parent_id] = _replace_order(
                        parent, status=OrderStatus.CANCELED, updated_at=bar.start
                    )
                break

        plan = _FillPlan(
            client_order_id=client_order_id,
            fill=fill,
            commission=incremental_commission,
            strategy_id=strategy_id,
            new_order=new_order,
            execution_result=execution_result,
            new_cumulative_qty=new_cumulative_qty,
            new_weighted_numerator_units=new_weighted_numerator_units,
            new_cumulative_commission=new_cumulative_commission,
            activated_children=activated_children,
        )
        # Conservative liquidity bookkeeping: round the consumed amount UP
        # to quantity_scale so on_bar's running remaining_volume_units can
        # never overstate what this fill actually consumed. Never exceeds
        # remaining_volume_units itself: fillable_qty <= remaining_volume_
        # decimal, which is already quantity_scale-exact, so CEIL can only
        # round up to that same exact bound, never past it.
        consumed_units = to_scaled_int(fillable_qty, quantity_scale, RoundingDirection.CEIL)
        return plan, consumed_units, activated
