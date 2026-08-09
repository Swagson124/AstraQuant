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
from datetime import UTC, datetime
from decimal import Decimal
from types import MappingProxyType

from tradebot.backtest.costs import CompositeCostModel
from tradebot.backtest.models import AdmittedOrderInstruction, EquityPoint, ExecutionResult
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.core.exposure_ledger import _exact_difference, _exact_sum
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

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
"""The handler's own event clock before any bar has ever been processed.
`PortfolioLedger.account_info`/`.mark` only ever reject an `at`/`bar.end`
that precedes their own internally tracked clock, which starts at `None`
(unconditionally accepting) -- so this sentinel only has to be a valid,
safely-early UTC timestamp, never a value anything compares data against."""

_SUPPORTED_ORDER_TYPES = (OrderType.MARKET, OrderType.LIMIT, OrderType.STOP)


def _require_canonical_string(name: str, value: object) -> str:
    """Reject anything but a genuine, non-empty, built-in `str` that is
    already its own stripped form (mirrors
    `tradebot.backtest.portfolio._require_canonical_string`)."""
    if type(value) is not str or not value or value != value.strip():
        raise ValueError(
            f"{name} must be a non-empty, canonical (unstripped-equal) string, got {value!r}"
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


def _nonnegative_float_to_exact_decimal(name: str, value: object) -> Decimal:
    if type(value) is not float:
        raise ValueError(f"{name} must be a built-in float, got {type(value).__name__}")
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{name} must be a non-negative finite float, got {value!r}")
    decimal_value = Decimal(str(value))
    _require_exact_scale(name, decimal_value, MAX_SUPPORTED_SCALE)
    return decimal_value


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


def _reference_price(order: Order, bar: Bar) -> Decimal | None:
    """The pessimistic-cost-adjustment-free reference price for `order`
    against `bar`, or `None` if `order` does not trigger on this bar at
    all (docs/superpowers/specs/2026-08-08-phase-8-backtesting-design.md,
    "Simulated execution and costs")."""
    open_ = Decimal(str(bar.open))
    if order.order_type is OrderType.MARKET:
        return open_
    high = Decimal(str(bar.high))
    low = Decimal(str(bar.low))
    if order.order_type is OrderType.LIMIT:
        limit = Decimal(str(order.limit_price))
        if order.side is OrderSide.BUY:
            return min(limit, open_) if low <= limit else None
        return max(limit, open_) if high >= limit else None
    if order.order_type is OrderType.STOP:
        stop = Decimal(str(order.stop_price))
        if order.side is OrderSide.SELL:
            return min(stop, open_) if low <= stop else None
        return max(stop, open_) if high >= stop else None
    raise ValueError(f"_reference_price: unsupported order_type {order.order_type!r}")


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
        self._oto_by_parent: dict[str, tuple[OtoParentSubmissionResult, str]] = {}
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
        client_order_id = instruction.instruction_id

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

        quantity_decimal = _positive_float_to_exact_decimal(
            "AdmittedOrderInstruction.quantity", instruction.quantity
        )
        if instruction.limit_price is not None:
            _positive_float_to_exact_decimal(
                "AdmittedOrderInstruction.limit_price", instruction.limit_price
            )
        if instruction.stop_price is not None:
            _positive_float_to_exact_decimal(
                "AdmittedOrderInstruction.stop_price", instruction.stop_price
            )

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
            # (Finding 5).
            if parent_order.side is not OrderSide.BUY:
                raise ValueError(
                    "submit: a parent-linked child requires a BUY parent order, got parent "
                    f"side {parent_order.side!r}"
                )
            if instruction.side is not OrderSide.SELL:
                raise ValueError(
                    f"submit: a parent-linked child must be a SELL order, got {instruction.side!r}"
                )
            if instruction.order_type is not OrderType.STOP:
                raise ValueError(
                    "submit: a parent-linked child must be a STOP order, got "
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
    ) -> OtoParentSubmissionResult:
        client_order_id = _require_canonical_string("submit_oto.client_order_id", client_order_id)
        symbol = _require_canonical_string("submit_oto.symbol", symbol)
        tif = TimeInForce(time_in_force)
        # OTO boundary (Finding 6): only the built-in canonical DAY
        # time-in-force is a legitimate OTO entry -- reject anything else
        # before any evidence lookup or mutation.
        if tif is not TimeInForce.DAY:
            raise ValueError(
                f"submit_oto: time_in_force must be exactly 'day', got {time_in_force!r}"
            )

        quantity_decimal = _positive_float_to_exact_decimal("submit_oto.quantity", quantity)
        limit_decimal = _positive_float_to_exact_decimal("submit_oto.limit_price", limit_price)
        stop_decimal = _positive_float_to_exact_decimal("submit_oto.stop_price", stop_price)
        if stop_decimal >= limit_decimal:
            raise ValueError(
                f"submit_oto: stop_price ({stop_decimal!r}) must be strictly less than "
                f"limit_price ({limit_decimal!r})"
            )

        strategy_id = _require_canonical_string(
            "submit_oto strategy_resolver result", self._strategy_resolver(client_order_id)
        )

        existing = self._oto_by_parent.get(client_order_id)
        if existing is not None:
            existing_result, existing_strategy_id = existing
            replay_matches = (
                existing_strategy_id == strategy_id
                and existing_result.child.symbol == symbol
                and existing_result.child.time_in_force == time_in_force
                and self._order_quantity_decimal[client_order_id] == quantity_decimal
                and Decimal(str(self._orders[client_order_id].limit_price)) == limit_decimal
                and Decimal(
                    str(self._orders[existing_result.child.child_client_order_id].stop_price)
                )
                == stop_decimal
            )
            if not replay_matches:
                raise ValueError(
                    f"submit_oto: conflicting retry for client_order_id {client_order_id!r}"
                )
            return existing_result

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

        quantity_units = to_scaled_int(quantity_decimal, quantity_scale, RoundingDirection.FLOOR)
        stop_units = to_scaled_int(stop_decimal, price_scale, RoundingDirection.CEIL)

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
            order_type=OrderType.STOP,
            time_in_force=tif,
            status=OrderStatus.HELD,
            stop_price=stop_price,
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
            order_type="stop",
            time_in_force=time_in_force,
            status="held",
            evidence=(
                "SimulatedExecutionHandler.submit_oto deterministic evidence for "
                f"client_order_id={client_order_id!r}"
            ),
        )
        result = OtoParentSubmissionResult(
            broker_order_id=_broker_order_id(client_order_id),
            status="submitted",
            filled_quantity=0.0,
            child=child_evidence,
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
        self._oto_by_parent[client_order_id] = (result, strategy_id)

        return result

    def recover_oto(self, *, client_order_id: str) -> OtoParentSubmissionResult | None:
        client_order_id = _require_canonical_string("recover_oto.client_order_id", client_order_id)
        existing = self._oto_by_parent.get(client_order_id)
        if existing is None:
            return None
        return existing[0]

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

        remaining_volume = _nonnegative_float_to_exact_decimal("bar.volume", bar.volume)
        results_start_index = len(self._execution_results)

        # Stable raw submission order, re-testing each order's *current*
        # status at its own position -- never a snapshot filtered before
        # the loop starts. This is what lets a child a strictly earlier
        # parent activates mid-loop (HELD -> SUBMITTED) still get
        # conservatively evaluated later in this same bar, against
        # whatever volume remains (Finding 4).
        for client_order_id in self._orders_by_symbol.get(bar.symbol, []):
            if remaining_volume <= 0:
                break
            current_status = self._orders[client_order_id].status
            if current_status not in (OrderStatus.SUBMITTED, OrderStatus.PARTIALLY_FILLED):
                continue
            filled = self._try_fill_one(client_order_id, bar, remaining_volume)
            if filled > 0:
                remaining_volume = _exact_difference(remaining_volume, filled)

        equity_point = self._ledger.mark(bar)
        self._equity_curve.append(equity_point)
        self._last_bar_by_symbol[bar.symbol] = bar
        if self._clock is None or bar.end > self._clock:
            self._clock = bar.end

        return tuple(self._execution_results[results_start_index:])

    def _try_fill_one(self, client_order_id: str, bar: Bar, remaining_volume: Decimal) -> Decimal:
        """Evaluate one pending order against `bar`; if it triggers and
        `remaining_volume` allows it, precompute the entire updated plan
        -- Fill/ExecutionResult, cumulative quantity/commission/weighted-
        price-numerator, the fully reconstructed and re-validated `Order`,
        and any child activation this fill causes -- from local values
        only, then make the *one* fallible call, `PortfolioLedger.
        apply_fill`. Every value committed afterward is already known-
        good: no fallible arithmetic or model construction remains
        between that call's success and the plain dict/list assignments
        that follow (docs/superpowers/sdd/2026-08-08-phase-8-backtesting/
        task-4-brief.md, Finding 3). Returns the quantity filled
        (`Decimal(0)` if it did not trigger, had nothing left to fill, or
        no volume was available -- never a partial mutation on
        rejection)."""
        order = self._orders[client_order_id]
        source_end = self._source_end_by_client_id[client_order_id]
        if not (bar.start >= source_end and bar.end > source_end):
            return Decimal(0)

        reference_price = _reference_price(order, bar)
        if reference_price is None:
            return Decimal(0)

        remaining_order_qty = _exact_difference(
            self._order_quantity_decimal[client_order_id],
            self._filled_quantity_decimal[client_order_id],
        )
        if remaining_order_qty <= 0:
            return Decimal(0)
        fillable_qty = min(remaining_order_qty, remaining_volume)
        if fillable_qty <= 0:
            return Decimal(0)

        execution_price = self._cost_model.execution_price(order.side, reference_price)

        # Finding 1: commission is charged per *order*, not per partial
        # fill -- each fill charges only the exact difference between the
        # cost schedule's total commission at the new cumulative quantity
        # and its total at the prior cumulative quantity, so every
        # incremental charge is exact and the sum across every partial
        # fill of one order always equals that order's own one-shot
        # commission at its full quantity.
        new_cumulative_qty = _exact_sum(
            (self._filled_quantity_decimal[client_order_id], fillable_qty)
        )
        prior_commission = self._cumulative_commission_decimal[client_order_id]
        new_cumulative_commission = self._cost_model.commission(new_cumulative_qty, execution_price)
        incremental_commission = _exact_difference(new_cumulative_commission, prior_commission)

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
        # 3), unlike the Decimal `/` operator this replaces.
        price_units = to_scaled_int(execution_price, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR)
        fillable_qty_units = to_scaled_int(
            fillable_qty, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR
        )
        new_weighted_numerator_units = (
            self._weighted_price_numerator_units[client_order_id] + price_units * fillable_qty_units
        )
        new_cumulative_qty_units = to_scaled_int(
            new_cumulative_qty, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR
        )
        avg_price_units = new_weighted_numerator_units // new_cumulative_qty_units
        avg_price = from_scaled_int(avg_price_units, MAX_SUPPORTED_SCALE)

        is_fully_filled = new_cumulative_qty == self._order_quantity_decimal[client_order_id]
        new_status = OrderStatus.FILLED if is_fully_filled else OrderStatus.PARTIALLY_FILLED
        new_order = _replace_order(
            order,
            status=new_status,
            filled_quantity=float(new_cumulative_qty),
            filled_avg_price=float(avg_price),
            updated_at=bar.start,
        )

        activated_children: dict[str, Order] = {}
        if is_fully_filled:
            for child_id in self._children_by_parent.get(client_order_id, ()):
                child = self._orders[child_id]
                if child.status is OrderStatus.HELD:
                    activated_children[child_id] = _replace_order(
                        child, status=OrderStatus.SUBMITTED, updated_at=bar.start
                    )

        # The one fallible portfolio call -- everything above is already
        # validated; everything below is a plain, infallible assignment
        # (Finding 3).
        self._ledger.apply_fill(fill, incremental_commission, strategy_id=strategy_id)

        self._filled_quantity_decimal[client_order_id] = new_cumulative_qty
        self._weighted_price_numerator_units[client_order_id] = new_weighted_numerator_units
        self._cumulative_commission_decimal[client_order_id] = new_cumulative_commission
        self._orders[client_order_id] = new_order
        self._execution_results.append(execution_result)
        for child_id, activated_order in activated_children.items():
            self._orders[child_id] = activated_order

        return fillable_qty
