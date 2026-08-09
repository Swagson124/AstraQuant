"""AdmittedOrderInstruction: the one neutral, shared execution instruction
type (Task 5C2 rebuild, "One exact shared instruction type").

Owns the real definition that used to live in `tradebot.backtest.models`.
`tradebot.backtest.models` re-exports this exact same class object (never a
copy) so every existing import remains compatible, while
`tradebot.execution.admission` and `tradebot.risk` — which must never import
`tradebot.backtest` (tests/test_architecture_boundaries.py) — can construct
and return it directly. `tradebot.execution.handler.ExecutionHandler`'s
`replace_protection()` runtime type guard checks `type(x) is
AdmittedOrderInstruction`, so this module and `tradebot.backtest.models`
must always resolve to the identical class object, never a field-equivalent
lookalike.
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.core.models import OrderSide, OrderType, TimeInForce


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


def _require_positive_finite_float(name: str, value: float) -> None:
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be positive and finite, got {value!r}")


class AdmittedOrderInstruction(BaseModel):
    """One concrete order instruction to submit to an ExecutionHandler,
    already approved by Phase 7 admission. An OTO entry + protective-stop
    pair is two instructions sharing a strategy_id/symbol, the child's
    parent_instruction_id pointing at the parent's instruction_id — Task 1
    defines only this shared shape; Task 4/5 own how it is produced and
    submitted through the real Phase 7 OTO lifecycle."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instruction_id: str
    parent_instruction_id: str | None
    strategy_id: str
    symbol: str
    side: OrderSide
    order_type: OrderType
    time_in_force: TimeInForce
    quantity: float
    limit_price: float | None
    stop_price: float | None
    source_bar_end: datetime
    """The end of the real Phase 7 source bar that triggered admission —
    the earliest bar this instruction may fill against (never same-bar)."""

    @model_validator(mode="after")
    def _validate(self) -> AdmittedOrderInstruction:
        if not self.instruction_id.strip():
            raise ValueError("AdmittedOrderInstruction.instruction_id must not be empty")
        if self.parent_instruction_id is not None and not self.parent_instruction_id.strip():
            raise ValueError(
                "AdmittedOrderInstruction.parent_instruction_id must not be empty when provided"
            )
        if not self.strategy_id.strip():
            raise ValueError("AdmittedOrderInstruction.strategy_id must not be empty")
        if not self.symbol.strip():
            raise ValueError("AdmittedOrderInstruction.symbol must not be empty")
        _require_positive_finite_float("AdmittedOrderInstruction.quantity", self.quantity)
        if self.order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT) and self.limit_price is None:
            raise ValueError(
                f"AdmittedOrderInstruction.limit_price is required for order_type={self.order_type}"
            )
        if self.order_type in (OrderType.STOP, OrderType.STOP_LIMIT) and self.stop_price is None:
            raise ValueError(
                f"AdmittedOrderInstruction.stop_price is required for order_type={self.order_type}"
            )
        if self.limit_price is not None:
            _require_positive_finite_float("AdmittedOrderInstruction.limit_price", self.limit_price)
        if self.stop_price is not None:
            _require_positive_finite_float("AdmittedOrderInstruction.stop_price", self.stop_price)
        _require_utc("AdmittedOrderInstruction.source_bar_end", self.source_bar_end)
        return self
