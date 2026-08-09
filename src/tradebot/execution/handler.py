"""ExecutionHandler: the one signal-to-fill substitution surface Phase 8's
event-driven engine (Task 6) submits already-admitted order instructions
through, advances the simulated/live clock via, and reads broker-shaped
risk evidence from.

Deliberately carries no mode flag and no branch of any kind: a caller that
needs backtest vs. paper vs. live behavior swaps which concrete
ExecutionHandler implementation it constructs (docs/superpowers/specs/
2026-08-08-phase-8-backtesting-design.md, "Admission and execution") --
never something this protocol's shape or any implementation's own logic
inspects. `tradebot.backtest.execution.SimulatedExecutionHandler` is
Task 4's own implementation; a live/paper implementation is out of this
task's scope.

`submit` accepts the same `AdmittedOrderInstruction` Task 1 already
defined -- this module does not duplicate that shape, only names the
protocol method that consumes it.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from tradebot.backtest.models import AdmittedOrderInstruction, ExecutionResult
from tradebot.core.models import AccountInfo, Bar, Order, Position
from tradebot.execution.replacement_models import ReplacementResult


@runtime_checkable
class ExecutionHandler(Protocol):
    """Advances the clock (`on_bar`), accepts already-admitted order
    instructions (`submit`), cancels a resting order (`cancel`), and
    answers broker-shaped risk-evidence reads (`get_account`,
    `get_positions`, `list_open_orders`) -- nothing else. No mode
    attribute or parameter exists anywhere on this protocol.

    `on_bar` returns exactly the `ExecutionResult` values this call itself
    produced (never the handler's full cumulative history) -- an
    identical, already-processed bar replay returns `()`."""

    def on_bar(self, bar: Bar) -> tuple[ExecutionResult, ...]: ...

    def submit(self, instruction: AdmittedOrderInstruction) -> Order: ...

    def cancel(self, client_order_id: str) -> Order: ...

    def get_account(self) -> AccountInfo: ...

    def get_positions(self) -> list[Position]: ...

    def list_open_orders(self) -> list[Order]: ...

    def get_order(self, client_order_id: str) -> Order | None: ...

    def replace_protection(
        self, *, target_client_order_id: str, replacement: AdmittedOrderInstruction
    ) -> ReplacementResult:
        """Atomically replaces one still-live protective-stop order
        (`target_client_order_id`) with an already-admitted `replacement`
        instruction -- one operation, never a `cancel()` followed by a
        `submit()`. Reports exactly one of the four `ReplacementOutcome`
        values via the returned frozen `ReplacementResult`; never mutates
        anything on `REJECTED_NO_CHANGE`, `FILLED_INSTEAD`, or
        `AMBIGUOUS`."""
        ...
