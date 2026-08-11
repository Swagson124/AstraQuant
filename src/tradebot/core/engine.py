"""EventDrivenEngine: the one shared synchronous event loop for backtest,
paper, and live composition alike (Phase 8 Task 6) -- no mode flag anywhere
in this module (CLAUDE.md non-negotiable rule 1).

`.run()` pulls bars one at a time from a caller-owned feed (any object
exposing `next_bar() -> Bar | None` -- deliberately duck-typed, never a
formal `tradebot.data.feed.DataFeed` isinstance check, so this module never
has to import `tradebot.data.feed` at all; backtest composition supplies a
`MergedDataFeed`, live/paper composition supplies a `LiveDataFeed`, and
neither is this module's concern). For every bar:

1. `gateway.advance(bar)` runs first, unconditionally, before anything else
   -- this is what atomically ingests any delayed fill for that bar and
   durably acknowledges it (Task 5D's own architecture requirement: "It also
   advances the handler and atomically ingests delayed fills before strategy
   dispatch"). Only after that call returns does this bar's own strategy
   dispatch begin.
2. The bar is routed to every strategy whose own `(symbol, timeframe)`
   matches it, in the exact order `strategies` was constructed with --
   never dict/set iteration order, which this codebase always treats as
   silently nondeterministic.
3. Every `Signal` a strategy's `on_bar()` returns is routed through
   `gateway.route(...)`, in that list's own order, immediately -- one
   `route()` call per Signal, never batched or reordered.

Every step of this trace -- one `EngineEvent` per `advance()` or `route()`
call, in the exact order it happened -- is recorded onto the returned
`EngineRunSummary`, which is this module's one neutral, mode-agnostic
output. Backtest composition builds a `BacktestResult` from the owned
`SimulatedExecutionHandler`/`PortfolioLedger`'s own outputs *after* this
run completes (Task 6 plan: "Backtest composition constructs BacktestResult
... after the neutral engine run") -- never from anything on this summary,
which carries no cost/portfolio state of its own by design.

Fail-closed throughout: a genuine admission/accounting error raised by
`gateway.advance`/`gateway.route` (or a malformed bar/strategy/signal) is
never caught here -- it propagates immediately out of `run()`, which then
never returns a summary at all, and no later bar or signal is ever
processed. A *sanctioned* non-exception outcome (e.g. a `REJECTED`
`AdmissionRouteReceipt`, or `advance()`'s own `lifecycle_receipt=None` for
"nothing changed this bar") is an entirely ordinary result recorded onto the
trace like any other -- never conflated with a raised exception, and never a
reason to stop.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from tradebot.core.identity import build_trigger_key_for_signal
from tradebot.core.models import Bar, Signal, SignalAction
from tradebot.execution.admission_gateway import (
    AdmissionExecutionGateway,
    AdmissionRouteReceipt,
    ExecutionAdvanceReceipt,
)
from tradebot.strategies.base import Strategy


class EventDrivenEngineError(Exception):
    """Base class for every domain exception this module raises."""


class EngineConstructionError(EventDrivenEngineError):
    """Raised when `EventDrivenEngine` is constructed with a non-conforming
    `feed`, `strategies` collection (including a duplicate `strategy_id`,
    or a non-`Strategy` element), or `gateway` -- fail-closed, never a
    silent coercion."""


class NonMonotonicBarError(EventDrivenEngineError):
    """Raised when the feed yields a bar whose `end` moves backward
    relative to the last bar this engine has already processed -- the
    engine's own defense-in-depth clock guard, mirroring
    `MergedDataFeed`'s identical per-child contract but applied to the
    whole event stream this engine actually consumes (never trusting an
    arbitrary caller-supplied feed to already enforce it)."""


class SignalSourceMismatchError(EventDrivenEngineError):
    """Raised when a `Signal` a strategy's `on_bar()` returned does not
    match the exact bar/strategy that supposedly produced it -- symbol,
    timeframe, strategy_id, and decision_time (the triggering bar's own
    close, per `Signal`'s own docstring) must all agree exactly. Never
    silently dropped or coerced."""


@dataclass(frozen=True)
class EngineEvent:
    """One deterministic step of the engine's own trace, in the exact
    order it happened -- either the one `advance()` call for a bar
    (`kind="advance"`, `strategy_id=None`, `route_receipt=None`) or one
    `route()` call for one Signal a matching strategy produced
    (`kind="route"`, `advance_receipt=None`). `sequence` is a strictly
    increasing 1-based counter across the whole engine's lifetime (survives
    across repeated `run()` calls), so a caller can always recover the
    exact global order without relying on list position alone."""

    sequence: int
    kind: str
    bar_end: datetime
    symbol: str
    strategy_id: str | None
    advance_receipt: ExecutionAdvanceReceipt | None
    route_receipt: AdmissionRouteReceipt | None


@dataclass(frozen=True)
class EngineRunSummary:
    """The neutral, mode-agnostic outcome of `EventDrivenEngine.run()`.
    Reflects the engine's *total* processed state across every `run()` call
    made on this engine instance so far (see `run()`'s own idempotent-
    exhaustion docstring) -- calling `run()` again after the feed is
    already exhausted returns an equal (`==`) summary, never a partial or
    re-processed one."""

    bars_processed: int
    events: tuple[EngineEvent, ...]


def _validate_signal_source(signal: Signal, bar: Bar, strategy: Strategy) -> None:
    if type(signal) is not Signal:
        raise SignalSourceMismatchError(
            f"EventDrivenEngine.run: {strategy.strategy_id!r}.on_bar() returned a non-Signal "
            f"{signal!r}"
        )
    if (
        signal.symbol != bar.symbol
        or signal.timeframe != bar.timeframe
        or signal.strategy_id != strategy.strategy_id
        or signal.decision_time != bar.end
    ):
        raise SignalSourceMismatchError(
            "EventDrivenEngine.run: Signal "
            f"(strategy_id={signal.strategy_id!r}, symbol={signal.symbol!r}, "
            f"timeframe={signal.timeframe!r}, decision_time={signal.decision_time!r}) does not "
            f"match its source bar/strategy (strategy_id={strategy.strategy_id!r}, "
            f"symbol={bar.symbol!r}, timeframe={bar.timeframe!r}, bar.end={bar.end!r})"
        )


class EventDrivenEngine:
    """See module docstring. Constructed once against a caller-owned feed,
    an ordered collection of `Strategy` instances, and one
    `AdmissionExecutionGateway` -- never a broker, never a cost model, never
    anything backtest-specific."""

    def __init__(self, feed: object, strategies, gateway: AdmissionExecutionGateway) -> None:
        if not callable(getattr(feed, "next_bar", None)):
            raise EngineConstructionError(
                f"EventDrivenEngine: feed must implement next_bar(), got {type(feed)!r}"
            )
        if type(strategies) not in (tuple, list):
            raise EngineConstructionError(
                "EventDrivenEngine: strategies must be a tuple or list, got "
                f"{type(strategies)!r}"
            )
        ordered_strategies = tuple(strategies)
        seen_ids: set[str] = set()
        for strategy in ordered_strategies:
            if not isinstance(strategy, Strategy):
                raise EngineConstructionError(
                    "EventDrivenEngine: every element of strategies must be a Strategy "
                    f"instance, got {type(strategy)!r}"
                )
            if strategy.strategy_id in seen_ids:
                raise EngineConstructionError(
                    f"EventDrivenEngine: duplicate strategy_id {strategy.strategy_id!r}"
                )
            seen_ids.add(strategy.strategy_id)
        if type(gateway) is not AdmissionExecutionGateway:
            raise EngineConstructionError(
                "EventDrivenEngine: gateway must be an exact AdmissionExecutionGateway, got "
                f"{type(gateway)!r}"
            )

        self._feed = feed
        self._strategies = ordered_strategies
        self._gateway = gateway
        self._last_bar_end: datetime | None = None
        self._sequence = 0
        self._bars_processed = 0
        self._events: list[EngineEvent] = []

    def run(self) -> EngineRunSummary:
        """Process every bar the feed yields until exhaustion (`next_bar()`
        returns `None`), then return the total `EngineRunSummary` for this
        engine instance. Safe and idempotent to call again afterward: a
        feed that is already exhausted keeps returning `None` (its own
        idempotent-exhaustion contract), so a repeat call processes zero
        additional bars and returns a summary equal to the one before it --
        never a re-processed bar, never a double-routed signal."""
        while True:
            bar = self._feed.next_bar()
            if bar is None:
                break
            if type(bar) is not Bar:
                raise EngineConstructionError(
                    f"EventDrivenEngine.run: feed yielded a non-Bar {bar!r}"
                )
            if self._last_bar_end is not None and bar.end < self._last_bar_end:
                raise NonMonotonicBarError(
                    f"EventDrivenEngine.run: bar.end {bar.end!r} for symbol {bar.symbol!r} "
                    f"moved backward relative to the last processed bar.end "
                    f"{self._last_bar_end!r}"
                )
            self._last_bar_end = bar.end

            self._advance_and_record(bar)
            self._dispatch_and_route(bar)

            self._bars_processed += 1

        return EngineRunSummary(bars_processed=self._bars_processed, events=tuple(self._events))

    def _advance_and_record(self, bar: Bar) -> None:
        advance_receipt = self._gateway.advance(bar)
        self._sequence += 1
        self._events.append(
            EngineEvent(
                sequence=self._sequence,
                kind="advance",
                bar_end=bar.end,
                symbol=bar.symbol,
                strategy_id=None,
                advance_receipt=advance_receipt,
                route_receipt=None,
            )
        )

    def _dispatch_and_route(self, bar: Bar) -> None:
        for strategy in self._strategies:
            if strategy.symbol != bar.symbol or strategy.timeframe != bar.timeframe:
                continue
            signals = strategy.on_bar(bar)
            if type(signals) is not list:
                raise SignalSourceMismatchError(
                    f"EventDrivenEngine.run: {strategy.strategy_id!r}.on_bar() must return a "
                    f"list[Signal], got {type(signals)!r}"
                )
            for signal in signals:
                _validate_signal_source(signal, bar, strategy)
                ownership_token = None
                if signal.action is SignalAction.ENTER_LONG:
                    ownership_token = build_trigger_key_for_signal(
                        signal.strategy_id,
                        signal.symbol,
                        signal.action.value,
                        signal.decision_time,
                    )
                route_receipt = self._gateway.route(
                    signal=signal,
                    source_bar=bar,
                    evaluated_at=bar.end,
                    ownership_token=ownership_token,
                )
                self._sequence += 1
                self._events.append(
                    EngineEvent(
                        sequence=self._sequence,
                        kind="route",
                        bar_end=bar.end,
                        symbol=bar.symbol,
                        strategy_id=strategy.strategy_id,
                        advance_receipt=None,
                        route_receipt=route_receipt,
                    )
                )
