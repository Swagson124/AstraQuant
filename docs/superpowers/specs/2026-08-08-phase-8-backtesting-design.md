# Phase 8 Event-Driven Backtesting Design

## Objective and scope

Phase 8 adds deterministic backtesting to the production architecture. The same event engine,
strategies, signal routing, Phase 7 admission services, close-admission path, portfolio contracts,
and analytics contracts must work in backtest, paper, and live modes. Only `DataFeed` and
`ExecutionHandler` implementations may vary by mode.

This phase includes historical replay, simulated execution, spread/slippage/commission models,
cash/position/fill accounting, complete metrics, deterministic JSON artifacts, strategy comparison,
and end-to-end synthetic backtests for all five strategies. Phase 9 owns walk-forward testing,
parameter optimization, robustness analysis, historical data selection, and Gate A. Phase 8 never
accesses credentials, Alpaca, paper, or live endpoints.

## Approaches considered

The selected approach is one synchronous engine with injected feed and execution handler.
`EventDrivenEngine` owns deterministic bar ordering and signal dispatch. A shared
`AdmissionExecutionGateway` converts signals into admitted order instructions using the real Phase 7
services, then delegates only actual order/fill behavior to the injected execution handler.
Backtests use `SimulatedExecutionHandler`; later paper/live composition uses a broker-backed handler
without changing the engine.

A simulator implemented only as `BrokerInterface` was rejected because `OrderManager` does not
represent Phase 7's OTO entry, reservation, close, and fill-accounting contracts, and the swappable
boundary would be the broker rather than the required execution handler. Vectorized
strategy-specific backtests were rejected because they bypass the production strategy/event/risk
path and invite look-ahead. Phase 9 may use vectorization only as a non-authoritative research
accelerator whose candidates are revalidated by this engine.

## Runtime architecture

```text
DataFeed.next_bar()
  -> EventDrivenEngine
      -> ExecutionHandler.on_bar(bar)        # pending fills/stops, then mark
      -> matching Strategy.on_bar(bar)
      -> AdmissionExecutionGateway.route(signal, source_bar)
          -> RiskContextService / Phase 7C close admission
          -> ExecutionHandler.submit(admitted instruction)
      -> PortfolioLedger.apply_fill(fill)
      -> equity snapshot
  -> metrics -> deterministic artifacts
```

There is no mode switch inside strategy, risk, admission, portfolio, or metrics code. Mode is chosen
once during composition by supplying concrete feed and execution-handler objects.

### Events and ordering

The engine is single-threaded. `MergedDataFeed` merges child feeds by
`(bar.end, symbol, timeframe)` and rejects non-monotonic input. At a timestamp, bars use that stable
order. For each bar, pending orders and protective stops are evaluated before the strategy sees the
completed bar. Signals emitted at close fill no earlier than the next eligible bar, preventing
same-bar look-ahead.

The immutable records are `AdmittedOrderInstruction`, `ExecutionResult`, `EquityPoint`,
`RoundTripTrade`, and `BacktestResult`. Existing `Bar`, `Signal`, `Order`, `Fill`, and `Position`
remain authoritative and are not duplicated.

### Admission and execution

`AdmissionExecutionGateway` is the only signal-to-order path.

- `ENTER_LONG` calls `RiskContextService.evaluate_and_admit_entry` with the real source bar and
  deterministic event-clock deadlines. Rejection emits no order. An admitted verdict is converted
  from scaled evidence into an entry plus protective stop and submitted through the existing Phase 7
  OTO/admission lifecycle.
- `EXIT_LONG` uses the real Phase 7C strategy-exit reservation and ordinary-close admission before
  submission. It can close only the simulator/broker-reported quantity for the matching episode.
- Protective-stop activation and fills preserve Phase 7 contingent authorization and child
  identities. No stop exists only in the portfolio ledger.
- Duplicate signals reuse deterministic trigger/client-order identities and cannot duplicate a
  position.

The simulator provides coherent broker evidence to `RiskContextService` through the same protocols
as production. It cannot construct an `AdmissionVerdict`, reservation, or risk evidence DTO.

### Simulated execution and costs

Marketable entries and strategy exits fill at the next eligible bar open. A protective sell stop
fills when `bar.low <= stop_price`; a gap below the stop uses the worse bar open before costs. A buy
limit fills at `min(limit_price, bar.open)` only when the bar trades at or below the limit; sells are
symmetric. Unsupported or ambiguous orders fail closed.

Costs are immutable and configured in `config/backtest.yaml`: half-spread basis points, adverse
slippage basis points, and per-order/per-unit commission with a minimum. Monetary arithmetic uses
bounded `Decimal` plus explicit quantization. Float appears only at existing model boundaries.

### Portfolio and trade accounting

`PortfolioLedger` is the simulator's truth and exposes broker-shaped `AccountInfo` and `Position`
snapshots. It maintains cash, FIFO lots, realized P&L, commissions, marks, and an append-only fill
ledger. Equity is cash plus marked inventory. FIFO matching produces deterministic round trips;
partial exits are explicit and open inventory is never reported as realized. Negative cash, naked
short inventory, oversells, and duplicate fill IDs fail closed.

### Metrics

Metrics use net-of-cost round trips and the UTC equity curve: starting/ending equity, net profit,
total and annualized return; maximum drawdown amount/percent/peak/trough/recovery; Sharpe and Sortino;
profit factor; win/loss rates; average/median win and loss; expectancy; payoff ratio; largest
win/loss; streaks; trade count; exposure time; turnover; and per-strategy/per-symbol breakdowns.
Strategy comparison has stable ordering. Undefined ratios are `null` with a reason code, never NaN
or Infinity.

### Deterministic artifacts and CLI

`BacktestArtifactWriter` writes canonical UTF-8 `manifest.json`, `metrics.json`,
`strategy_comparison.json`, `equity_curve.jsonl`, `orders.jsonl`, `fills.jsonl`, and `trades.jsonl`.
Keys and records are sorted, timestamps are canonical UTC, and Decimals are strings. The run ID is a
SHA-256 digest of schema/engine versions, canonical configs, strategy hashes, input-bar digest, and
cost configuration. Paths, wall clock, hostname, and randomness are excluded. Equal inputs produce
byte-identical artifacts in different directories.

`scripts/run_backtest.py` accepts explicit local data and output paths. It refuses paper/live mode,
URLs, credentials, and network acquisition. Failed writes never masquerade as completed runs: files
are assembled in a sibling temporary directory and renamed only after validation.

## Testing and completion gates

Strict TDD applies to every slice. Tests prove that entries and exits cannot reach the simulator
without Phase 7 admission, the engine works with multiple handler implementations without mode
branches, next-bar execution/costs/accounting/metrics are deterministic, and all five real YAML
strategies complete synthetic end-to-end runs through real Phase 7 entry and close admission.

Phase closure requires focused gates during slices, one meaningful full integration boundary,
optimized-mode capital-sensitive tests, Ruff, Black, whitespace gates, independent Codex High
review, `PROJECT.md` update, and one consolidated Cowork/Opus audit of the exact candidate. Phase 9
cannot start before approval.
