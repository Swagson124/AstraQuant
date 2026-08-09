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

The selected approach is one synchronous engine with an injected feed and one shared admission/
execution gateway. `EventDrivenEngine` owns deterministic feed iteration and strategy dispatch.
`AdmissionExecutionGateway` owns the injected `ExecutionHandler`, converts signals into admitted
orders using the real Phase 7 services, advances the handler, and durably acknowledges every fill
before any strategy sees the completed bar. Backtests use `SimulatedExecutionHandler`; later
paper/live composition uses a broker-backed handler without changing the engine or gateway.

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
      -> AdmissionExecutionGateway.advance(bar)
          -> ExecutionHandler.on_bar(bar)    # pending fills/stops, then mark
          -> ExecutionLifecycleStore.ingest_execution_batch(...)
          -> durable acknowledgement
      -> matching Strategy.on_bar(bar)
      -> AdmissionExecutionGateway.route(signal, source_bar, now)
          -> RiskContextService / Phase 7C close admission
          -> ExecutionHandler submission/replacement port
  -> mode composition builds result -> metrics -> deterministic artifacts
```

There is no mode switch inside strategy, risk, admission, portfolio, or metrics code. Mode is chosen
once during composition by supplying a concrete feed and execution handler to the gateway. The
gateway owns exactly one handler so the engine cannot advance one handler and submit through another.

### Events and ordering

The engine is single-threaded. `MergedDataFeed` merges child feeds by
`(bar.end, symbol, timeframe)` and rejects non-monotonic input. At a timestamp, bars use that stable
order. For each bar, pending orders and protective stops are evaluated and the resulting fill batch
is atomically ingested before the strategy sees the completed bar. Signals emitted at close fill no
earlier than the next eligible bar, preventing same-bar look-ahead. If ingestion fails, the immutable
batch remains pending and no later event runs until exact replay succeeds; Phase 8 may fail-stop and
deterministically rerun rather than add a general durable event inbox/outbox. A retry re-ingests the
captured batch before it may call the handler again.

The immutable records are `AdmittedOrderInstruction`, `ExecutionResult`, `EquityPoint`,
`RoundTripTrade`, and `BacktestResult`. Existing `Bar`, `Signal`, `Order`, `Fill`, and `Position`
remain authoritative and are not duplicated.

### Admission and execution

`AdmissionExecutionGateway` is the only signal-to-order path. `route(...)` returns an immutable
admission/submission receipt, never an `ExecutionResult`: a realized fill cannot exist until a later
eligible bar. `advance(...)` returns the durably acknowledged execution batch.

- `ENTER_LONG` calls `RiskContextService.evaluate_and_admit_entry` with the real source bar and
  deterministic event-clock deadlines. Rejection emits no order. The exact risk-approved scaled
  limit and protective-stop prices are persisted as executable evidence; they are never reconstructed
  later from rounded risk totals. The resulting entry/stop pair is submitted through the existing
  Phase 7 OTO/admission lifecycle. The immutable evidence binds `trigger_key`, verdict ID/hash,
  entry-reservation ID, admitted quantity, limit, stop, and scales under its own content hash in the
  same RiskContext transaction. Missing legacy evidence fails closed.
- `EXIT_LONG` uses the real Phase 7C strategy-exit reservation and ordinary-close admission. When an
  OTO stop already protects the episode, a durable replacement handoff is prepared while the stop
  remains active, then resolved from one of four handler outcomes: `CONFIRMED`,
  `REJECTED_NO_CHANGE`, `FILLED_INSTEAD`, or `AMBIGUOUS`. A raw cancel followed by submit is
  forbidden. Ambiguity blocks the episode for reconciliation; a stop that filled first is ingested
  before any stale exit is reconsidered.
- Protective-stop activation and fills preserve Phase 7 contingent authorization and child
  identities. No stop exists only in the portfolio ledger.
- Duplicate signals reuse deterministic trigger/client-order identities and cannot duplicate a
  position.

The successor Phase 8 execution schema is an additive, hash-bound successor version. It persists executable entry
terms and `protective_exit_handoffs`, and installs trigger-enforced close/protection/handoff
transitions only after verifying the exact Phase 7 predecessor. Sealed Phase 7 migration bodies and
their historical checksums are never rewritten; the successor may atomically replace the owned
transition trigger and the ownership verifier explicitly recognizes that sanctioned successor.

`PREPARED` atomically contains the real Phase 7C admission, its local-only `pending_submit` order,
the still-live old protection, and exact supersession binding before any handler call. The old stop
and new exit consume closable quantity exactly once only when that row proves identical episode,
strategy, symbol, quantity, scales, `supersedes_close_reservation_id`, broker-live old stop, and
local-only replacement; arbitrary exclusion of a protective obligation is forbidden. The handler
contract is `replace_protection(*, target_client_order_id: str, replacement:
AdmittedOrderInstruction) -> ReplacementResult`. The frozen result carries one of the four outcomes,
target-order evidence, replacement-order evidence when present, and reconciliation evidence. Durable
handoff transitions are exactly `PREPARED -> CONFIRMED | ABORTED | FILLED_INSTEAD | AMBIGUOUS`;
`AMBIGUOUS` can resolve only through reconciliation. `CONFIRMED` advances the already-admitted
replacement order to submitted; admission never occurs after external replacement.

Fill persistence uses `ingest_execution_batch(*, fills: tuple[Fill, ...], orders: tuple[Order, ...],
event_at: datetime, protection_expires_at: datetime) -> ExecutionLifecycleReceipt` in one transaction.

The simulator provides coherent broker evidence to `RiskContextService` through the same protocols
as production. It cannot construct an `AdmissionVerdict`, reservation, or risk evidence DTO. Event
time is injected into broker-evidence acquisition and OTO materialization so historical bars are not
compared with wall clock. It drives broker-evidence timestamps and every first-materialization
expiry/created/updated comparison; existing production callers retain a system-clock default.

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
