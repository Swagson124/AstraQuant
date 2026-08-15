# Phase 9 Optimization and Validation Design

## Objective

Phase 9 determines, as cheaply and honestly as possible, whether each of the five committed
strategies has enough out-of-sample evidence to be presented for Gate A review. It adds
walk-forward validation, bounded parameter search, robustness analysis, historical-data authority,
asset-aware pessimistic costs, and canonical machine-readable evidence.

Phase 9 does not authorize Gate A, enable a committed strategy, access a paper or live trading
endpoint, or advance to Phase 10. Its terminal state is ready_for_cowork_audit. After Cowork
approves the exact candidate, the project stops at needs_human_gate_a.

## Baseline and isolation

All work starts from commit 469031ae2328eaf77cc0351dbf91196b6ccc4228, the direct post-audit
housekeeping child of the audited Phase 8 commit. Work occurs only in the isolated
C:\Projects\TradingBot\.worktrees\phase-9 worktree on branch codex/phase-9. The conflicted root
checkout is never modified.

## Non-negotiable architecture

- Every authoritative validation run uses the existing run_backtest entry point, shared
  EventDrivenEngine, real strategies, Phase 7 RiskContextService, AdmissionExecutionGateway,
  SimulatedExecutionHandler, and deterministic Phase 8 artifacts.
- A vectorized or strategy-specific duplicate path may never produce evidence that counts toward
  Gate A. No vectorized accelerator is built unless a measured throughput benchmark proves it is
  necessary; even then, it may only rank research candidates that are re-run authoritatively.
- Candidate runs execute in fresh subprocesses because the authoritative runner owns process-global
  risk state. Worker completion order may not affect selection or artifacts.
- Committed config/strategies/*.yaml files remain enabled: false. Candidate runtime configuration is
  copied into immutable generated directories and participates in run identity.
- All inputs and outputs are local, content-hashed, UTC, deterministic, and independent of path,
  hostname, wall clock, or task scheduling.
- Strategies remain Signal-only. Every simulated order continues through the Phase 7 risk gate.
- No credentials, .env access, broker mutation, paper order, live order, Gate A approval, or Phase 10
  transition occurs.

## Fast-track execution strategy

Phase 9 uses baseline-first falsification.

1. Run the five committed parameter sets across every development and outer OOS fold concurrently.
2. If a baseline already satisfies the technical eligibility policy, run only its parameter
   neighborhood and untouched holdout.
3. If a baseline clearly fails, run one-factor sensitivity and the most permissive frequency
   candidates first. A strategy that still cannot produce 100 completed OOS round trips is classified
   insufficient_evidence without an exhaustive grid.
4. Only borderline strategies receive bounded interaction search.
5. Base costs run for all candidates. Two-times costs run only for finalists. Three-times costs are
   diagnostic and run only for the selected candidate.

This order changes compute allocation, not evidence standards. Early elimination may consult only
training and inner-validation data, never an outer OOS fold or the final holdout.

## Validation configuration

`config/validation.yaml` will be the sole committed Phase 9 policy file. It will be strict, frozen,
and extra-forbid through `ValidationConfig`. It records:

- schema_version: 1
- canonical_anchor: 2021-01-04T00:00:00Z
- minimum_training_months: 24
- fold_months: 6
- final_holdout_months: 12
- minimum_oos_round_trips: 100
- minimum_oos_profit_factor: 1.2
- maximum_drawdown_pct: 10.0
- required_cost_multipliers: [1, 2]
- diagnostic_cost_multipliers: [3]
- maximum_interaction_candidates_per_strategy: 32
- worker_count: null, meaning min(5, max(1, logical_cpu_count // 2))
- every finite parameter value listed below

The final holdout is the latest twelve complete calendar months in the frozen dataset manifest. The
development interval ends immediately before it and is divided into consecutive six-month blocks.
An outer fold requires at least 24 prior months. Training expands from the canonical anchor and OOS
folds never overlap. Fold boundaries are calendar boundaries in UTC and are converted to actual
equity sessions by the existing market-calendar aggregation path.

## Parameter spaces

The committed value is always retained. One-factor candidates vary one field at a time. For an outer
fold, the two best stable values per field from inner validation form a deterministic interaction
grid capped at 32 candidates. Ties prefer lower drawdown, the value closest to the committed default,
then canonical candidate hash.

Mean reversion:

- moving_average_period: 10, 15, 20, 30, 40
- entry_threshold_sigma: 1.0, 1.25, 1.5, 1.75, 1.8, 2.0, 2.25
- stop_atr_multiple: 1.5, 2.0, 2.5, 3.0
- stop_atr_period: 10, 14, 20
- exit_target remains mean

Momentum breakout:

- breakout_period: 10, 15, 20, 30, 40, 60
- volume_multiple: 1.0, 1.25, 1.5, 1.75, 2.0
- volume_period: 10, 20, 30, 40
- atr_trail_multiple: 1.5, 2.0, 2.5, 3.0, 4.0
- atr_period: 10, 14, 20

Trend following:

- fast_ema_period: 20, 35, 50, 75
- slow_ema_period: 100, 150, 200, 250, with slow strictly greater than fast
- atr_trail_multiple: 2.0, 2.5, 3.0, 4.0
- atr_period: 10, 14, 20

Risk controls are never optimized upward. Hard-stop, no-loss-escalation, no-win-streak-scaling,
correlation, and kill-switch flags remain enabled. Risk per trade is evaluated at 0.25%, 0.5%, and
1.0% only as a robustness dimension; a lower-risk result may be recommended, but never a value above
the committed 1.0%.

## Historical-data authority

DatasetManifest is a frozen, extra-forbid Pydantic model. It records schema version, creation
boundary, source, feed or venue, adjustment, symbol, timeframe, first and last bar, row count,
content SHA-256, gap summary, and aggregation policy for every file.

Required policy:

- SPY, QQQ, GLD, and USO use split-and-dividend-adjusted historical SIP data when read-only access is
  explicitly authorized. IEX may be retained only as a named sensitivity dataset, not the primary
  Gate A dataset.
- BTC/USD records the exact Alpaca crypto venue and validates the volume-confirmation hypothesis at
  the actual one-hour strategy timeframe.
- USO begins no earlier than 2021-01-04. Its roll-drag limitation remains explicit in every verdict.
- GLD and USO preserve the production session-anchored 4-hour definition. The current exclude-partial
  behavior is authoritative. An include-partial research comparison may be reported, but cannot
  silently change production behavior or produce Gate A evidence.
- A gap, duplicate, non-UTC timestamp, wrong adjustment/feed, checksum mismatch, incomplete final
  month, or insufficient history fails before candidate execution.

Historical acquisition that needs Alpaca credentials is a genuine human boundary. Codex prepares the
exact read-only command and waits for Mark's authorization; it never reads credentials implicitly.

## Asset-aware costs

CostConfig gains commission_bps with a default exact Decimal zero, preserving all Phase 8 callers.
CompositeCostModel charges it pessimistically on executed notional in addition to half-spread,
slippage, per-order, per-unit, and minimum commission.

- Equity base: committed 1 bp half-spread, 2 bp adverse slippage, zero broker commission, plus the
  configured conservative regulatory-fee schedule.
- BTC/USD base: the same spread/slippage mechanism plus 25 bps commission per side, matching the
  lowest-volume Alpaca taker tier documented during planning.
- Cost multiplier scales spread, slippage, and commission_bps together. It never reduces a cost.
- Costs are selected per strategy run through explicit generated BacktestConfig files and are part of
  the run ID and evidence.

## Walk-forward scoring

Each candidate is replayed from the canonical anchor through the relevant fold end. Scoring uses
only complete round trips whose entry and exit are both inside the scoring interval. Equity scoring
starts from the first scoring-boundary mark and includes every position and control effect present
at that boundary; no trade or risk event is deleted to make a fold look cleaner.

Inner validation selects parameters. Outer OOS folds estimate the selection process. The final
holdout is opened once after the selected policy and cost assumptions are frozen.

The technical classification for one strategy is:

- eligible_for_gate_a_review only if aggregate outer OOS and final holdout are each positive net of
  base and two-times costs; each has defined profit factor at least 1.2; aggregate OOS has at least
  100 completed round trips; maximum drawdown is strictly below 10%; no daily-loss or drawdown
  control activation is hidden by later recovery; and the selected candidate has a non-isolated
  profitable parameter neighborhood.
- insufficient_evidence if the bounded candidate space cannot produce 100 aggregate completed OOS
  round trips or the required history is unavailable.
- park for every other failure.

The classifications are technical evidence, not Gate A decisions.

## Deterministic scheduling and cache

Fold JSONL files and candidate runtime-config directories are materialized once, hashed, and reused.
ValidationRunKey is the SHA-256 of validation policy, dataset manifest, fold, candidate config,
backtest config, cost multiplier, and authoritative engine/provenance versions.

The scheduler:

- deduplicates run keys before launch;
- uses a bounded ProcessPoolExecutor;
- invokes the existing CLI in a fresh child process;
- accepts a cached result only after manifest and every payload hash verify;
- writes one immutable receipt per run using atomic replacement;
- retries no semantic failure;
- can resume after interruption without repeating verified work;
- sorts all downstream inputs by canonical key, never completion order.

## Canonical outputs

Phase 9 emits:

- validation_protocol.json
- dataset_manifest.json
- fold_plan.json
- candidate_catalog.json
- run_receipts.jsonl
- selection_trace.jsonl
- per-strategy verdict JSON
- phase9_verification_summary.json
- phase9_codex_review.json

Large run artifacts remain under a generated output root and are referenced by digest. Cowork consumes
the tracked JSON evidence under reports/phase9/. No ad-hoc prose performance report is produced.

Per-strategy verdicts include dataset identity, fold identities, selected parameters, all OOS and
holdout metrics, costs, trade counts, risk-control events, neighborhood analysis, caveats, and the
technical classification.

## Review and completion

Implementation uses strict TDD. Backtest cost or execution changes receive focused normal and
optimized-mode tests and independent Codex High review. Phase closure requires:

- all-five synthetic accept/park/insufficient/corruption/resume/determinism proofs;
- one fresh full repository suite;
- selected optimized capital-sensitive tests;
- Ruff, Black, git diff checks, and important-only Semgrep;
- exact-candidate Codex Ultra approval;
- PROJECT.md status, roadmap, and log update;
- canonical structured evidence with no Cowork verdict yet.

The terminal state before external review is ready_for_cowork_audit. Cowork audits the exact commit
and evidence bundle. Even after approval, the automation records needs_human_gate_a and does not
enable strategies or start paper trading. Broker-confirmed equity DAY renewal and Mark's Gate A
decision remain human-required.
