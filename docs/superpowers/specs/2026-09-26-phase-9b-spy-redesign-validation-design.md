# Phase 9B: SPY redesign and development revalidation design

Date: 2026-09-26.
Exact starting branch baseline: `4168b4e965f96551ccd588b8441f0dc3358a029d`.
Design status: `design_approved_spec_pending_review`.
Workflow status: `human_required`.
Next task: `phase-9b-written-spec-review`.

## 1. Purpose, authority and current stop

Phase 9B is an approved roadmap amendment between Phase 9 and Phase 10. Its purpose is to falsify two bounded SPY mean-reversion redesign hypotheses using development data, while preserving the shared trading architecture and capital controls. It is research into whether a viable candidate exists, not evidence that an edge exists, permission to trade, or a promise of paper-trading timing or profitability.

Mark's exact in-session response was `yes`, as supplied in the current writing request. The immediately preceding design is recorded as a faithful governance summary, not a verbatim transcript, in `reports/phase9b/phase9b_design_authorization.json`. That response authorized writing this specification only. It did not authorize implementation, raw-data access, data preparation, execution, backtests, tests, network, credentials, broker activity, or a Git commit/push. This document and its detailed operational definitions await written-spec review. The numeric grids, deterministic fold construction, ranking rules and artifact contracts below are this specification's concrete operationalization of the approved scope; they are not presented as additional verbatim approvals from Mark.

The only current writes are this specification, `PROJECT.md`, `README.md`, `automation/claude/phase9-state.json`, and the authorization JSON. After this writing/self-review milestone, stop at `human_required`. The remaining authorized governance sequence is written-spec review followed by implementation-plan approval. A subsequent plan must explicitly define its allowed paths, synthetic gates and any development-data execution authority before those activities start. Standing implementation delegation does not bypass this explicit stop.

Phase 9 and A-5 engineering/audit remain complete. A-5 is CLOSED / MET / NOT_WAIVED. Task 8 remains exactly EXECUTED, EVIDENCE PRESERVED, RESULT INSUFFICIENT FOR GATE A: **30 scored round trips vs 100 minimum**, unchanged and unimproved. None of the new episode definitions reinterprets those historical records. Original seals, receipts, terminal records, incidents, rejections and audits remain immutable. Option E is exhausted.

## 2. Scope, non-goals and frozen contracts

| Instrument | Phase 9B disposition |
|---|---|
| SPY | Only redesign target; long-only mean reversion on existing 15-minute regular-session bars |
| QQQ | Frozen; possible later replication requires separate scope authority; no Phase 9B QQQ data or trials |
| GLD | Parked; no redesign, data or trials |
| BTC/USD | Parked; no redesign, data or trials |
| USO | Unchanged and disabled as a configuration/control invariant; no USO market-data performance trials |

All deployed strategy YAML remains disabled. Future approved offline research must use an explicit, sealed local research configuration to instantiate SPY through the existing strategy registry; it must not toggle production enablement. A disabled production configuration cannot be silently overridden by a runtime fallback. The current writing task creates no research configuration.

Frozen contracts are the event-driven shared engine, `Strategy.on_bar()` -> `Signal`, mandatory `RiskManager` admission for every order, `BrokerInterface` as the only broker boundary, startup reconciliation, deterministic client order IDs, protective order lifecycle, sizing, position ownership, partial-fill handling, UTC timestamps, regular-session calendar/bar eligibility and execution timing. Strategy state must remain market-derived and must not inspect portfolio positions, order acceptances, fills or broker state. Simulated execution uses the existing local backtest feed/execution handler and never connects to a broker. There is no alternate vectorized execution path.

Risk ceilings and their baseline policy hashes remain frozen: no more than 1% equity risk per trade, 25% per-position notional, 100% gross exposure, 1.5% combined SPY/QQQ open risk, the existing -3% daily-loss flatten/halt, 10% drawdown circuit breaker, hard protection on every position, existing correlation rule and kill switch. The exact baseline policy and rounding remain authoritative; these values are ceilings, never permission to raise a lower configured limit. Never increase risk after losses or winning streaks. The validation requirement of drawdown strictly below 10% is an acceptance threshold, not a change to circuit-breaker activation semantics. Protective stop distances and ATR sizing are not candidate parameters.

Non-goals include leverage, shorting, new instruments, new bar/session definitions, risk-policy or sizing tuning, protective lifecycle fixes, live/paper operation, broker or account interaction, network acquisition, credentials, news inputs, optimizing activity counters, redesigning multiple strategies, searching additional hypothesis families, or combining H1 and H2 in this amendment. A frozen-contract defect is a blocking finding, not implicit scope to repair the engine.

## 3. Data boundary, provenance and physical isolation

All date ranges are half-open and denote UTC instants at `00:00:00Z` on the specified dates. Existing exchange-calendar rules determine eligible regular-session bars inside those bounds; calendar-day partitioning does not create bars on holidays.

| Partition | Exact interval | Rule |
|---|---|---|
| Development | `[2021-01-04, 2025-08-01)` | Existing local SPY data only, after separate execution authority; contains training, warm-up, inner validation and outer development scoring |
| Permanently forbidden consumed holdout | `[2025-08-01, 2026-08-01)` | Never use for training, warm-up, scoring, state reconstruction, calibration, debugging, derived features, or alternate-provider substitution |
| Reserved future confirmation | `[2026-08-01, infinity)` | Untouched; no Phase 9B access, preparation, inspection or execution |
| Earlier data | Before `2021-01-04` | Outside this amendment, including warm-up |

The prohibition follows the economic observations and any state, features, fitted values or caches derived from them, regardless of provider, format, symbol alias, path, dataset ID, adjustment policy or engine identity. Renaming a dataset or fetching the same forbidden observations from another source cannot restore eligibility. No Phase 9B process may open raw historical holdout artifacts to reconstruct counters. Governance may cite the unchanged historical outcome and its existing metadata only.

Before later development execution, require a physically isolated, immutable local input root containing only permitted SPY development files, and a separate writable output/cache root. Resolve canonical absolute paths, reject URLs, UNC/network locations, symbolic links/reparse-point escapes and path traversal, and enforce an exact file allowlist. No parent-directory discovery, broad globbing, automatic provider fallback, inherited cache search or shared journal reuse is allowed. Broker, credential, network and forbidden/reserved data surfaces must be inaccessible to the research worker. If this cannot be enforced, classify `BLOCKED_DATA_ISOLATION` and stop.

Filtering dates after loading a mixed-range file is insufficient. A file containing any forbidden/reserved observations cannot be opened by Phase 9B even to split it. An existing demonstrably development-only export, with independently available provenance, is required. If local packaging cannot prove isolation without opening mixed data, stop for an authorized data-custody decision; do not create an unauthorized extraction job. This task neither locates nor inspects those files.

The sealed dataset manifest must bind each relative path, raw byte length, SHA-256, row count, SPY symbol, bar size, timestamp convention, exact first/last permitted timestamp, source/provider identity, local acquisition/export provenance, corporate-action/price-adjustment convention, calendar identity and version, validation results, and the development-only export's custody attestation. Price adjustments, corrections or features depending on forbidden/reserved observations are ineligible. Unknown adjustment lineage is a provenance failure; do not infer eligibility from a timestamp filter. No network is authorized to repair missing provenance.

Validate only allowlisted development input after authority exists: unique monotonic bar identities, valid OHLC/volume, finite positive prices, eligible sessions, no partial-bar inclusion, and timestamp bounds. Existing calendar closures are expected; unexpected missing eligible bars, conflicting duplicates or unverifiable adjustments fail closed. Do not silently fill, interpolate, resample differently, drop difficult periods or substitute providers. Seal the exact data, transform policy and discrepancy ledger before trials; later changes invalidate dependent evidence.

## 4. Architecture and responsibility decomposition

| Unit | Contract and dependencies |
|---|---|
| Governance/preflight | Validate authority, frozen baseline, exact paths and hashes before opening any input; output a typed eligibility decision |
| Dataset custody adapter | Read only the sealed local allowlist; supply existing `Bar`/DataFeed contracts; no acquisition or broker dependencies |
| Candidate registry and trial ledger | Enumerate H1, H2 and the baseline before data use; bind exact parameter tuples and reasons; never create candidates from results |
| SPY signal implementation | Implement one selected hypothesis at a time as a `Strategy`; emit `Signal` only; preserve frozen downstream behavior |
| Nested fold coordinator | Construct chronological intervals, initialize isolated runs, select candidates from inner results, seal selections, then execute outer tests |
| Existing shared engine | Process signals, risk, orders, protective lifecycle and fills with frozen semantics |
| Evidence reducers | Read deterministic local outputs; produce episode accounting, separate FIFO metrics, A-5 diagnostics and eligibility reasons without changing execution |
| Review boundary | Codex independently reviews capital safety and exact-candidate evidence; Cowork adjudicates milestone evidence and execution requests within its authority |

These are logical units, not permission to create a second architecture or prescribe unreviewed source paths. The later implementation plan must map them onto existing owners, with disjoint allowed-path packets. Claude Sonnet High owns implementation, test authoring, remediation and first-pass self-review. Codex owns orchestration, independent review, deterministic gates and later authorized integration. Operations/report interpretation belong in Cowork; implementation emits structured JSON evidence. Provider quota is Claude's sole usage stop, not a local trial budget. The scientific candidate/trial cap in section 6 limits hypothesis search, not provider turns.

## 5. Independent bounded hypotheses

### 5.1 B0: unchanged SPY reference

B0 is the exact baseline SPY mean-reversion behavior and parameters at the starting commit, including the documented prior-bar rolling mean/population standard deviation, 20-bar window, 1.5 sigma lower-band entry and mean-touch exit. The later plan must verify the actual committed config/implementation against this contract before data access; a mismatch blocks the seal and requires written-spec correction, not silent normalization. Other SPY settings, starting capital, risk policy and cost primitives are inherited exactly from the sealed baseline and are not optimized. B0 is a comparison/control, not a third redesign family or substitute if both hypotheses fail.

### 5.2 H1: signal-episode rearming and lifetime

Question: does a finite, market-derived signal lifetime plus explicit rearming avoid indefinite suppression after an entry signal, without consulting whether that signal filled?

Keep B0's prior-bar 20-period raw-price mean, population standard deviation, entry threshold 1.5 and mean-touch exit. Change only the market-derived signal episode state machine. Candidate lifetime `L` is one of `{8, 16, 32}` eligible SPY bars; consecutive neutral bars `R` is one of `{1, 2, 3}`. Their Cartesian product is exactly nine H1 candidates. Stable IDs use `H1-L{L:03d}-R{R}`, for example `H1-L008-R1`.

States are ARMED, ACTIVE and WAIT_NEUTRAL. Start ARMED after indicator warm-up at the score boundary. In ARMED, emit ENTER_LONG when `close <= prior_mean - 1.5 * prior_population_std` using B0's valid nonnegative dispersion, including zero; move to ACTIVE and set age zero. In ACTIVE, increment age once per subsequent eligible bar; emit one EXIT_LONG when `close >= prior_mean` or age reaches L, recording `mean_touch`, `lifetime`, or `both`, then move to WAIT_NEUTRAL. The entry bar is not age one. An exit signal remains a recommendation; it never cancels hard protection or places an order directly.

In WAIT_NEUTRAL, beginning on the bar after the exit signal, a neutral bar is exactly `close > prior_mean - 1.5 * prior_population_std` with valid nonnegative dispersion. Count consecutive neutral bars; a non-neutral eligible bar resets the counter. On the Rth neutral bar become ARMED but emit no entry on that bar; the earliest new entry is on the next eligible bar. Invalid/partial/out-of-session bars follow frozen gating and never advance age or counters. Indicator updates occur after decisions. Rejected, unfilled and partially filled signals do not feed back into any state transition. There is at most one signal per eligible bar. Any existing position is still governed exclusively by the frozen portfolio/risk/execution owners.

### 5.3 H2: causal detrended volatility-normalized displacement

Question: does displacement from a causal local linear trend, scaled by its residual volatility, distinguish mean-reversion opportunities better than displacement from a raw rolling mean?

Keep B0's market-derived episode latch and exit ownership unchanged; do not use H1 lifetime or rearming. Window N is one of `{20, 40, 80}` eligible bars and entry threshold K is one of `{1.0, 1.5, 2.0}`. Their Cartesian product is exactly nine H2 candidates. Stable IDs use `H2-N{N:03d}-K{100*K:03d}`, where the threshold code is the exact integer 100, 150 or 200; for example `H2-N020-K150`.

At eligible bar t, use only the previous N eligible positive closes. Set `y_i = ln(close_i)` and `x_i = i` for `i = 0..N-1` in chronological order. Fit ordinary least squares with intercept: `b = sum((x_i-x_mean)*(y_i-y_mean)) / sum((x_i-x_mean)^2)` and `a = y_mean - b*x_mean`. Predict the current log-price center `m_t = a + b*N`. Residual volatility is `s_t = sqrt(sum((y_i-a-b*x_i)^2)/N)`; this is population residual dispersion, not a fitted current-bar residual or an ATR sizing input. Define `z_t = (ln(close_t)-m_t)/s_t` only if `s_t > 0` and all quantities are finite.

When inactive and z is defined, emit ENTER_LONG iff `z_t <= -K`. When active and the finite trend center exists, emit EXIT_LONG iff `ln(close_t) >= m_t`, independently of whether residual dispersion is zero. Zero dispersion suppresses new entries and is counted diagnostically; it does not invent an epsilon, reuse an old z, or suppress a valid trend-center exit. Fewer than N prior eligible closes means not ready. Nonfinite calculations or nonpositive input prices invalidate the run. Append the current close only after decisions. No centered windows, backward smoothing, full-sample detrending, future normalization, tuning the residual definition or fitting on outer-score data is permitted. Fixed N/K define an online indicator, not permission to retune from observed performance.

No H1/H2 combination trial exists in this specification. Even if both independently pass, a combination requires a new written amendment and fresh assessment of selection bias; it is not an automatic next task.

## 6. Candidate cap, neighbors, trial ledger and comparisons

Before any development-data access, register exactly 19 unique definitions: B0, nine H1 and nine H2. No adaptive/random search, threshold refinement, extra windows, alternative detrending formulas, asset substitutions, risk variants, changed costs or added candidate after results. Each failed/rejected/aborted attempt remains in an append-only trial ledger. Scientific failures consume their candidate slot; no replacement candidate is created. A correction to a material strategy/formula/selection rule after outer disclosure cannot reuse that outer evidence as untouched validation and requires human review.

The ledger records candidate/family ID, canonical parameters and units, specification/plan/config/code hashes, dataset identity, fold and role, cost scenario, run ID, attempt ID, parent retry ID, creation reason, selection visibility, result/classification, failure reason, artifact hashes and disposition. It records all candidates, including those never selected. Start/finish wall-clock timestamps are audit metadata outside deterministic run identity. The baseline, neighbors and 3x stress cases have explicit roles and cannot contribute extra primary sample counts.

A neighbor differs by exactly one adjacent step in one candidate coordinate with the other unchanged. Thus an interior point has four neighbors, an edge point three, and a corner two. No wraparound, diagonal or invented off-grid neighbor is used. Require every available immediate neighbor to be profitable under the rules in section 8; a missing or invalid required neighbor is a rejection, not a smaller neighborhood.

There are five outer folds and exactly three inner validation folds per outer fold. Every one of the 19 definitions can occupy at most one semantic trial per inner fold and cost scenario. The inner ceiling is `19 * 5 * 3 * 3 = 855` slots. Outer execution evaluates B0 plus each family's inner-selected candidate and its at most four neighbors, at three costs: at most `(1 + 5 + 5) * 5 * 3 = 165` slots. The total ceiling is **1,020 semantic development trials**. Identical retried computation is the same slot with a distinct attempt record, never an extra observation. Successful slots cannot be rerun to choose a better outcome. Skipped slots remain skipped; the cap is not a quota to fill.

Multiple-comparison control is procedural: fixed two-family search, immutable grids and folds, inner-only selection, deterministic ranking/ties, predeclared neighbor tests, full losing-trial disclosure, and no choosing between families using outer profit. Inner 3x results are diagnostic only and invisible to selection. Outer results are quarantined until all five folds' selections for both families are sealed. Later training prefixes may chronologically include an earlier outer period, as normal walk-forward history; no human or optimizer may use that period's outer performance report to change the protocol. Training reuse is disclosed and is not five independent experiments.

Report H1 and H2 separately. No p-values, significance claims or statistical error guarantees are implied by the procedural controls. No hypothesis becomes profitable by pooling instruments, costs, candidates, partial fills, overlapping folds, baselines, neighbors or historical Task 8 records. Development history may already be familiar; these outer folds are nested development revalidation, not a newly untouched holdout. Both passing remains two exploratory development findings, not permission to pick the best observed outer return or to combine them.

## 7. Chronological nested protocol and state initialization

Every outer training prefix begins `2021-01-04`. Its exclusive end is that fold's score start. Outer score intervals are disjoint:

| Fold | Training prefix, half-open | Outer scoring, half-open |
|---|---|---|
| O1 | `[2021-01-04, 2023-02-01)` | `[2023-02-01, 2023-08-01)` |
| O2 | `[2021-01-04, 2023-08-01)` | `[2023-08-01, 2024-02-01)` |
| O3 | `[2021-01-04, 2024-02-01)` | `[2024-02-01, 2024-08-01)` |
| O4 | `[2021-01-04, 2024-08-01)` | `[2024-08-01, 2025-02-01)` |
| O5 | `[2021-01-04, 2025-02-01)` | `[2025-02-01, 2025-08-01)` |

For an outer training prefix `[D,S)`, let T be its integer UTC calendar-day length. Define `q_j = D + floor(j*T/4)` days for j=0,1,2,3,4. Inner fold I1 trains `[D,q_1)` and validates `[q_1,q_2)`; I2 trains `[D,q_2)` and validates `[q_2,q_3)`; I3 trains `[D,q_3)` and validates `[q_3,q_4)`. Here q_0=D and q_4=S. The resulting sealed boundaries are:

| Outer fold | q0 | q1 | q2 | q3 | q4 |
|---|---|---|---|---|---|
| O1 | `2021-01-04` | `2021-07-12` | `2022-01-18` | `2022-07-26` | `2023-02-01` |
| O2 | `2021-01-04` | `2021-08-26` | `2022-04-18` | `2022-12-09` | `2023-08-01` |
| O3 | `2021-01-04` | `2021-10-11` | `2022-07-19` | `2023-04-26` | `2024-02-01` |
| O4 | `2021-01-04` | `2021-11-26` | `2022-10-18` | `2023-09-09` | `2024-08-01` |
| O5 | `2021-01-04` | `2022-01-11` | `2023-01-18` | `2024-01-25` | `2025-02-01` |

Do not shift boundaries to obtain trades, more favorable performance or equal bar counts. Training intervals contain indicator warm-up and eligible causal history, not scored episodes.

For each family and outer fold, run its nine candidates and required neighbors on the three inner validation windows. A candidate is inner-admissible only when each inner fold at both 1x and 2x has at least one completed episode, positive episode net, PF >=1.2, positive net equity change, and maximum drawdown <10%, with each immediate neighbor positive in episode net and net equity change at both costs in all three inner folds. All integrity/gating requirements also apply. The one-episode inner floor only makes the selection statistic defined; it never satisfies the outer 20/100 requirement.

Select among inner-admissible candidates by the greatest minimum 2x PF across the three inner folds, then the greatest minimum 2x episode net return divided by the fixed starting equity, then the lowest maximum 2x drawdown, then lexicographically smallest stable candidate ID. Do not use A-5 counters, episode counts above the eligibility floor, 1x return, 3x results or outer results as ranking/tie-break objectives. No inner-admissible candidate means `REJECT_INNER_SELECTION` for that family; retain all evidence, do not substitute B0, and do not rescue the family with outer performance. The other already registered family can finish its bounded protocol independently.

Seal all selections, neighbor IDs and inner evidence for all five folds before any outer-score execution or disclosure. Each selected tuple is fixed for its whole outer fold. Different tuples across folds represent one predeclared selection procedure, not multiple candidate samples. Report each fold's tuple and episodes separately, and form a strategy-level count only by the disjoint chronological union of that procedure's five selected-fold episode sets. Never sum two candidate runs within a fold. Do not make a fixed-parameter performance claim from this adaptive-procedure total or pick a final production tuple from outer results.

Each run starts from the same sealed baseline cash/equity, flat positions, an empty local simulated order journal and fresh risk/control state. Rebuild indicators and needed market-derived risk inputs by causal replay of that fold's permitted training prefix only. During warm-up, orders and signal emissions are disabled and portfolio/episode state is not advanced. At the first eligible score bar, set the signal state to baseline inactive (H1 ARMED), with only valid indicator buffers retained. No warm-up positions, fills, account P&L, counters or signal latch cross into scoring. Reset this way for every candidate, neighbor, cost and fold. Record warm-up bars and readiness separately; insufficient warm-up is `REJECT_WARMUP`, not a shorter lookback.

Inside scoring, online indicator updates from already observed score bars are causal and permitted; selection/refitting based on score performance is not. Signals retain frozen execution latency, risk admission and fill timing. Trades may cross regular-session boundaries under existing rules but cannot cross scoring-fold boundaries for sample credit. At exclusive score end, snapshot and mark open positions at the last valid in-range mark, include unrealized P&L in equity drawdown/net equity change, preserve protection status and classify incomplete episodes. Do not force-liquidate, synthesize a final fill or read the next fold to complete a trade. The next fold starts fresh. Censoring and its P&L are visible, never silently discarded.

### Future post-gap initialization is a separate protocol

Phase 9B cannot bridge the consumed year by replaying `[2025-08-01, 2026-08-01)`, inheriting state derived from it, or sourcing it from another provider. It also cannot access any data >=2026-08-01 now. A future confirmation protocol must separately define a fresh, explicitly permitted warm-up interval drawn from genuinely untouched data, a later nonoverlapping score interval, minimum warm-up adequacy, and rebuilding/reset rules for indicators, signal state, simulated portfolio, risk state and journals. That warm-up allocation must be sealed before access and ceases to be scoring holdout once used. Carrying stale 2025 state forward across the forbidden gap is not a substitute. If adequate permitted warm-up cannot be obtained without the forbidden year, confirmation is blocked. This requirement grants no future data access, date selection, seal or execution authority.

## 8. Episodes, FIFO records, costs and acceptance thresholds

A **signal episode** is the market-derived latch interval from an ENTER_LONG recommendation through its strategy EXIT_LONG recommendation. It can exist with no admission or fill and is never a completed trading sample.

A **completed entry-to-flat episode** is identified by strategy, SPY, run/fold/cost identity and the existing attributable position lifecycle: the first positive entry fill changes that strategy's position from zero to positive, and the final exit/protective fill returns it exactly to zero. Include every associated partial entry/exit fill and cost once. Additional fills while nonflat remain part of that one episode. Entry and final flattening must both occur within the same scoring interval. Rejected/unfilled entries count zero; signal exits without positions count zero; warm-up, cross-boundary and open-at-end lifecycles count zero completed episodes. A flat-to-positive transition after a confirmed flattening starts a new episode. Unattributable or inconsistent quantities invalidate accounting; do not guess allocations or net different owners.

Existing **completed FIFO round-trip records** remain a separate, unchanged output with the existing scorer's exact lot-matching and completion rules. One episode can yield several FIFO records because of partial fills. Retain the existing FIFO net, PF, counts and scoring flags; add explicit episode-to-fill/FIFO mapping and reconciliation, not a renamed count. If baseline records cannot be mapped/reconciled, reject integrity rather than replace the scorer. Episode P&L includes all attributable realized proceeds minus entry cost and execution costs. Account-level equity additionally includes open-position marks and any residual fees; disclose the bridge between episode totals, FIFO totals and equity change.

PF for episode eligibility is `sum(positive completed-episode net) / abs(sum(negative completed-episode net))`. Zero-net episodes count as completed samples but enter neither PF sum. With zero losses and positive gains, encode PF as a tagged `positive_infinity` result with numeric value null; comparisons treat it as greater than finite PF and ranking ties proceed to the next rule. Zero gains and zero losses gives `undefined` and fails eligibility. Zero gains with losses gives zero. Never serialize JSON NaN/Infinity or silently divide by zero. Existing FIFO PF retains its original meaning and is labeled separately.

The base pessimistic commission, spread and slippage models are frozen from the baseline; the later seal must bind their exact primitives, units, rounding, minimum fees, execution configuration and hashes. Scenarios multiply each nonzero monetary cost component by 1, 2 or 3 using that existing cost model. A zero primitive stays zero and is disclosed; no free-cost replacement, retuning of the model or changing liquidity/fill assumptions is allowed. If the existing engine cannot represent these scenarios without a frozen-contract change, stop for architecture adjudication. Each scenario is an independent full engine run because costs can change equity, sizing, admission and fills; never merely subtract extra costs from a shared trade list.

For each hypothesis's predeclared selected procedure, **both 1x and 2x independently must satisfy all of the following**:

- At least **100 completed entry-to-flat episodes per strategy** across its five disjoint selected outer folds, and at least **20 per fold**. Counts at 1x cannot cure a 2x shortage. Do not combine H1 and H2 counts.
- Positive completed-episode net and positive net equity change in **each** outer fold and in the five-fold summary. PF **>=1.2** in each outer fold and in the summary computed from the disjoint episode P&Ls. Existing FIFO metrics must be preserved and reported separately, never substituted for the episode criteria.
- Maximum marked-to-market equity drawdown **<10%** in each outer fold and in a chronological chain of normalized fold equity returns. The chain starts at index 1, preserves each fold's returns including censored-position marks, and joins the next fold at the prior terminal index; it is a reporting index, not continuous traded capital or state. Equality at 10% rejects; PF equality at 1.2 passes; net equality at zero rejects; counts equal to 100/20 pass.
- Every immediate neighbor of that fold's inner-selected tuple has strictly positive completed-episode net and net equity change on that same outer interval at 1x and 2x, with at least one completed episode and valid artifacts. Neighbor counts cannot cure the selected candidate's shortage. Neighbor evidence tests robustness and can reject support; it cannot change the selection.
- Risk-control evaluations, rejections, protective activations/fills and halt/flatten transitions are visible with reason codes, relevant timestamps and zero-valued categories explicitly present. Naturally absent activations do not justify changing parameters to trigger them; mandatory synthetic gate cases separately demonstrate activation of every frozen control. Visibility and exercised synthetic coverage are required, not a fabricated minimum of market-period risk violations.

3x is diagnostic only: preserve losses, PF, drawdown, counts and risk behavior without making its profit a pass requirement, objective or selection tie-break. A 3x safety/integrity failure still blocks trustworthy evidence; economic failure alone does not reject otherwise qualifying 1x/2x results. No cost pooling is permitted anywhere.

## 9. A-5 diagnostics and exact classifications

A-5 remains satisfied, not reopened. Preserve distinct emitted-signal, admitted-entry, fill-event, open-at-end-position and scored completed-FIFO-round-trip counters, stratified by strategy, family, candidate, fold, cost and warm-up/score role. Add completed-entry-to-flat episode and censored-episode counts under distinct names. Preserve threshold, not-ready, rejected, never-filled, partial-fill, episode-expiry and rearm diagnostics so a count discrepancy can be traced to event IDs. Maintain A-5's historical exact synthetic SPY 1.5 / QQQ 1.8 threshold coverage, warm-up and score-boundary coverage without using QQQ data or changing QQQ behavior.

All A-5 counters are diagnostic only, never optimization objectives, bonuses, tie-breaks or evidence of profitability. The expressly approved 20/100 completed-episode floors are binary eligibility gates, not objectives to maximize activity. No reconstruction of A-5 counters over consumed holdout evidence is authorized.

Every result has exactly one primary classification, all applicable reason codes, and separate `engineering_valid`, `development_eligible`, `gate_a_eligible` and `execution_authorized` booleans. In Phase 9B `gate_a_eligible` and trading `execution_authorized` are always false. Evaluate classes in the priority order below; within a class retain all failures sorted by code/fold/cost/candidate. Lower-priority metric failures remain visible and do not mask integrity failures.

| Priority | Primary classification | Exact meaning and action |
|---|---|---|
| 1 | `BLOCKED_AUTHORITY` | Missing spec/plan/data authority, protected action, path scope violation or unapproved protocol change; stop all affected work |
| 2 | `INVALID_CONTAMINATION` | Forbidden/reserved/outer-selection leakage or derived-state contamination; quarantine dependent evidence, stop and escalate |
| 3 | `BLOCKED_DATA_ISOLATION` | Cannot enforce physical/path isolation; no input open |
| 4 | `INVALID_PROVENANCE` | Missing/changed hashes, mixed-range source, unknown adjustments, failed custody or malformed data; no score interpretation |
| 5 | `INVALID_ENGINE_OR_EVIDENCE` | Frozen-contract drift, failed required synthetic gate, accounting mismatch, hash/cache collision, nonfinite computation, malformed JSON, nondeterminism or missing required artifacts; no eligibility claim |
| 6 | `INCOMPLETE_EXECUTION` | Operational interruption without a scientific result; preserve attempts and permit only an identical authorized resume |
| 7 | `REJECT_WARMUP` | Insufficient permitted causal history; no boundary/window substitution |
| 8 | `REJECT_INNER_SELECTION` | No inner-admissible candidate for any one of five folds; that family cannot qualify |
| 9 | `REJECT_SAMPLE_SIZE` | Any selected 1x/2x outer fold below 20 or its separate five-fold total below 100 |
| 10 | `REJECT_ECONOMICS` | Any required selected 1x/2x fold or summary has episode net <=0, equity change <=0 or PF <1.2/undefined |
| 11 | `REJECT_DRAWDOWN` | Any required fold or normalized return-chain drawdown >=10% |
| 12 | `REJECT_NEIGHBOR_STABILITY` | Any required neighbor invalid/missing, without a completed episode, or nonpositive in net/equity at 1x/2x; integrity failures also retain their higher-priority class |
| 13 | `REJECT_RISK_VISIBILITY` | Missing evaluation/activation categories or traceability; failed synthetic safety behavior is priority 5 |
| 14 | `DEVELOPMENT_SUPPORTED_PENDING_REVIEW` | Both costs meet every criterion for one independently assessed family; candidate/procedure may be reviewed for a future protocol, never called holdout-validated |

After valid evidence and independent review, both H1 and H2 rejected means `SPY_PARKED_BOUNDED_HYPOTHESES_FAILED`. If only one passes, retain the failure of the other and review only the independently supported family; do not broaden it. If both pass, retain two separate findings and stop for the next written protocol decision. Blocked/invalid/incomplete is not economic rejection or success: repair only within explicitly authorized scope, retaining prior evidence. No automatic Phase 10 transition, QQQ replication, alternative instrument, third hypothesis, combined model or expanded search occurs in any outcome.

## 10. Deterministic artifacts, identities and caches

Use a new explicit namespace `phase9b-spy-redesign-v1` for research artifacts and semantic run identities, with canonical schema version 1 within that namespace. Do not overwrite or reinterpret Phase 9 artifact/run-ID schema 4/4 or predecessor 3/3. Baseline A-5 engine identity remains `3f6dd377780a7874820aabe21421d35250e6e964059143fa9e306264404d54bb`; any later signal implementation gets its own exact code/engine closure identity, while frozen shared-engine/policy hashes must match the reviewed seal.

The future sealed evidence set contains structured objects for authority, protocol, dataset manifest, full candidate registry, trial ledger, fold definitions, inner selections, environment/code/config closure, run receipts, signals/orders/fills, episodes, unchanged FIFO records, A-5 counters, risk events, score/equity metrics, neighbor results, classifications, integrity/reproduction checks and independent reviews. The implementation plan must name their exact output paths before execution; wildcard permission to write `reports/` is forbidden. This is a fixed artifact contract, not permission to create those files in the present five-path task.

Canonical identity payloads use UTF-8 without BOM, sorted object keys, deterministic array ordering, fixed UTC formatting, explicit units and canonical finite decimal strings for money/thresholds. Reject duplicate keys recursively and nonstandard NaN/Infinity constants on every parse. Typed PF nulls require an explicit tag, never an unexplained missing number. Hash input bytes with SHA-256 and record byte lengths. Numerical reproducibility binds the Python/dependency/platform fingerprint, calendar and floating-point implementation; numerical variation is not excused as a better result.

A semantic run ID hashes the namespace/schema, approved specification and plan identities, candidate definition, entire reviewed code closure, frozen engine/risk/config/cost hashes, dataset/transform/calendar manifest, exact training/warm-up/score boundaries, fold role and ID, scenario, initial-state/reset policy, scoring/episode definitions, deterministic seed and environment identity. Record `seed=0`; algorithms here contain no stochastic search. Retry/attempt IDs and wall-clock times are separate, never alter the semantic experiment. Every output receipt binds its run ID, input identity and all output hashes/bytes.

Caches are restricted to the isolated development namespace and exact key above. Unknown/missing keys, different scenarios, hypotheses, parameters, roles, folds, state, datasets, schemas, code or environment cannot share cache entries. No historic holdout cache is consulted. Verify content hashes before any hit; collision or changed bytes invalidate the run. Atomically finalize a complete receipt only after all outputs validate; partial output is never successful evidence. Resume only from an exact verified deterministic checkpoint, otherwise replay the same authorized semantic slot and preserve the abandoned attempt. Never fabricate a retroactive success marker.

Canonical source identity uses committed Git blob bytes for a later approved candidate; separately report checkout hashes/bytes and accept newline-only differences only when proven. For this uncommitted writing task, identities are exact checkout-byte SHA-256 and lengths. The starting commit is a baseline, not a containing commit of this specification. Do not invent a future commit or bind an artifact to its own future containing commit. No file embeds its own SHA-256; authorization may bind the other four files, and the final response reports the authorization file's digest.

## 11. Failure handling and CW-A5-F1 evidence ownership

Failures are fail-closed and structured. Preserve immutable attempts, failures and partial receipts. Data/provenance/authority breaches stop before economic interpretation. An infrastructure retry uses the same candidate, data, window, cost and semantic run ID; it cannot expand the ledger. Deterministic code defects require a new code identity and independent review; any already exposed outer results are declared used, and a changed research rule cannot be marketed as an untouched retest. Insufficient count, poor economics or unstable neighbors never trigger automatic loosening. A provider quota pause preserves the Claude session and implementation state; it is not a research-result retry or expansion of scope.

CW-A5-F1 is mandatory before any exact-candidate audit or future holdout execution adjudication. This design selects **serialized evidence assembly and auditing in the audit worktree**. One declared writer owns evidence assembly; finish and hash the complete allowlisted evidence set, release the writer, then run the audit read-only against that frozen set. No overlapping writer or background report generator is permitted. Acquire an exclusive run/audit ownership lock; failure to acquire or an unexpected path/hash change invalidates the audit and stops it. A later implementation plan may use isolated worktrees for genuinely disjoint Claude tasks, but integration into the audited candidate and evidence sealing remain serialized.

Predeclare each exact audit output path separately from candidate inputs and gate audit writes. Do not widen a preflight allowlist to tolerate unexpected paths, exempt categories/time windows, or reuse the prior human reconciliation waiver. A new concurrency reconciliation would require its own explicit authority and exact path/hash/byte bindings. Record the existing four untracked files as pre-existing out-of-scope worktree entries for this writing task; never edit or include them as new authority.

When relying on A-5 closure, cite the inseparable pair `reports/phase9/a5_observability_gate_audit.json` (original FAIL; SHA-256 `5f8305d923e046ab32301d3fddac3f99d234c3a2515356f08ae0121d15c25025`) and `reports/phase9/a5_observability_gate_audit_correction.json` (PASS_AFTER_CONCURRENT_EVIDENCE_RECONCILIATION; SHA-256 `5c96ed7e12007fe7ffea808a61710a50f5cdd52b130d0feec87894f87f40d713`). The correction did not rerun gates or erase the FAIL. Cowork's historical acceptance relied on bound evidence; Cowork did not run pytest, Ruff, Black or production code. Do not turn historical test acceptance into a fresh test claim. The 30/100 result accompanies every future request relying on the adjudication.

## 12. Later tests/gates and review boundaries

No tests or backtests are run in this writing task. The following are acceptance requirements for a separately approved implementation plan, not executable authority:

| Gate | Required proof before development execution/support |
|---|---|
| Authority and isolation | Exact baseline/plan/paths; denied forbidden/reserved/mixed/aliased/network inputs before opening; no credentials/broker import or access; fail-closed missing provenance |
| H1 synthetic behavior | Lifetime boundaries L-1/L, R-1/R, next-bar-only reentry, mean/lifetime tie, zero dispersion, missing/ineligible bars, rejected/unfilled/partial-fill independence, one signal per bar |
| H2 synthetic mathematics | Hand-computable trend/residual fixtures, prior-only N/N+1 readiness, threshold equality, trend-center exit with zero dispersion, invalid prices/nonfinite rejection, unchanged historical outputs when future bars are appended |
| Nested causality | Exact date/floor formulas, disjoint outer scores, inner-only ranking, deterministic ties, no outer reads before all selections seal, no candidate growth, warm-up order suppression and resets |
| Episode/FIFO accounting | Partial entries/exits, stop exits, multiple FIFO records in one episode, reject/no-fill zero samples, open/cross-boundary censoring, fill-cost conservation and separate episode/FIFO totals |
| Acceptance | Exact 19/20 and 99/100 counts; zero/positive net; PF below/equal 1.2; drawdown below/equal 10%; independent costs; missing/negative neighbors; all classification priorities and undefined/infinite PF serialization |
| Frozen safety/A-5 | Existing shared-engine/protective/risk regression gates, visible every control with synthetic activations, A-5 exact 1.5/1.8 and warm-up/score boundary coverage, disabled instruments and no risk/size escalation |
| Evidence/cache | Strict JSON/duplicate rejection, hash/byte binding, atomic receipt, interrupted retry, mismatched cache rejection, reproducibility and CW-A5-F1 serialization tripwire |
| Candidate review | Focused normal and optimized Python gates, scoped Ruff/Black, exact path diff, full required integration gates at milestone; report skips honestly; independent Codex exact-candidate capital/safety review |

Claude performs implementation and self-review in separately hash-bound packets; disjoint work may be parallel only without shared files/state/evidence writers. Codex Extra High handles independent candidate review; Codex Ultra handles architecture/capital-safety disputes and Gate A/B. Cowork milestone handoffs remain a human boundary. At a completed reviewed implementation/evidence milestone, stop at `ready_for_cowork_audit` for the required exact-candidate Cowork adjudication; no audit approval is presumed here. Cowork must state whether it executed checks or accepted bound independent evidence.

Written-spec approval is followed by an implementation plan and Mark's approval of that plan. Development execution additionally requires that plan's explicit local-data authority, isolation seal, passing synthetic gates and independent candidate review. Successful development evidence proceeds to reviewed milestone disposition only. Future holdout requires a **separate seal, fresh explicit Mark authorization, separate Cowork execution adjudication and genuinely untouched data**, including the post-gap protocol in section 7. Passing Phase 9B is neither Gate A nor permission to access reserved data. Gate A remains blocked; Gate B, paper/live, Phase 10 entry and production enablement remain unauthorized. Live always needs explicit Mark confirmation in that session.

## 13. Milestone acceptance and requirement traceability

| Milestone | Acceptance and terminal boundary |
|---|---|
| M0: written design | Exactly the five authorized files; PROJECT milestone 98/history preserved; Phase 9B before Phase 10; README says no implementation; strict JSON; baseline/authorization faithfully recorded; self-review complete; `human_required`, next `phase-9b-written-spec-review` |
| M1: written-spec review | Mark accepts this concrete specification or requests edits; no implementation implied; next is implementation-plan approval |
| M2: plan approval | Exact owners/paths, frozen code/config/data contracts, synthetic gate commands, trial ledger/output paths and explicit execution permissions reviewed and approved by Mark |
| M3: isolated implementation | Claude changes only approved paths; synthetic gates and independent Codex safety review pass; no raw-data execution before the plan's data boundary is met |
| M4: sealed development run | Development-only custody proven; grids/folds/selection rules immutable; inner selections all sealed; bounded outer/neighbor/cost execution and complete deterministic evidence |
| M5: adjudicated disposition | Independent review and required Cowork milestone audit; either SPY parked after both bounded failures, or separate supported-family findings pending future protocol; no automatic expansion or trading |

| Requirement | Normative coverage |
|---|---|
| Authority, exact baseline, write-only approval, unchanged 30/100, roadmap/status | Sections 1, 12, 13; authorization JSON; PROJECT 98; state/README |
| Development range, permanent consumed-year exclusion, reserved future data | Section 3; section 7 post-gap protocol |
| Data provenance, physical isolation and fail-closed custody | Sections 3, 9, 11, 12 |
| SPY only; QQQ frozen; GLD/BTC parked; USO disabled control | Section 2 |
| Shared engine, Signals, risk/broker/UTC/session/sizing/protection frozen | Sections 2, 4, 5, 12 |
| Two separate bounded hypotheses and no automatic combination | Sections 5, 6, 9 |
| Candidate cap, complete trial ledger and multiple-comparison controls | Section 6 |
| Five chronological nested outer folds and inner-only selection | Section 7 |
| Completed entry-to-flat vs FIFO records; no sample inflation | Sections 6, 7, 8 |
| 100 per strategy / 20 per fold; net positive / PF >=1.2 at 1x/2x; DD <10%; neighbors; 3x diagnostic | Sections 8, 9, 12 |
| A-5 diagnostics never objectives; zero-inclusive risk-control visibility, with activation behavior proven by synthetic gates | Sections 8, 9, 12 |
| Exact classifications, deterministic artifacts/cache/run identity, failure behavior | Sections 9, 10, 11 |
| CW-A5-F1 serialization; immutable original FAIL/correction pair | Section 11 |
| Synthetic/independent/Cowork gates and milestone acceptance | Sections 12, 13 |
| Stop/park on bounded failure; Gate A/paper/live/data/network/broker remain unauthorized | Sections 1, 2, 9, 12 |
| Fresh future seal, Mark/Cowork authority, untouched data and no gap bridging | Sections 3, 7, 12 |

The current self-review checks placeholders, consistency, bounded decomposition, ambiguity, every date/threshold, traceability, strict JSON with duplicate-key rejection, exact five-path changes and absence of source/test/config/data changes. Its results and file bindings are recorded in the authorization JSON. M0 completes only the writing task; the design remains pending written-spec review and implementation has not begun.
