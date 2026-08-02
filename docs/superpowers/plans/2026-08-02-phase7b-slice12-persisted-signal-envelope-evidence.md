# Phase 7B Slice 12 — Persisted Strategy-Signal Envelope Evidence

## Objective

Add one authoritative, read-only production path that retrieves and verifies the exact persisted strategy-signal envelope bound to a `trigger_key`, so later market-context acquisition and `RiskContextService` composition never depend on a caller-reconstructed `Signal` or mutable current strategy state.

## Why this slice comes before market context or `RiskContextService`

The approved database already persists the strategy, symbol, action, decision time, timeframe, payload, source-bar identity, policy identity, economic expiry, and recording time. Signal intake verifies those values only when the caller re-supplies the original `Signal` and `Bar`; no independent reader can currently recover them from `trigger_key` alone. A future context service therefore cannot authoritatively decide which symbol/timeframe/decision bar its market-context provider must acquire. Slice 12 closes only that prerequisite.

Claude Sonnet High's read-only dependency pass correctly found that a complete `RiskContextService` is not ready: market-context evidence, shared SQLite read-view ownership, one evaluation clock, trusted adapter provenance, singleton construction, and fail-closed bootstrap remain unresolved. Its proposed market/ATR DTO is deferred one slice because persisted signal-envelope retrieval is the smaller upstream dependency. In particular, Slice 12 does not invent a stop-distance field, ATR period, or market-context freshness policy that is absent from the persisted signal evidence and still strategy-dependent.

## Global constraints

- Strict TDD: every behavior change begins with a focused failing test.
- No schema or immutable Phase 7B preflight changes.
- Exactly one explicit joined SQLite `SELECT`; zero writes and no transaction/connection ownership.
- The adapter accepts only an exact nonempty `trigger_key`; it does not accept a caller-supplied `Signal`, `Bar`, hash, policy, action, symbol, timeframe, or timestamp.
- Existing Slice 4 persistence bytes and hashes remain unchanged.
- Missing, malformed, noncanonical, duplicate-keyed, mismatched, unsupported, or deceptive persisted evidence fails through one typed adapter integrity error under normal and optimized Python.
- No credentials, broker calls, paper trades, or live trades.
- `cowork_required=false`; Cowork remains deferred to the single consolidated audit after all of Phase 7.
- No per-call turn ceiling; Claude cost and context-byte ceilings remain mandatory.

## Task 1: Lock the immutable persisted-envelope DTO and parser contract

**Files:**

- Create `src/tradebot/execution/signal_envelope_adapter.py`
- Create `tests/test_signal_envelope_adapter.py`

- [ ] Add red tests for one valid real-SQLite strategy-signal envelope and the exact immutable return shape.
- [ ] Return a frozen, extra-forbidding `PersistedSignalEnvelopeEvidence` containing only independently persisted evidence: trigger identity/type, envelope schema version, strategy, symbol, typed action, UTC decision time, typed timeframe, source-bar identity, canonical payload JSON/hash, policy hash, UTC economic expiry, and UTC trigger/envelope recording times.
- [ ] Parse the flat persisted timeframe into the authoritative `Timeframe` domain type while requiring exact round-trip equality to its canonical flat representation.
- [ ] Keep the DTO self-verifying: ordinary construction and deliberate unsafe construction/copy followed by validation must reject internal disagreements.

## Task 2: Prove canonical payload and identity agreement

**Files:**

- Modify `src/tradebot/execution/signal_envelope_adapter.py`
- Modify `tests/test_signal_envelope_adapter.py`

- [ ] Add red corruption tests for malformed JSON, duplicate keys, noncanonical bytes, unsupported/coercible schema version, extra/missing payload fields, invalid action/timeframe/timestamps, payload-vs-column disagreement, payload-hash disagreement, trigger-key disagreement, trigger-ID disagreement, wrong trigger type, non-NULL alternate trigger identities, malformed source-bar identity, and policy-hash shape.
- [ ] Parse payload JSON with duplicate-key detection and require exact compact sorted canonical bytes. Require the exact Slice 4 payload field set and structured timeframe object; `reason` remains persisted audit evidence and may be `null` or exact text.
- [ ] Recompute SHA-256 over the exact canonical payload bytes and recompute the deterministic trigger key from persisted strategy/symbol/action/decision time through `build_trigger_key_for_signal`.
- [ ] Require `trigger_id == "trg-id-" + trigger_key`, `trigger_type == "strategy_signal"`, all three alternate trigger identity columns `NULL`, a canonical `bar-` plus lowercase SHA-256 source identity, a canonical lowercase SHA-256 policy hash, and `economic_expiry_at > decision_time`.
- [ ] Do not claim the source-bar hash can be recomputed: OHLCV bytes are not present in the envelope payload. Shape and persistence agreement are the exact honest guarantee.

## Task 3: One-read, zero-write SQLite boundary and error containment

**Files:**

- Modify `src/tradebot/execution/signal_envelope_adapter.py`
- Modify `tests/test_signal_envelope_adapter.py`
- Modify `tests/test_architecture_boundaries.py`

- [ ] Issue exactly one explicit-column `LEFT JOIN` from `triggers` to `trigger_signal_envelopes`, preserving distinct missing-trigger and missing-envelope failures without a second read.
- [ ] Require exact SQLite storage-class Python types before semantic validation; reject `bool`, `float`, coercible text/numbers, and unsafe nested DTOs.
- [ ] Translate every `sqlite3.Error` across execute, cursor metadata, fetch, and cursor close to chained `SignalEnvelopeAdapterIntegrityError`; never leak raw SQLite/JSON/Pydantic/datetime/hash errors.
- [ ] Prove one read, no INSERT/UPDATE/DELETE, no begin/commit/rollback, no connection open/close, and no config, strategy, risk evaluator, broker, filesystem, environment, clock, or network access.
- [ ] Prove the complete guard remains active under `python -O`.

## Task 4: Documentation, deterministic gates, and exact-candidate review

**Files:**

- Modify `docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md`
- Modify `PROJECT.md`
- Add `automation/manifests/phase-7b-slice-12.json`
- Add structured evidence under `reports/agent-loop/phase-7b-slice-12/`

- [ ] Document only the implemented persisted-envelope guarantees and retain the future market-context producer/authority, shared SQLite snapshot, trusted composition, sizing, cap, and admission obligations.
- [ ] Run focused Slice 12 tests, immutable `tests/preflight/phase7b`, the full suite, Ruff, Black, `git diff --check`, and the approved scoped security scan process.
- [ ] Obtain independent Codex High review of the exact candidate. Remediate verified Critical/Important findings with narrow Claude Sonnet High packets and rerun invalidated gates.
- [ ] Commit and push every meaningful green checkpoint automatically.

## Explicit exclusions

- No market-context/ATR/stop-distance DTO, computation, freshness rule, DataFeed access, or `risk_evaluation_evidence.market_context_json` producer/reader.
- No `RiskContextService`, singleton/bootstrap, shared SQLite read transaction, trusted adapter-provenance mechanism, or clock unification.
- No sizing, per-position/gross/SPY-QQQ limits, risk-on instrument-set decision, correlation verdict, daily-loss, drawdown, kill switch, history, exit policy, or admission decision.
- No T0–T3 orchestration/evidence write, reservation mutation/release, broker submission, Phase 7C, or Phase 7D behavior.

## Carry-forward after Slice 12

1. Define and validate market-context evidence from the authoritative persisted symbol/timeframe/decision-time inputs, without sizing.
2. Build the shared trusted `RiskContextService` composition with one clock and one SQLite read-view contract, then prove singleton/bootstrap/provenance behavior.
3. Add pure sizing and independent cap evaluators in dependency order; resolve the risk-on instrument set only when correlation policy becomes the active implementation boundary.
4. Complete remaining Phase 7B orchestration/runtime acceptance behavior before entering 7C.
