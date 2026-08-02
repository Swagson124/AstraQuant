# Phase 7B Slice 13 — Market-Context Bar-Identity Evidence Authority

## Objective

Add one shared, pure producer/verifier for the market-context evidence Phase 7B's `RiskContextService` obligations list still names as unresolved — but only the narrow slice of it the repository already has an authoritative content-identity contract for: the exact `bar_identity_v1` canonical-hash scheme Slice 4 already uses (privately) to derive `trigger_signal_envelopes.source_bar_identity`. This slice extracts that scheme into a shared `core.identity.build_bar_identity` authority, proves signal intake reuses it without changing any committed hash, and defines a new immutable, self-verifying `core.market_context.MarketContextBarEvidence` DTO that binds a caller-supplied real `Bar` to its symbol/timeframe/decision-time and recomputed bar identity. It does **not** build ATR, stop-distance, or market-context freshness/staleness evidence — see "Why ATR/stop-distance evidence is not in this slice" below for the exact evidence gap that makes that a genuine human product/architecture decision, not a coding detail.

## Why this slice, and why not the full ATR/stop-distance authority

A read-only dependency pass across the actual Bar/Signal/strategy/persistence contracts found:

- `core.models.Signal` deliberately, by documented design (D2/D3), carries no stop distance, quantity, or price — "those are what the RiskManager (Phase 7) derives from a Signal, never what a Signal carries itself" (`src/tradebot/core/models.py:12-17`). No amendment to that boundary is authorized here.
- ATR exists only as private, in-process, non-persisted indicator state inside `MomentumBreakoutStrategy`/`TrendFollowingStrategy` (`src/tradebot/strategies/momentum_breakout.py`, `src/tradebot/strategies/trend_following.py`), fed only into each strategy's own free-text `Signal.reason` string — a field the `Signal` docstring itself says is "for logging/audit only ... never evaluated by anything." No structured, cross-strategy ATR value is ever emitted, and none is persisted anywhere Slice 4/11/12 write.
- `atr_trail_multiple`/`atr_period` are strategy-**parameter**-scoped (`MomentumBreakoutParameters`, `TrendFollowingParameters` in `src/tradebot/core/config.py:126-147`), not risk-policy-scoped, and `MeanReversionParameters` has no ATR fields at all — there is no single, universal "the ATR for this symbol" definition an evidence authority could adopt without inventing one.
- The trailing-stop level itself (`peak - atr_trail_multiple * atr`) depends on `_highest_high_since_signal_episode`, a strategy-episode watermark that is not a pure function of market bars alone — a market-context authority cannot recompute it without either duplicating private per-strategy episode state or amending the Signal/Strategy boundary, and neither choice is decided anywhere in `PROJECT.md` or `docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md`.

Building ATR/stop-distance/freshness evidence now would therefore require inventing exactly what this task must not invent: which ATR period/multiple a shared authority uses, who owns episode-relative stop tracking, and how stale a bar may be before market context is rejected. **This remains a genuine, consequential architecture decision, carried forward below for resolution through the authorized independent-review escalation ladder (Codex High, then Extra High if High cannot resolve it) — it is not resolved or worked around by this slice, and it is escalated to Mark only if that ladder surfaces a genuine unresolved capital-safety dispute or a subjective product choice.**

What the repository *does* already have an authoritative, committed, content-addressed contract for is the identity of the exact bar a signal was decided against: `_source_bar_identity()` in `src/tradebot/execution/admission/phase7b_signal_intake_store.py:76-83` hashes the full `Bar` (symbol, timeframe, start, end, OHLCV, `is_partial`) under a fixed `bar_identity_v1` scheme and stores the result as `trigger_signal_envelopes.source_bar_identity`. Slice 12's adapter already reads that stored hash back but — as its own docstring states — "does not, and cannot, recompute the source-bar OHLCV hash" because the adapter never receives the real `Bar`. This slice makes that existing, already-committed scheme a shared, independently tested, pure authority usable by any future caller that *does* hold the real `Bar` (e.g. a runtime path still holding it right after `Strategy.on_bar()`), and defines the evidence shape such a caller would produce — with zero new policy.

## Global constraints

- Strict TDD: every behavior change begins with a focused failing test.
- No schema, migration, or immutable Phase 7B preflight change of any kind — no new table, column, or reader. Raw bar OHLCV is not persisted anywhere in this codebase today; this slice does not add that persistence.
- The `bar_identity_v1` canonical string and its SHA-256 hex digest must remain byte-for-byte identical to what `phase7b_signal_intake_store._source_bar_identity()` produces today — no persisted `source_bar_identity` value may become unverifiable.
- `core/identity.py` and the new `core/market_context.py` stay pure: no SQLite, execution, broker, strategy, config-file, environment, clock, or network I/O; no import of anything outside `tradebot.core`.
- No ATR, stop-distance, trailing-stop, or freshness/staleness computation or threshold anywhere in this slice.
- No `RiskContextService`, singleton/bootstrap, shared SQLite read-view, unified evaluation clock, or trusted-adapter-provenance mechanism.
- No sizing, cap, correlation, daily-loss, drawdown, kill-switch, exit-policy, or admission decision.
- `MarketContextBarEvidence` proves internal coherence only (symbol/timeframe/decision-time/bar agreement, non-partial, recomputed identity match) — it does **not** prove the caller-supplied `Bar` came through a trusted, real `DataFeed`; that provenance trust remains the future `RiskContextService`'s responsibility, exactly like the Slice 9 broker-snapshot caveat.
- No credentials, broker calls, paper trades, or live trades.
- `cowork_required=false`; Cowork remains deferred to the single consolidated audit after all of Phase 7.
- No per-call turn ceiling; Claude cost and context-byte ceilings remain mandatory.

## Task 1: Shared pure bar-identity authority

**Files:**

- Modify `src/tradebot/core/identity.py`
- Modify `tests/test_identity.py`
- Modify `tests/test_architecture_boundaries.py`

- [x] Add red tests in `tests/test_identity.py` for a new `build_bar_identity(bar: Bar) -> str`: determinism for an identical `Bar`; independent sensitivity to each of symbol/timeframe(amount, unit, anchor)/start/end/open/high/low/close/volume/`is_partial`; and an exact fixed-hash regression using this fixture, pinning the value already produced by the current private implementation so the refactor cannot silently drift:
  ```python
  bar = Bar(
      symbol="SPY",
      timeframe=Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN),
      start=datetime(2026, 7, 19, 13, 30, tzinfo=UTC),
      end=datetime(2026, 7, 19, 13, 45, tzinfo=UTC),
      open=100.0, high=101.5, low=99.5, close=101.0, volume=12345.0,
      is_partial=False,
  )
  assert build_bar_identity(bar) == (
      "bar-d9ae61529dfb346e37b5fd85626cf8539f3f6cee3a0532aa8ecf6d632288a4bb"
  )
  ```
- [x] Implement `build_bar_identity(bar: Bar) -> str` in `core/identity.py`, moving the exact canonical string (`bar_identity_v1|{symbol}|{amount}{unit}:{anchor}|{start.isoformat()}|{end.isoformat()}|{open!r}|{high!r}|{low!r}|{close!r}|{volume!r}|{is_partial}`) and SHA-256/`bar-` prefix logic out of `phase7b_signal_intake_store.py`, with its own private timeframe-text helper (an independent copy, matching the existing precedent of `signal_envelope_adapter.py` keeping its own separate `_timeframe_text`/parser rather than sharing one across layers).
- [x] Update `core/identity.py`'s module docstring to mention bar-identity generation alongside `trigger_key`/`expected_child_spec_id`.
- [x] Add a red import-surface-allowlist test in `tests/test_architecture_boundaries.py` (mirroring `test_risk_policy_authority_import_surface_is_pure`) proving `core/identity.py`'s imports are exactly `{hashlib, datetime (stdlib), tradebot.core.models, tradebot.core.timeframe}` and that it calls no `open()`.
- [x] Run focused identity/architecture-boundary tests red then green, under normal Python and `python -O`, plus Ruff, Black, and `git diff --check`.

## Task 2: Reuse the authority at signal intake

**Files:**

- Modify `src/tradebot/execution/admission/phase7b_signal_intake_store.py`
- Modify `tests/test_phase7b_signal_intake.py`

- [x] Add a red regression proving `record_strategy_signal()` and `core.identity.build_bar_identity` independently agree on `source_bar_identity` for the same `Bar` (spy/patch-based, mirroring Slice 11's shared-producer regression for `risk.policy_authority`).
- [x] Replace the store's private `_source_bar_identity()` body with a direct call to `core.identity.build_bar_identity`, without changing any persisted trigger/envelope byte, persistence ordering, or existing replay/corruption check.
- [x] Preserve every existing signal-intake test unmodified in behavior; only the new regression test is added.
- [x] Run the complete `tests/test_phase7b_signal_intake.py` suite plus the Task 1 focused tests.

## Task 3: Pure `MarketContextBarEvidence` producer/verifier

**Files:**

- Create `src/tradebot/core/market_context.py`
- Create `tests/test_market_context.py`
- Modify `tests/test_architecture_boundaries.py`

- [x] Add red tests for: valid construction from a real, non-partial `Bar` plus its own `symbol`/`timeframe`/`decision_time`; `symbol` disagreeing with `bar.symbol` rejected; `timeframe` disagreeing with `bar.timeframe` rejected; `decision_time` disagreeing with `bar.end` rejected (decision_time is defined, exactly as `Signal.decision_time` and `PersistedSignalEnvelopeEvidence.decision_time` already are, as the triggering bar's close); a partial `bar.is_partial=True` rejected (a partial bar is not a stable, replay-safe fingerprint of "the bar that closed" — the same reasoning `PartialSourceBarRejectedError` already applies at signal intake); a naive or non-UTC `decision_time` rejected as defense in depth; wrong `schema_version` rejected; a `bar_identity` field tampered via unsafe `model_construct`/`model_copy` (disagreeing with a fresh recomputation from `bar`) rejected; frozen immutability and `extra="forbid"` proven.
- [x] Add `MARKET_CONTEXT_EVIDENCE_SCHEMA_VERSION = 1` and a frozen, extra-forbidding `MarketContextBarEvidence` (fields: `schema_version: int`, `symbol: str`, `timeframe: Timeframe`, `decision_time: datetime`, `bar: Bar`, `bar_identity: str`) whose `model_validator(mode="after")` recomputes `bar_identity` via `core.identity.build_bar_identity(bar)` and requires exact agreement, alongside the mismatch/partial/schema/UTC checks above — following the plain-`ValueError`-inside-`model_validator` convention already used by `core/exposure_ledger.py`, not a new execution-layer exception hierarchy.
- [x] Give the module a docstring explaining, like `core/exposure_ledger.py`'s own docstring does, why this evidence type lives in `core/` (both a future `execution/`-layer producer and a future `risk/`-layer consumer need it, and `core/` depends on neither) and stating explicitly that this DTO proves internal coherence only, never real-`DataFeed` provenance.
- [x] Add a red import-surface-allowlist test in `tests/test_architecture_boundaries.py` for `core/market_context.py`, proving its imports are exactly `{datetime (stdlib), pydantic, tradebot.core.identity, tradebot.core.models, tradebot.core.timeframe}` and that it calls no `open()`.
- [x] Run focused market-context/identity/architecture-boundary tests red then green, under normal Python and `python -O`, plus Ruff, Black, and `git diff --check`.

## Task 4: Documentation, deterministic gates, exact-candidate review, and evidence sealing

**Files:**

- Modify `docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md`
- Modify `PROJECT.md`
- Add `automation/manifests/phase-7b-slice-13.json`
- Add structured evidence under `reports/agent-loop/phase-7b-slice-13/`

- [x] Document only what Slice 13 implements: the shared `build_bar_identity` authority, signal intake's reuse of it (unchanged committed hashes), and the pure `MarketContextBarEvidence` producer/verifier. Explicitly narrow — do not remove — the existing "Market-context/ATR/stop-distance evidence ... remain unresolved" sentence so it continues to name ATR, stop-distance, freshness, `RiskContextService` composition, the shared SQLite view, the unified clock, singleton/bootstrap, and all sizing/cap/correlation/daily-loss/drawdown/kill-switch/exit math as still unresolved and out of scope for this evidence layer.
- [x] Record in `PROJECT.md` the exact human/product-architecture gap found for ATR/stop-distance evidence (Signal's D2/D3 exclusion, ATR's private per-strategy-type/non-persisted nature, the episode-relative trailing-stop watermark) as the explicit reason a full market-context authority was not attempted, alongside what was implemented instead.
- [x] Run focused Slice 13 tests (`tests/test_identity.py`, `tests/test_market_context.py`, `tests/test_phase7b_signal_intake.py`, `tests/test_architecture_boundaries.py`) under normal Python and `python -O`, the immutable `tests/preflight/phase7b` suite, the full repository suite, Ruff, Black, and `git diff --check`.
- [x] Run the approved scoped Semgrep process (`p/security-audit`, `p/secrets`, `p/python`, `p/default`, and the approved Trail of Bits/elttam/Apiiro Python rules) over exactly the three changed/added production files: `src/tradebot/core/identity.py`, `src/tradebot/core/market_context.py`, `src/tradebot/execution/admission/phase7b_signal_intake_store.py`. Do not scan beyond that exact target list without Mark's fresh approval of the plan.
- [x] Obtain independent Codex High review of the exact candidate commit range. Remediate verified Critical/Important findings with narrow Claude Sonnet High packets and rerun invalidated gates.
- [x] Commit and push every meaningful green checkpoint automatically, per standing convention.

## Explicit exclusions

- No ATR, stop-distance, trailing-stop, or market-context freshness/staleness computation, threshold, or DTO field of any kind.
- No new SQLite table, column, migration, or reader (no persistence for raw bar content or for `MarketContextBarEvidence`).
- No composition adapter joining `MarketContextBarEvidence` with Slice 12's `PersistedSignalEnvelopeEvidence` — no current runtime path holds both a real `Bar` and a persisted `trigger_key` at once, so that join is deferred, not built speculatively.
- No `RiskContextService`, singleton/bootstrap, shared SQLite read-view, unified evaluation clock, or trusted-adapter-provenance mechanism.
- No sizing, per-position/gross/SPY-QQQ limits, risk-on instrument-set decision, correlation verdict, daily-loss, drawdown, kill switch, admission decision, or exit policy.
- No T0–T3 orchestration/evidence write, reservation mutation/release, broker submission, Phase 7C, or Phase 7D behavior.
- No amendment to `Signal`, `Strategy`, or any strategy parameter model.

## Carry-forward after Slice 13

1. **Carry-forward consequential architecture decision, not resolved here:** who computes/owns ATR-based stop-distance evidence for risk sizing — a `Strategy`-emitted structured value (which would require amending the documented D2/D3 "Signal never carries stop distance" boundary) or an independent `RiskManager`-side re-derivation (which would require either duplicating private per-strategy episode state or defining a new, symbol-scoped, strategy-agnostic ATR/stop-distance policy that does not exist today) — plus what freshness/staleness bound such evidence must satisfy. This decision must go through the authorized independent-review escalation ladder (Codex High first, Extra High only if High cannot resolve it, Ultra only if the ladder leaves a genuine unresolved capital-safety dispute); Mark is asked only if that ladder yields such an unresolved dispute or a subjective product choice, not by default. Phase 7B cannot build market-context/ATR/stop-distance evidence until that ladder resolves this.
2. If a future runtime path needs to verify a persisted signal's exact source bar, build a thin composition adapter comparing a fresh `MarketContextBarEvidence.bar_identity` against Slice 12's `PersistedSignalEnvelopeEvidence.source_bar_identity` — only once a real caller holds both.
3. Build the shared trusted `RiskContextService` composition: one clock, one SQLite read-view contract, singleton/bootstrap, and trusted adapter provenance.
4. Add pure sizing and independent cap evaluators in dependency order; resolve the risk-on instrument set only when correlation policy becomes the active implementation boundary.
5. Complete remaining Phase 7B orchestration/runtime acceptance behavior before entering 7C.
