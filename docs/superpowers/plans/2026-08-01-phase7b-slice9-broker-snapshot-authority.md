# Phase 7B Slice 9 Broker Snapshot Identity and Freshness Authority Plan

**Goal:** Give future risk-increasing entry evaluation immutable, content-addressed broker evidence whose content integrity, assembly interval, coherence, and freshness can be verified fail-closed before use.

**Architecture:** `PortfolioAdapter` remains the sole production owner of broker calls and captures the exact final broker-only account, positions, and open orders separately from journal-merged state. It stamps broker acquisition completion immediately after the final broker read and before any journal access. `core.portfolio_snapshot` owns canonical version-1 content-identity derivation because both execution and pure risk code may depend on core. An unkeyed SHA-256 proves content consistency only; it is not proof that a caller used `PortfolioAdapter` or contacted a real broker. A future `RiskContextService` must enforce that production provenance through dependency wiring. A new pure `risk.broker_snapshot_authority` evaluator returns typed findings for any caller, while an entry-specific `require_entry_snapshot_authoritative()` rejects malformed, incoherent, future, overlong, or stale evidence using code-owned limits and a caller-supplied UTC evaluation time. Protective and other risk-reducing exits must not call that entry gate; their conservative policy remains deferred. This slice creates no `RiskContextService` and performs no sizing or admission.

## Scope and invariants

- `BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION` is exactly `1` and is not caller-selectable in production.
- `PortfolioSnapshot` records the exact final broker-only open-order objects separately from `nonterminal_orders`, which may contain journal-only rows.
- `account_snapshot_identity` is a lowercase SHA-256 over one canonical JSON object binding schema version, the full assembly interval, coherence/retry metadata, account, every broker position field, and every final broker-open-order field.
- Canonical positions and broker-open orders are sorted deterministically without dropping duplicates; broker return order cannot alter identity.
- Journal state, local reconstructed positions, merged journal-only orders, and human-readable integrity strings never alter the broker identity.
- Identity derivation rejects non-finite JSON numbers and never silently serializes NaN or infinity.
- Ordinary `PortfolioSnapshot` construction checks schema version, UTC/order semantics, and identity; the risk verifier independently repeats all checks so unsafe Pydantic copies/constructs fail closed.
- `assembly_completed_at` is captured immediately after the final broker read, before `OrderJournal.list_orders()` or any journal-derived computation.
- Freshness is measured from `assembly_started_at`, never `assembly_completed_at`, so a slow assembly cannot make old evidence look new.
- Code-owned version-1 limits are `MAX_BROKER_SNAPSHOT_ASSEMBLY_DURATION = 15 seconds` and `MAX_BROKER_SNAPSHOT_AGE = 30 seconds`; callers cannot weaken them with a custom TTL. These conservative bounds cover one bounded synchronous broker acquisition followed by immediate entry evaluation on a 15-minute-or-slower strategy cadence. A degraded acquisition fails closed for new risk and may be retried; it never authorizes stale entry risk.
- Evaluation time and both assembly timestamps must be timezone-aware UTC. Future evidence, `started > completed`, assembly duration over 15 seconds, age over 30 seconds, and incoherent snapshots are rejected. Exact 15/30-second boundaries remain valid.
- The pure risk module performs no broker, SQLite, filesystem, environment, network, or clock I/O; current time is an explicit input.
- Content identity is not represented as cryptographic proof of broker provenance. This slice proves the production adapter path separately; future service wiring remains responsible for refusing caller-synthesized evidence.
- No broker mutation, paper operation, live operation, or credential access occurs.

## Task 1: Canonical broker-only evidence identity

**Files:**

- Modify: `src/tradebot/core/portfolio_snapshot.py`
- Modify: `tests/test_portfolio_adapter.py`
- Create: `tests/test_broker_snapshot_authority.py`

Add schema-versioned canonical JSON and SHA-256 helpers in core. Bind the complete broker-only final read and assembly metadata. Test stable order independence, field-by-field tamper sensitivity, duplicate preservation, journal exclusion, non-finite rejection, exact hash shape, and model immutability.

## Task 2: Make PortfolioAdapter the production broker-read owner

**Files:**

- Modify: `src/tradebot/execution/portfolio_adapter.py`
- Modify: `tests/test_portfolio_adapter.py`

Capture the final broker-only open-order tuple and broker completion time before journal access, compute the identity from that exact read, and construct the enriched snapshot. Preserve the bounded double-read algorithm, one journal read, merged `nonterminal_orders`, account-exclusivity evidence, retry behavior, and all broker call counts. Tests must use a fake `BrokerInterface` and real `OrderJournal`; mutation methods must fail if invoked. Prove a delayed or changed journal read cannot extend the broker acquisition interval or alter broker content identity.

## Task 3: Pure fail-closed freshness authority

**Files:**

- Create: `src/tradebot/risk/broker_snapshot_authority.py`
- Create: `tests/test_broker_snapshot_authority.py`

Add immutable typed finding/result models plus a typed entry-safety exception. The evaluator must accumulate deterministic findings without prescribing exit behavior; `require_entry_snapshot_authoritative()` must raise under ordinary and `python -O` execution. Recompute identity before trust, validate exact version/type, UTC/order/coherence/future/assembly-duration/age rules, and tolerate no caller-provided policy weakening. Cover exact-valid boundaries and one-microsecond-invalid boundaries. Document and test that the raising helper is entry/risk-increase-specific and is not an exit authorization policy.

## Task 4: Architecture and integration proof

**Files:**

- Modify: `tests/test_architecture_boundaries.py`
- Modify: `docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md`
- Modify: `PROJECT.md`

Use an AST-based purity regression for the new risk module. Prove the real adapter-to-pure-verifier path with broker call accounting, deterministic identity, journal exclusion, tamper/staleness rejection, and zero broker mutations. State explicitly that this proves the production path and content integrity, not unforgeable provenance. Record Slice 8 approval and Slice 9's entry-safety prerequisite boundary while keeping all remaining runtime obligations explicit.

## Explicit exclusions

- `ExposureLedger`, mark-price/model changes, ATR/stop-distance sizing, notional/open-risk caps, or reservation commitments.
- Resolving the risk-on instrument set, correlation policy, daily-loss/drawdown state, kill-switch I/O, or loss/win history policy.
- Constructing or wiring `RiskContextService`, enforcing trusted adapter provenance, singleton/bootstrap behavior, T0–T3 orchestration/evidence persistence, or admission decisions.
- Protective/risk-reducing exit freshness policy; Slice 9's raising helper is entry-only and must never be treated as authority to suppress an exit.
- SQLite schema/migration changes, entry-reservation release, close reservations, protective-stop/OTO execution, brokers or broker APIs.
- Runtime engine, paper trading, live trading, credentials, or external calls.
- Changing immutable Phase 7B preflight artifacts.

## Deterministic verification and approval

Run in order:

1. `pytest -q tests/test_broker_snapshot_authority.py tests/test_portfolio_adapter.py tests/test_account_exclusivity.py tests/test_architecture_boundaries.py`
2. `pytest -q tests/preflight/phase7b`
3. `pytest -q`
4. `ruff check .`
5. `black --check .`
6. `git diff --check`
7. Scoped Semgrep (`p/security-audit`, `p/secrets`, `p/default`) on every changed Python/test file.

Bind the exact candidate digest to a fresh Codex Ultra review. Remediate mechanically within this scope when possible; escalate only a genuine unresolved safety dispute. Commit and fast-forward push only after all gates and Codex approval. Generate the structured Cowork bundle and stop only at `COWORK_REQUIRED`; use Cowork Opus Max. Slice 9 is approved only when Cowork returns a schema-valid unconditional approval for the exact candidate.
