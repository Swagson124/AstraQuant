# Phase 7B Slice 10 — Broker-Grounded Exposure Ledger Evidence Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Produce immutable, deterministic exposure-ledger evidence from a fresh authoritative broker snapshot plus every active entry reservation, without yet making sizing or admission decisions.

**Architecture:** Extend the broker-agnostic `Position` DTO with the current broker mark required for real notional exposure. A pure `risk.exposure_ledger` builder validates Slice 7 account exclusivity and Slice 9 snapshot authority, combines broker positions with conservative reservation obligations, and returns a schema-versioned identity-bound DTO from `core.exposure_ledger`. An `execution.exposure_ledger_adapter` performs the one SQLite read needed to obtain active reservations and proves that every risk-increasing nonterminal BUY order is backed by an active claimed reservation. No broker call, admission write, or policy decision occurs in this slice.

**Tech Stack:** Python 3.11+, Pydantic v2 frozen models, `Decimal`, SQLite, pytest, Ruff, Black.

## Global Constraints

- Tests are written and observed failing before production edits.
- `risk/` remains pure: it may import `core/`, never `execution/` or `brokers/`.
- Broker access remains exclusively behind `BrokerInterface`; this slice performs no broker mutation and no paper/live operation.
- The broker is the source of truth for positions. Local reservations are additional conservative obligations, never substitutes for broker positions.
- All active entry reservations reserve their full persisted `original_notional`; partially filled obligations are intentionally over-counted until a later lifecycle update makes them terminal.
- No float arithmetic is used for ledger totals or identities. Convert broker floats with `Decimal(str(value))`; persisted money uses `from_scaled_int`.
- Canonical identities use sorted, schema-exact content and lowercase SHA-256. The hash proves content consistency, not trusted provenance.
- A caller cannot weaken Slice 9's 15-second acquisition or 30-second age limits.
- No sizing, risk-cap decision, correlation rule, risk-on symbol-set decision, daily loss, drawdown, kill switch, exit policy, reservation release, runtime wiring, paper trading, or live trading.
- Phase 7B intermediate completion requires deterministic gates and exact-candidate Codex High approval; Cowork is deferred to the single consolidated audit at the completed head of all of Phase 7 (7B + 7C + 7D), not at any subphase boundary. No per-call turn ceiling applies during the remaining Phase 7 continuation. Extra High is an escalation only if High cannot resolve a consequential finding; Ultra is reserved for an unresolved capital-safety or architecture dispute.

---

### Task 1: Add current broker mark to Position and broker snapshot identity

**Files:**
- Modify: `src/tradebot/core/models.py`
- Modify: `src/tradebot/brokers/alpaca/broker.py`
- Modify: `src/tradebot/core/portfolio_snapshot.py`
- Modify: every existing test fixture that constructs `Position`
- Test: `tests/test_models.py`
- Test: `tests/test_alpaca_broker.py`
- Test: `tests/test_broker_snapshot_authority.py`
- Test: `tests/test_portfolio_adapter.py`
- Test: `tests/test_account_exclusivity.py`
- Test: `tests/test_reconciliation.py`

**Interfaces:**
- Produces: required `Position.current_price: float`.
- Produces: version-2 broker snapshot identity that binds `symbol`, `quantity`, `avg_entry_price`, and `current_price` for every position. Version 1 remains historical Slice 9 evidence and is not reinterpreted.

- [x] **Step 1: Write failing model, adapter, and identity tests**

Add tests proving `current_price` is required, finite, and strictly positive; `AlpacaBroker.get_positions()` maps the real SDK position's `current_price`; changing only a position mark changes `account_snapshot_identity`; and every existing fixture supplies an explicit current mark.

```python
def test_position_rejects_nonfinite_or_nonpositive_current_price():
    for value in (0.0, -1.0, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError):
            Position(symbol="SPY", quantity=1.0, avg_entry_price=500.0, current_price=value)
```

- [x] **Step 2: Run the focused tests and verify they fail for the missing field/mapping/identity content**

Run:

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/test_models.py tests/test_alpaca_broker.py tests/test_broker_snapshot_authority.py tests/test_portfolio_adapter.py tests/test_account_exclusivity.py tests/test_reconciliation.py
```

- [x] **Step 3: Implement the minimal broker-mark evidence**

Add the required field and validation:

```python
class Position(BaseModel):
    symbol: str
    quantity: float
    avg_entry_price: float
    current_price: float
```

Validate `quantity`, `avg_entry_price`, and `current_price` as finite; retain nonzero quantity and positive price constraints. Map `float(p.current_price)` in `AlpacaBroker.get_positions()`. Add `current_price` to `_canonical_position()` explicitly; do not switch to an unconstrained `model_dump()`.

- [x] **Step 4: Run the focused tests and verify they pass**

- [x] **Step 5: Record the green task checkpoint; do not commit from the worker**

---

### Task 2: Define immutable exposure evidence and canonical identity

**Files:**
- Create: `src/tradebot/core/exposure_ledger.py`
- Create: `tests/test_exposure_ledger.py`

**Interfaces:**
- Produces: `EXPOSURE_LEDGER_SCHEMA_VERSION = 1`.
- Produces: frozen `EntryExposureObligation`, `SymbolExposure`, and `ExposureLedgerSnapshot` models.
- Produces: `compute_exposure_ledger_snapshot_identity(...) -> str`.

- [x] **Step 1: Write failing DTO and identity tests**

The DTOs must use `Decimal`, reject unknown fields/nonfinite or negative notionals/duplicates/unsorted tuples, and require exact schema version 1. Identity must bind the broker snapshot identity, account currency/equity, every position line, every obligation field (including reservation state, scales, validation revision, and claimed ID), per-symbol totals, gross total, and `computed_at`.

```python
class EntryExposureObligation(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    entry_reservation_id: str
    symbol: str
    state: str
    original_notional: Decimal
    money_scale: int
    validation_revision: int
    claimed_client_order_id: str | None
```

```python
class ExposureLedgerSnapshot(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    schema_version: StrictInt
    account_snapshot_identity: StrictStr
    account_currency: StrictStr
    account_equity: Decimal
    positions: tuple[SymbolExposure, ...]
    entry_obligations: tuple[EntryExposureObligation, ...]
    gross_position_notional: Decimal
    reserved_entry_notional: Decimal
    gross_committed_notional: Decimal
    computed_at: datetime
    exposure_ledger_snapshot_identity: StrictStr
```

- [x] **Step 2: Verify the new tests fail because the module does not exist**

Run: `.\.venv\Scripts\python.exe -m pytest -q tests/test_exposure_ledger.py`

- [x] **Step 3: Implement canonical DTO validation and identity derivation**

Use canonical decimal strings with no exponent ambiguity, sorted tuples, `json.dumps(..., sort_keys=True, separators=(",", ":"), allow_nan=False)`, and lowercase SHA-256. Construction must recompute and compare the supplied identity; unsafe `model_copy`/`model_construct` tampering is independently rechecked by the risk builder in Task 3.

- [x] **Step 4: Run `tests/test_exposure_ledger.py` and verify green**

- [x] **Step 5: Record the green task checkpoint; do not commit from the worker**

---

### Task 3: Build the pure fail-closed ExposureLedger evaluator

**Files:**
- Create: `src/tradebot/risk/exposure_ledger.py`
- Modify: `tests/test_exposure_ledger.py`
- Modify: `tests/test_architecture_boundaries.py`

**Interfaces:**
- Consumes: `PortfolioSnapshot`, `tuple[EntryExposureObligation, ...]`, and caller-supplied UTC `evaluated_at`.
- Produces: `build_exposure_ledger(...) -> ExposureLedgerSnapshot`.
- Produces: typed `ExposureLedgerViolationError` with stable finding kinds.

- [x] **Step 1: Write failing pure-builder tests**

Prove the builder:

- invokes the existing Slice 9 authority and Slice 7 exclusivity logic rather than reimplementing weakened checks;
- rejects stale, future, incoherent, tampered, non-USD, zero-equity, duplicate, unsorted, malformed, terminal, or unsupported-state evidence;
- computes broker position notional as `abs(Decimal(str(quantity))) * Decimal(str(current_price))`;
- adds the full exact `original_notional` of every active entry obligation;
- supports differing persisted money scales because the adapter converts each row exactly before calling it;
- counts short position notional in gross exposure without authorizing a short;
- canonicalizes equivalent input order to one sorted identity; and
- independently recomputes the output identity so unsafe Pydantic copies cannot pass.

Active states are exactly:

```python
ACTIVE_ENTRY_OBLIGATION_STATES = frozenset({
    "RESERVED", "CLAIMED", "SUBMITTED", "PARTIALLY_FILLED",
    "UNCONFIRMED", "CANCELLATION_PENDING",
})
```

`FILLED` and `RELEASED` are terminal inputs and must not be accepted as obligations; the execution adapter omits them.

- [x] **Step 2: Verify the builder tests fail for the absent implementation**

- [x] **Step 3: Implement the minimal pure builder**

The builder takes evidence only. It performs no I/O, imports no execution/broker module, reads no config, and makes no cap/sizing decision. It calls `require_entry_snapshot_authoritative(portfolio_snapshot, evaluated_at=...)` and `require_entry_safe(portfolio_snapshot)` before calculating totals.

- [x] **Step 4: Run focused risk and architecture tests**

Run:

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/test_exposure_ledger.py tests/test_broker_snapshot_authority.py tests/test_account_exclusivity.py tests/test_architecture_boundaries.py
```

- [x] **Step 5: Record the green task checkpoint; do not commit from the worker**

---

### Task 4: Add the one-read execution adapter and obligation/order integrity gate

**Files:**
- Create: `src/tradebot/execution/exposure_ledger_adapter.py`
- Modify: `tests/test_exposure_ledger.py`

**Interfaces:**
- Produces: `ExposureLedgerAdapter(conn: sqlite3.Connection)`.
- Produces: `build_snapshot(portfolio_snapshot: PortfolioSnapshot, *, evaluated_at: datetime) -> ExposureLedgerSnapshot`.

- [x] **Step 1: Write failing real-SQLite adapter tests**

Against `init_schema()` plus `migrate_phase7b_schema()` and real T1-created rows, prove:

- exactly one query reads all active entry reservations;
- `original_notional` converts with each row's own `money_scale` via `from_scaled_int`;
- RESERVED obligations may be unclaimed and have no order ID;
- every claimed active obligation has one matching nonterminal BUY order in `PortfolioSnapshot.nonterminal_orders`;
- every nonterminal BUY order has one matching active claimed obligation;
- duplicate claimed IDs, missing backing rows, SELL-backed entry obligations, terminal rows supplied as active, and inconsistent reservation shapes fail closed with typed errors;
- SELL orders do not reduce gross committed exposure;
- partially filled reservations retain their full original notional conservatively;
- the operation performs no INSERT/UPDATE/DELETE and never invokes a broker method; and
- repeated identical reads produce the same ledger identity when `evaluated_at` is identical.

- [x] **Step 2: Verify the adapter tests fail because the adapter is absent**

- [x] **Step 3: Implement the minimal adapter**

Use one explicit `SELECT` over the exact active-state set and explicit columns. Convert each row to `EntryExposureObligation`, validate the bidirectional claimed-order backing relation, then call the pure builder. Do not open/close the connection, start a transaction, call `PortfolioAdapter`, or accept caller-supplied totals.

- [x] **Step 4: Run all Slice 10 focused tests and verify green**

Run:

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/test_exposure_ledger.py tests/test_models.py tests/test_alpaca_broker.py tests/test_portfolio_adapter.py tests/test_broker_snapshot_authority.py tests/test_account_exclusivity.py tests/test_reconciliation.py tests/test_architecture_boundaries.py
```

- [x] **Step 5: Record the green task checkpoint; do not commit from the worker**

---

### Task 5: Documentation, deterministic gates, and exact-candidate review

**Files:**
- Modify: `docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md`
- Modify: `PROJECT.md`

- [x] **Step 1: Document only implemented guarantees**

Record current-price evidence, full-reservation conservative counting, bidirectional BUY-order backing, canonical ledger identity, and the fact that trusted provenance still belongs to the future shared `RiskContextService`. Explicitly retain the unresolved risk-on instrument set and all policy math/runtime exclusions.

- [x] **Step 2: Run deterministic gates**

Required gates:

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/test_exposure_ledger.py tests/test_models.py tests/test_alpaca_broker.py tests/test_portfolio_adapter.py tests/test_broker_snapshot_authority.py tests/test_account_exclusivity.py tests/test_reconciliation.py tests/test_architecture_boundaries.py
.\.venv\Scripts\python.exe -m pytest -q tests/preflight/phase7b
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m black --check .
git diff --check
```

Run scoped Semgrep security/default/secrets rules against all changed source and test files. Never expose broker credentials to a gate.

- [x] **Step 3: Obtain independent Codex High exact-candidate review**

The reviewer must verify conservative accounting, exact Decimal/scaling behavior, fresh broker authority, account exclusivity, bidirectional order backing, identity completeness, zero I/O in `risk/`, and the explicit lack of admission authority.

- [x] **Step 4: Remediate verified findings with narrow Claude Sonnet High packets**

Each remediation receives only the finding packet and affected files. Rerun every invalidated gate and obtain a fresh exact-candidate review.

- [x] **Step 5: Commit and push the exact approved paths**

Use message: `feat: add Phase 7B broker-grounded exposure ledger evidence`.

Set the Slice 10 manifest's `cowork_required` to `false`. Preserve its manifest, gate report, candidate digest, Claude stream/usage, and Codex verdict for the single consolidated audit at the completed head of all of Phase 7. Continue automatically to the next 7B slice after approval.

## Explicit exclusions

- No position sizing, ATR stop-distance evaluation, per-position/gross/SPY-QQQ cap verdict, risk-on correlation rule, daily loss, drawdown, kill switch, or win/loss scaling logic.
- No decision/evidence persistence, T0–T3 orchestration, entry reservation creation/release, close reservation, hold/safety/quarantine/repair, episode opening, OTO submission, broker mutation, runtime composition, paper trading, or live trading.
- No claim that an unkeyed identity proves the DTO came from a real broker. The future shared `RiskContextService` must own the trusted `PortfolioAdapter` and `ExposureLedgerAdapter` dependency path.
