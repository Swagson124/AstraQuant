# Phase 7 OTO Protection Completion Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close every finding in the consolidated Phase 7 Cowork audit by making migrated OTO admission production-reachable, materializing broker-proven protective-stop provenance through one atomic production writer, and restoring all deterministic gates.

**Architecture:** Keep `Phase7BEntryReservationStore` as the sole migrated parent-order claimant; make T2a adopt and verify that durable claim before writing only the expected child. Add a checksum-bound `phase_7b_v5` close-reservation identity branch for broker-generated OTO children, then use one caller-connection `Phase7BUnitOfWork` store to synchronize broker-derived fill evidence and atomically create the episode, close reservation, and active stop chain. The specification covers one coupled capital-safety path, so it remains one plan with independently reviewable commits rather than separate subsystem plans.

**Tech Stack:** Python 3.11+, SQLite, Pydantic v2, pytest, Ruff, Black, Semgrep, PowerShell, Git.

## Global Constraints

- Read and obey `AGENTS.md`, `PROJECT.md`, and `docs/superpowers/specs/2026-08-04-phase7-oto-protection-completion-design.md` before implementation.
- Use strict RED → GREEN → REFACTOR TDD for every production behavior change; `risk/` and `execution/` changes require tests in the same commit.
- Keep migrations `phase_7b_v1` through `phase_7b_v4` byte-for-byte unchanged; all schema changes belong to additive `phase_7b_v5`.
- Use one event-driven execution path and broker access only through `BrokerInterface`; no broker call may occur inside a SQLite transaction.
- Use UTC internally, deterministic identities, exact scaled arithmetic, and fail-closed typed errors.
- Do not access `.env`, credentials, Alpaca endpoints, paper trading, or live trading.
- Phase 8, Gate A, Gate B, and any completion tag remain out of scope until this remediation is approved.
- Commit and push every meaningful green checkpoint; never push a broken test, Ruff, Black, or working-tree diff-check state.

## File Map

- Modify `src/tradebot/execution/admission/store.py`: migrated T2a adoption and ordering error.
- Modify `src/tradebot/execution/admission/phase7b_schema.py`: additive v5 table rebuild, trigger replacements, checksum, fingerprint, and migration entry-point wiring.
- Modify `src/tradebot/core/identity.py`: deterministic episode, close-reservation, and protective-stop IDs.
- Create `src/tradebot/execution/admission/oto_protection_models.py`: frozen result model and typed lifecycle errors.
- Create `src/tradebot/execution/admission/oto_protection_store.py`: one-transaction production lifecycle writer.
- Modify `tests/test_admission_store.py` and `tests/test_oto_submitter.py`: migrated-schema T2a/T2b RED/GREEN coverage.
- Modify `tests/test_admission_phase7b_schema.py`: v5 migration and raw-SQL authority tests.
- Modify `tests/test_identity.py`: deterministic lifecycle identity tests.
- Create `tests/test_oto_protection_store.py`: production-writer, replay, corruption, rollback, and adapter integration tests.
- Modify `tests/test_broker_position_stop_provenance_adapter.py`: replace direct-SQL happy-path assurance with production-store evidence where applicable.
- Modify `tests/test_phase5_integration.py` and `tests/test_strategy_base.py`: registry bootstrap isolation.
- Modify `automation/prompts/claude-implement.md`, `automation/prompts/claude-remediate.md`, `automation/prompts/codex-plan.md`, `automation/prompts/codex-review.md`, and `tools/run_claude_step.ps1`: remove extra EOF blank lines.
- Modify `PROJECT.md` and ignored structured boundary artifacts under `reports/`: record each milestone and final evidence.

---

### Task 1: Migrated-Schema T2a Adoption

**Files:**
- Modify: `src/tradebot/execution/admission/store.py`
- Modify: `tests/test_admission_store.py`
- Modify: `tests/test_oto_submitter.py`

**Interfaces:**
- Consumes: `Phase7BEntryReservationStore.admit_entry_reservation(entry_reservation_id: str)` and the existing `AdmissionStore.t2a_presubmit_admission(...) -> str` arguments.
- Produces: `MigratedT2aOrderingError(T2aBindingViolationError)` and a T2a adoption branch that inserts only one `oto_expected_children` row for an exact Phase 7B claim.

- [ ] **Step 1: Add a fully migrated admission fixture and the two audited RED reproductions**

```python
def _migrate_admission_db(db_path: Path) -> None:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        init_schema(conn)
        migrate_phase7b_schema(conn)
    finally:
        conn.close()


def test_t2a_adopts_phase7b_claim_without_reinserting_parent(migrated_oto_case):
    case = migrated_oto_case
    case.entry_store.admit_entry_reservation(case.entry_reservation_id)
    expected_id = case.admission_store.t2a_presubmit_admission(**case.t2a_kwargs)
    assert expected_id == build_expected_child_spec_id(case.parent_client_order_id, "stop_child")
    assert case.scalar("SELECT count(*) FROM orders WHERE client_order_id = ?", case.parent_client_order_id) == 1


def test_t2a_rejects_migrated_reserved_ordering_before_any_child_write(migrated_oto_case):
    with pytest.raises(MigratedT2aOrderingError):
        migrated_oto_case.admission_store.t2a_presubmit_admission(**migrated_oto_case.t2a_kwargs)
    assert migrated_oto_case.scalar("SELECT count(*) FROM oto_expected_children") == 0
```

- [ ] **Step 2: Run the RED tests and preserve the exact failures**

Run:

```powershell
python -m pytest tests/test_admission_store.py -k "adopts_phase7b_claim or rejects_migrated_reserved" -vv
```

Expected: the adopted path fails on the duplicate parent order and the RESERVED path fails with the migrated claim trigger rather than `MigratedT2aOrderingError`.

- [ ] **Step 3: Add the typed ordering error and adoption validator**

```python
class MigratedT2aOrderingError(T2aBindingViolationError):
    """T2a was called before the migrated entry-admission authority."""


def _require_phase7b_parent_adoption(
    conn: sqlite3.Connection,
    *,
    reservation: sqlite3.Row,
    cpa_row: sqlite3.Row,
    parent_client_order_id: str,
    canonical_identity: str,
    strategy_id: str,
    symbol: str,
    quantity: float,
    limit_price: float,
    time_in_force: str,
) -> None:
    if reservation["expected_client_order_id"] != parent_client_order_id:
        raise T2aBindingViolationError("migrated reservation expected identity disagrees")
    if reservation["claimed_client_order_id"] != parent_client_order_id:
        raise T2aBindingViolationError("migrated reservation claim disagrees")
    if reservation["client_order_id_scheme"] != "strategy_signal_v1":
        raise T2aBindingViolationError("migrated reservation identity scheme disagrees")
    if reservation["identity_source_type"] != "trigger_signal_envelope":
        raise T2aBindingViolationError("migrated reservation identity source type disagrees")
    if reservation["identity_source_id"] != reservation["trigger_key"]:
        raise T2aBindingViolationError("migrated reservation identity source id disagrees")
    # Reuse _require_cpa_bound_to_parent and _require_parent_order_terms_agree
    # against the existing order; this function performs no UPDATE or INSERT.
```

Implement the branch before `_insert_order_row`: migrated `RESERVED` raises the new error; exact migrated `CLAIMED` validates reservation, signal-envelope identity, CPA, parent order, and expected child economics, then inserts only `oto_expected_children`. Keep the explicitly named pre-migration `RESERVED` branch unchanged.

- [ ] **Step 4: Add mismatch and broker-port barrier coverage**

```python
@pytest.mark.parametrize(
    "mutation",
    [
        "reservation_expected_id",
        "reservation_scheme",
        "reservation_source",
        "parent_canonical_identity",
        "parent_strategy",
        "parent_symbol",
        "parent_quantity",
        "parent_limit",
        "parent_tif",
        "cpa_parent",
        "expected_child_quantity",
        "expected_child_stop",
    ],
)
def test_migrated_t2a_adoption_rejects_mismatch_before_port(migrated_submitter_case, mutation):
    migrated_submitter_case.mutate(mutation)
    with pytest.raises(T2aBindingViolationError):
        migrated_submitter_case.submitter.submit(**migrated_submitter_case.submit_kwargs)
    assert migrated_submitter_case.port.submit_calls == []
```

- [ ] **Step 5: Run focused normal and optimized tests**

```powershell
python -m pytest tests/test_admission_store.py tests/test_oto_submitter.py -q
python -O -m pytest tests/test_admission_store.py tests/test_oto_submitter.py -q
python -m ruff check src/tradebot/execution/admission/store.py tests/test_admission_store.py tests/test_oto_submitter.py
python -m black --check src/tradebot/execution/admission/store.py tests/test_admission_store.py tests/test_oto_submitter.py
git diff --check
```

Expected: both test runs pass; formatting and diff checks are clean.

- [ ] **Step 6: Update `PROJECT.md`, commit, and push the green checkpoint**

```powershell
git add PROJECT.md src/tradebot/execution/admission/store.py tests/test_admission_store.py tests/test_oto_submitter.py
git commit -m "fix: adopt migrated OTO parent admission"
git push origin codex/phase-7b-slice-10
```

### Task 2: Additive `phase_7b_v5` OTO Child Authority

**Files:**
- Modify: `src/tradebot/execution/admission/phase7b_schema.py`
- Modify: `tests/test_admission_phase7b_schema.py`

**Interfaces:**
- Consumes: applied `phase_7b_v4`, `oto_expected_children`, `oto_children`, converted CPA, linked OPEN episode, and the existing close-reservation trigger contracts.
- Produces: `MIGRATION_VERSION_V5`, `MIGRATION_CHECKSUM_V5`, `_migrate_v5(...)`, and `migrate_phase7b_schema(...)` applying v1→v5.
- Creates these v5-private helpers: `_preflight_v5_close_reservations(conn) -> None` validates every old row against the rebuilt table; `_rebuild_close_reservations_for_v5(conn, *, fail_at) -> None` performs explicit create/copy/drop/rename and recreates lost indexes/triggers; `_replace_v5_triggers(conn, *, fail_at) -> None` installs the two replacement triggers; `_verify_v5_noop(conn, ledger_row) -> None` checks checksum plus current owned-schema fingerprint; `_write_v5_ledger(conn, fingerprint) -> None` inserts the v5 ledger row. Existing migration-ledger reads and v4 prerequisite checks remain inline, matching `_migrate_v4`.

- [ ] **Step 1: Pin prior migration bytes and write v5 RED schema tests**

```python
def test_phase7b_v5_extends_close_identity_without_changing_v1_to_v4():
    assert p.MIGRATION_CHECKSUM == PINNED_V1
    assert p.MIGRATION_CHECKSUM_V2 == PINNED_V2
    assert p.MIGRATION_CHECKSUM_V3 == PINNED_V3
    assert p.MIGRATION_CHECKSUM_V4 == PINNED_V4
    assert p.MIGRATION_VERSION_V5 == "phase_7b_v5"


def test_raw_oto_identity_assignment_requires_exact_resolved_chain(conn, seeded_converted_oto):
    close_id = seeded_converted_oto.insert_reserved_close()
    seeded_converted_oto.break_child_resolution()
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE close_reservations SET expected_client_order_id=?, "
            "client_order_id_scheme='oto_child_v1', client_order_id_scheme_version=1, "
            "identity_source_type='oto_expected_child', identity_source_id=? "
            "WHERE close_reservation_id=?",
            (seeded_converted_oto.child_client_order_id, seeded_converted_oto.expected_child_spec_id, close_id),
        )
```

Add fresh-install, sequential-upgrade, existing-row preservation, NOOP, checksum drift, fingerprint drift, prerequisite, and every injected-failure rollback test before production SQL.

- [ ] **Step 2: Run the v5 RED subset**

```powershell
python -m pytest tests/test_admission_phase7b_schema.py -k "v5 or oto_identity" -vv
```

Expected: collection or attribute failures for the missing v5 migration and authority branch.

- [ ] **Step 3: Define the new v5 DDL and checksum without editing v1–v4 constants**

```python
MIGRATION_VERSION_V5 = "phase_7b_v5"
V5_CLOSE_RESERVATIONS_REBUILD_TABLE = "close_reservations_v5next"
V5_REPLACED_TRIGGER_NAMES = frozenset(
    {
        "trg_close_reservation_insert_shape",
        "trg_close_reservation_expected_client_order_id_assignment",
    }
)
MIGRATION_CHECKSUM_V5 = hashlib.sha256(
    "\n".join(V5_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()
```

The rebuilt CHECK must add exactly this fourth identity branch:

```sql
(client_order_id_scheme = 'oto_child_v1'
 AND client_order_id_scheme_version = 1
 AND identity_source_type = 'oto_expected_child'
 AND identity_source_id IS NOT NULL
 AND expected_client_order_id IS NOT NULL)
```

The insert-shape trigger permits `protective_stop` without safety authorization only when the parent entry, originating CPA, OPEN episode, expected child, resolved child, child order, symbol, strategy, scales, and quantities all agree and no active hold exists. The identity-assignment trigger additionally requires `NEW.expected_client_order_id = oto_children.child_client_order_id`, `NEW.identity_source_id = oto_expected_children.expected_child_spec_id`, CPA state `CONVERTED`, and the same parent/CPA/episode/economic chain.

- [ ] **Step 4: Implement `_migrate_v5` atomically**

```python
def _migrate_v5(conn: sqlite3.Connection, *, fail_at: str | None = None) -> str:
    v4_row = conn.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
        (MIGRATION_VERSION_V4,),
    ).fetchone()
    if v4_row is None or v4_row["migration_checksum"] != MIGRATION_CHECKSUM_V4:
        raise Phase7BSchemaVerificationError("phase_7b_v5 requires the exact phase_7b_v4 ledger")
    existing = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations WHERE migration_version=?",
        (MIGRATION_VERSION_V5,),
    ).fetchone()
    if existing is not None:
        _verify_v5_noop(conn, existing)
        return "NOOP_ALREADY_APPLIED"
    conn.execute("BEGIN IMMEDIATE")
    try:
        _preflight_v5_close_reservations(conn)
        _rebuild_close_reservations_for_v5(conn, fail_at=fail_at)
        _replace_v5_triggers(conn, fail_at=fail_at)
        fingerprint = compute_owned_schema_fingerprint(conn)
        _write_v5_ledger(conn, fingerprint)
        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise
```

Use explicit column lists for row copy and recreate every index/trigger lost by the table drop. Extend the complete migration entry point to call v5 and include v5 in its APPLIED result aggregation.

- [ ] **Step 5: Prove old branches and optimized mode remain unchanged**

```powershell
python -m pytest tests/test_admission_phase7b_schema.py -q
python -O -m pytest tests/test_admission_phase7b_schema.py -q
python -m pytest tests/preflight/phase7b -q
python -m ruff check src/tradebot/execution/admission/phase7b_schema.py tests/test_admission_phase7b_schema.py
python -m black --check src/tradebot/execution/admission/phase7b_schema.py tests/test_admission_phase7b_schema.py
git diff --check
```

Expected: all v1–v5 migration, preflight, ordinary-close, pending-entry-partial-close, and safety-authorized tests pass in both modes.

- [ ] **Step 6: Update `PROJECT.md`, commit, and push**

```powershell
git add PROJECT.md src/tradebot/execution/admission/phase7b_schema.py tests/test_admission_phase7b_schema.py
git commit -m "feat: authorize resolved OTO child reservations"
git push origin codex/phase-7b-slice-10
```

### Task 3: Deterministic Lifecycle Identities and Models

**Files:**
- Modify: `src/tradebot/core/identity.py`
- Create: `src/tradebot/execution/admission/oto_protection_models.py`
- Modify: `tests/test_identity.py`
- Create: `tests/test_oto_protection_store.py`

**Interfaces:**
- Produces: `build_oto_position_episode_id(parent_client_order_id: str) -> str`, `build_oto_close_reservation_id(expected_child_spec_id: str) -> str`, `build_oto_protective_stop_id(expected_child_spec_id: str) -> str`, frozen `OtoProtectionRecord`, and the lifecycle error hierarchy.

- [ ] **Step 1: Write deterministic identity and frozen-model RED tests**

```python
def test_oto_lifecycle_ids_are_deterministic_and_domain_separated():
    parent = "tb-parent-1"
    spec = build_expected_child_spec_id(parent, "stop_child")
    assert build_oto_position_episode_id(parent) == build_oto_position_episode_id(parent)
    assert build_oto_close_reservation_id(spec) == build_oto_close_reservation_id(spec)
    assert build_oto_protective_stop_id(spec) == build_oto_protective_stop_id(spec)
    assert len({build_oto_position_episode_id(parent), build_oto_close_reservation_id(spec), build_oto_protective_stop_id(spec)}) == 3


def test_oto_protection_record_is_frozen(valid_record_kwargs):
    record = OtoProtectionRecord(**valid_record_kwargs)
    with pytest.raises(ValidationError):
        record.covered_quantity = 0
```

- [ ] **Step 2: Run the RED tests**

```powershell
python -m pytest tests/test_identity.py tests/test_oto_protection_store.py -k "oto_lifecycle_ids or record_is_frozen" -vv
```

Expected: imports fail because identities and models do not exist.

- [ ] **Step 3: Implement identities and exact typed models**

```python
def _build_prefixed_identity(prefix: str, domain: str, source_id: str) -> str:
    _require_no_delimiter("source_id", source_id)
    canonical = _DELIMITER.join([domain, source_id])
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"{prefix}-{digest[:_HASH_HEX_LENGTH]}"


def build_oto_position_episode_id(parent_client_order_id: str) -> str:
    return _build_prefixed_identity("pe", "oto_position_episode", parent_client_order_id)


def build_oto_close_reservation_id(expected_child_spec_id: str) -> str:
    return _build_prefixed_identity("cr", "oto_close_reservation", expected_child_spec_id)


def build_oto_protective_stop_id(expected_child_spec_id: str) -> str:
    return _build_prefixed_identity("ps", "oto_protective_stop", expected_child_spec_id)
```

```python
class OtoProtectionRecord(BaseModel):
    model_config = ConfigDict(frozen=True)
    position_episode_id: str
    entry_reservation_id: str
    contingent_authorization_id: str
    expected_child_spec_id: str
    parent_client_order_id: str
    opening_fill_id: str
    child_client_order_id: str
    close_reservation_id: str
    protective_stop_id: str
    strategy_id: str
    symbol: str
    covered_quantity: int
    quantity_scale: int
    stop_price: int
    price_scale: int
    expires_at: datetime


class OtoProtectionLifecycleError(Exception):
    """Base class for lifecycle materialization failures."""


class OtoProtectionNotFoundError(OtoProtectionLifecycleError):
    """Required durable evidence is absent."""


class OtoProtectionEvidenceError(OtoProtectionLifecycleError):
    """Durable evidence is malformed or internally inconsistent."""


class OtoProtectionStateError(OtoProtectionLifecycleError):
    """A required row is in an unsafe lifecycle state."""


class OtoProtectionConflictError(OtoProtectionLifecycleError):
    """A retry conflicts with already-materialized durable state."""


class OtoProtectionExpiryError(OtoProtectionLifecycleError):
    """First materialization received noncanonical or expired metadata."""
```

- [ ] **Step 4: Run tests, formatting, commit, and push**

```powershell
python -m pytest tests/test_identity.py tests/test_oto_protection_store.py -k "oto_lifecycle_ids or record_is_frozen" -q
python -O -m pytest tests/test_identity.py tests/test_oto_protection_store.py -k "oto_lifecycle_ids or record_is_frozen" -q
python -m ruff check src/tradebot/core/identity.py src/tradebot/execution/admission/oto_protection_models.py tests/test_identity.py tests/test_oto_protection_store.py
python -m black --check src/tradebot/core/identity.py src/tradebot/execution/admission/oto_protection_models.py tests/test_identity.py tests/test_oto_protection_store.py
git diff --check
git add PROJECT.md src/tradebot/core/identity.py src/tradebot/execution/admission/oto_protection_models.py tests/test_identity.py tests/test_oto_protection_store.py
git commit -m "feat: define OTO protection lifecycle identity"
git push origin codex/phase-7b-slice-10
```

### Task 4: Atomic Production Lifecycle Writer Happy Path and Replay

**Files:**
- Create: `src/tradebot/execution/admission/oto_protection_store.py`
- Modify: `tests/test_oto_protection_store.py`
- Modify: `tests/test_architecture_boundaries.py`

**Interfaces:**
- Consumes: caller-supplied `sqlite3.Connection`, journaled parent/child `Order` rows, journaled `Fill` rows, converted CPA/OTO resolution, v5 schema, and Task 3 identities/models.
- Produces: `OtoProtectionLifecycleStore.materialize_from_entry_fill(*, parent_client_order_id: str, opening_fill_id: str, expires_at: datetime) -> OtoProtectionRecord`.
- Creates private helpers with these exact contracts: `_canonical_first_materialization_expiry(datetime) -> datetime`; `_load_existing_record(sqlite3.Connection, str) -> OtoProtectionRecord | None`; `_verify_exact_replay(OtoProtectionRecord, str, datetime) -> OtoProtectionRecord`; `_load_and_validate_parent(sqlite3.Connection, str) -> tuple[sqlite3.Row, sqlite3.Row]`; `_load_and_validate_parent_fills(sqlite3.Connection, sqlite3.Row, str) -> list[sqlite3.Row]`; `_synchronize_entry_reservation(sqlite3.Connection, sqlite3.Row, sqlite3.Row, list[sqlite3.Row]) -> sqlite3.Row`; `_open_position_episode(sqlite3.Connection, sqlite3.Row, sqlite3.Row, list[sqlite3.Row]) -> sqlite3.Row`; `_load_and_validate_oto_authority(sqlite3.Connection, sqlite3.Row, sqlite3.Row) -> tuple[sqlite3.Row, sqlite3.Row, sqlite3.Row, sqlite3.Row]`; `_materialize_close_and_stop(sqlite3.Connection, sqlite3.Row, sqlite3.Row, tuple[sqlite3.Row, sqlite3.Row, sqlite3.Row, sqlite3.Row], datetime) -> OtoProtectionRecord`.

- [ ] **Step 1: Build a production-only happy-path fixture and RED test**

```python
def test_materializes_complete_oto_protection_chain_using_production_writers(oto_runtime_case):
    case = oto_runtime_case
    case.run_signal_t1_entry_t2a_t2b()
    case.journal.record_order(case.filled_parent_order(), case.parent_identity, case.strategy_id)
    case.journal.record_fill(case.opening_fill())
    case.journal.record_order(case.live_child_order(), case.child_identity, case.strategy_id)
    record = OtoProtectionLifecycleStore(case.conn).materialize_from_entry_fill(
        parent_client_order_id=case.parent_client_order_id,
        opening_fill_id=case.opening_fill_id,
        expires_at=case.expires_at,
    )
    assert record.child_client_order_id == case.child_client_order_id
    assert case.row("entry_reservations", case.entry_reservation_id)["state"] == "FILLED"
    assert case.row("position_episodes", record.position_episode_id)["state"] == "OPEN"
    assert case.row("close_reservations", record.close_reservation_id)["state"] == "CLAIMED"
    assert case.row("protective_stops", record.protective_stop_id)["state"] == "ACTIVE"
```

The fixture may create the temporary database and run migrations directly, but every post-migration business row must come from production stores, `OrderJournal.record_order`, or `OrderJournal.record_fill`.

- [ ] **Step 2: Run the happy-path RED test**

```powershell
python -m pytest tests/test_oto_protection_store.py::test_materializes_complete_oto_protection_chain_using_production_writers -vv
```

Expected: import failure for the missing store.

- [ ] **Step 3: Implement canonical loading and reservation synchronization**

```python
class OtoProtectionLifecycleStore:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self._uow = Phase7BUnitOfWork(conn)

    def materialize_from_entry_fill(
        self,
        *,
        parent_client_order_id: str,
        opening_fill_id: str,
        expires_at: datetime,
    ) -> OtoProtectionRecord:
        canonical_expiry = _canonical_first_materialization_expiry(expires_at)
        with self._uow.transaction() as conn:
            existing = _load_existing_record(conn, parent_client_order_id)
            if existing is not None:
                return _verify_exact_replay(existing, opening_fill_id, canonical_expiry)
            entry, parent = _load_and_validate_parent(conn, parent_client_order_id)
            fills = _load_and_validate_parent_fills(conn, parent, opening_fill_id)
            _synchronize_entry_reservation(conn, entry, parent, fills)
            episode = _open_position_episode(conn, entry, parent, fills)
            authority = _load_and_validate_oto_authority(conn, entry, episode)
            return _materialize_close_and_stop(conn, entry, episode, authority, canonical_expiry)
```

Use `Decimal(str(value))`, `to_scaled_int`, `from_scaled_int`, and exact integer sums; reject bools, NaN, infinity, signed zero, wrong scale, overfill, and inconsistent average price before writes.

- [ ] **Step 4: Implement the exact write order under one `BEGIN IMMEDIATE`**

```sql
UPDATE entry_reservations
SET state = :derived_state,
    filled_quantity = :filled,
    remaining_quantity = :remaining
WHERE entry_reservation_id = :entry_id;

INSERT INTO position_episodes (
    position_episode_id, symbol, strategy_id, opened_at, state,
    max_attributed_quantity_reached, quantity_scale,
    actual_avg_entry_price, price_scale, opening_entry_reservation_id,
    opening_client_order_id, opening_fill_id
) VALUES (
    :episode_id, :symbol, :strategy_id, :opened_at, 'OPEN',
    :filled, :quantity_scale, :avg_price, :price_scale,
    :entry_id, :parent_client_order_id, :opening_fill_id
);

UPDATE contingent_protective_authorizations
SET position_episode_id = :episode_id
WHERE contingent_authorization_id = :cpa_id AND position_episode_id IS NULL;
```

Then insert the v5-authorized RESERVED close reservation, assign `oto_child_v1` identity in a separate UPDATE, claim it in a separate UPDATE, and insert the ACTIVE `oto_stop_attached` protective stop. Read all rows back before returning.

- [ ] **Step 5: Add exact zero-write replay proof**

```python
def test_exact_replay_returns_same_record_with_zero_sql_writes(oto_runtime_case):
    first = oto_runtime_case.materialize()
    writes: list[str] = []
    oto_runtime_case.conn.set_trace_callback(
        lambda sql: writes.append(sql) if sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE")) else None
    )
    second = oto_runtime_case.materialize()
    assert second == first
    assert writes == []
```

Replay must compare `opening_fill_id` and persisted `expires_at` exactly and must not reinterpret an already-persisted expiry against the later wall clock.

- [ ] **Step 6: Prove transaction ownership and architecture boundaries**

Add tests that count one `BEGIN IMMEDIATE`, prove caller foreign-key mode restoration, reject an already-active caller transaction, and assert the new store imports neither broker adapters nor `BrokerInterface` implementations.

- [ ] **Step 7: Run focused gates, update `PROJECT.md`, commit, and push**

```powershell
python -m pytest tests/test_oto_protection_store.py tests/test_architecture_boundaries.py -q
python -O -m pytest tests/test_oto_protection_store.py tests/test_architecture_boundaries.py -q
python -m ruff check src/tradebot/execution/admission/oto_protection_store.py tests/test_oto_protection_store.py tests/test_architecture_boundaries.py
python -m black --check src/tradebot/execution/admission/oto_protection_store.py tests/test_oto_protection_store.py tests/test_architecture_boundaries.py
git diff --check
git add PROJECT.md src/tradebot/execution/admission/oto_protection_store.py tests/test_oto_protection_store.py tests/test_architecture_boundaries.py
git commit -m "feat: materialize OTO protection provenance"
git push origin codex/phase-7b-slice-10
```

### Task 5: Lifecycle Corruption, Conflict, and Rollback Matrix

**Files:**
- Modify: `src/tradebot/execution/admission/oto_protection_store.py`
- Modify: `src/tradebot/execution/admission/oto_protection_models.py`
- Modify: `tests/test_oto_protection_store.py`

**Interfaces:**
- Consumes: Task 4 lifecycle operation.
- Produces: complete fail-closed behavior for missing, malformed, conflicting, and partially materialized evidence.
- Creates `LifecycleIds`, a frozen dataclass with `episode_id: str`, `close_id: str`, and `stop_id: str`, plus `_row_exists(conn: sqlite3.Connection, table: Literal["position_episodes", "close_reservations", "protective_stops"], key_column: Literal["position_episode_id", "close_reservation_id", "protective_stop_id"], key: str) -> bool`. The literal allowlists prevent dynamic SQL identifiers from accepting caller-controlled text.

- [ ] **Step 1: Add parameterized RED evidence failures**

```python
@pytest.mark.parametrize(
    ("mutation", "error_type"),
    [
        ("missing_opening_fill", OtoProtectionNotFoundError),
        ("fill_wrong_parent", OtoProtectionEvidenceError),
        ("fill_wrong_side", OtoProtectionEvidenceError),
        ("fill_total_mismatch", OtoProtectionEvidenceError),
        ("parent_missing_broker_id", OtoProtectionEvidenceError),
        ("parent_noncanonical_avg_price", OtoProtectionEvidenceError),
        ("cpa_not_converted", OtoProtectionStateError),
        ("cpa_wrong_episode", OtoProtectionConflictError),
        ("child_unresolved", OtoProtectionNotFoundError),
        ("child_held", OtoProtectionStateError),
        ("child_terminal", OtoProtectionStateError),
        ("child_wrong_stop", OtoProtectionEvidenceError),
        ("child_incomplete_coverage", OtoProtectionEvidenceError),
        ("prior_exit_obligation", OtoProtectionConflictError),
    ],
)
def test_invalid_evidence_rolls_back_every_write(oto_runtime_case, mutation, error_type):
    before = oto_runtime_case.snapshot_business_tables()
    oto_runtime_case.mutate(mutation)
    with pytest.raises(error_type):
        oto_runtime_case.materialize()
    assert oto_runtime_case.snapshot_business_tables() == before
```

- [ ] **Step 2: Add conflicting partial-state RED tests**

```python
@pytest.mark.parametrize("partial_row", ["episode", "close_reservation", "protective_stop"])
def test_partial_materialization_is_conflict_not_repair(oto_runtime_case, partial_row):
    oto_runtime_case.seed_conflicting_partial_row(partial_row)
    before = oto_runtime_case.snapshot_business_tables()
    with pytest.raises(OtoProtectionConflictError):
        oto_runtime_case.materialize()
    assert oto_runtime_case.snapshot_business_tables() == before
```

- [ ] **Step 3: Run RED tests and capture the first missing guard in each category**

```powershell
python -m pytest tests/test_oto_protection_store.py -k "invalid_evidence or partial_materialization" -vv
```

Expected: at least one case in each not-found, evidence, state, and conflict group fails with the wrong outcome before hardening.

- [ ] **Step 4: Implement the minimum shared validators and error translation**

```python
def _require_exact_row(condition: bool, message: str) -> None:
    if not condition:
        raise OtoProtectionEvidenceError(message)


def _raise_conflict_if_any_partial_chain(conn: sqlite3.Connection, ids: LifecycleIds) -> None:
    present = {
        "episode": _row_exists(conn, "position_episodes", "position_episode_id", ids.episode_id),
        "close": _row_exists(conn, "close_reservations", "close_reservation_id", ids.close_id),
        "stop": _row_exists(conn, "protective_stops", "protective_stop_id", ids.stop_id),
    }
    if any(present.values()) and not all(present.values()):
        raise OtoProtectionConflictError(f"partial OTO protection chain: {present}")
```

Translate only recognized SQLite trigger/constraint violations into the matching typed lifecycle error and preserve the original exception as `__cause__`; allow unrelated SQLite failures to propagate.

- [ ] **Step 5: Add normal/`-O` parity subprocess probes for capital-sensitive guards**

```python
@pytest.mark.parametrize("scenario", ["overfill", "terminal_child", "partial_chain", "conflicting_replay"])
def test_optimized_python_fails_closed(tmp_path, scenario):
    result = subprocess.run(
        [sys.executable, "-O", "-c", OPTIMIZED_PROBE],
        cwd=PROJECT_ROOT,
        text=True,
        capture_output=True,
        check=False,
        env={**os.environ, "OTO_PROBE_DB": str(tmp_path / "probe.db"), "OTO_SCENARIO": scenario},
    )
    assert result.returncode == 0, result.stderr
```

- [ ] **Step 6: Run focused gates, update `PROJECT.md`, commit, and push**

```powershell
python -m pytest tests/test_oto_protection_store.py -q
python -O -m pytest tests/test_oto_protection_store.py -q
python -m ruff check src/tradebot/execution/admission/oto_protection_store.py src/tradebot/execution/admission/oto_protection_models.py tests/test_oto_protection_store.py
python -m black --check src/tradebot/execution/admission/oto_protection_store.py src/tradebot/execution/admission/oto_protection_models.py tests/test_oto_protection_store.py
git diff --check
git add PROJECT.md src/tradebot/execution/admission/oto_protection_store.py src/tradebot/execution/admission/oto_protection_models.py tests/test_oto_protection_store.py
git commit -m "test: harden OTO protection materialization"
git push origin codex/phase-7b-slice-10
```

### Task 6: Production-to-Provenance End-to-End Gate

**Files:**
- Modify: `tests/test_oto_protection_store.py`
- Modify: `tests/test_broker_position_stop_provenance_adapter.py`

**Interfaces:**
- Consumes: production-created `OtoProtectionRecord` and `BrokerPositionStopProvenanceAdapter.resolve(...)`.
- Produces: proof that the adapter accepts only the complete production-written chain plus matching broker open-order evidence.

- [ ] **Step 1: Write the production-to-adapter integration test**

```python
def test_production_materialized_chain_resolves_against_matching_broker_snapshot(oto_runtime_case):
    record = oto_runtime_case.materialize()
    resolved = BrokerPositionStopProvenanceAdapter(oto_runtime_case.conn).resolve(
        broker_positions=[oto_runtime_case.broker_position(record.covered_quantity)],
        broker_open_orders=[oto_runtime_case.live_child_order()],
    )
    assert resolved[0].protective_stop_id == record.protective_stop_id


def test_production_materialized_chain_fails_without_live_child_broker_evidence(oto_runtime_case):
    oto_runtime_case.materialize()
    with pytest.raises(BrokerPositionStopProvenanceUnresolvedError):
        BrokerPositionStopProvenanceAdapter(oto_runtime_case.conn).resolve(
            broker_positions=[oto_runtime_case.broker_position()],
            broker_open_orders=[],
        )
```

- [ ] **Step 2: Run the integration tests in RED/GREEN sequence**

Run once before any needed fixture/adapter adjustment and once after the minimum correction:

```powershell
python -m pytest tests/test_oto_protection_store.py tests/test_broker_position_stop_provenance_adapter.py -k "production_materialized" -vv
```

The adapter itself must not be weakened. Any failure caused by disagreement in production-written rows is fixed at the writer or v5 authority, not bypassed in the adapter.

- [ ] **Step 3: Run the complete adjacent suite in both modes**

```powershell
python -m pytest tests/test_oto_protection_store.py tests/test_broker_position_stop_provenance_adapter.py tests/test_risk_context_service.py tests/test_exposure_ledger.py -q
python -O -m pytest tests/test_oto_protection_store.py tests/test_broker_position_stop_provenance_adapter.py tests/test_risk_context_service.py tests/test_exposure_ledger.py -q
python -m ruff check src/tradebot/execution tests/test_oto_protection_store.py tests/test_broker_position_stop_provenance_adapter.py
python -m black --check src/tradebot/execution tests/test_oto_protection_store.py tests/test_broker_position_stop_provenance_adapter.py
git diff --check
```

- [ ] **Step 4: Update `PROJECT.md`, commit, and push**

```powershell
git add PROJECT.md tests/test_oto_protection_store.py tests/test_broker_position_stop_provenance_adapter.py
git commit -m "test: prove production OTO stop provenance"
git push origin codex/phase-7b-slice-10
```

### Task 7: Close the Three Minor Audit Findings

**Files:**
- Modify: `tests/test_admission_store.py`
- Modify: `tests/test_oto_submitter.py`
- Modify: `tests/test_phase5_integration.py`
- Modify: `tests/test_strategy_base.py`
- Modify: `automation/prompts/claude-implement.md`
- Modify: `automation/prompts/claude-remediate.md`
- Modify: `automation/prompts/codex-plan.md`
- Modify: `automation/prompts/codex-review.md`
- Modify: `tools/run_claude_step.ps1`

**Interfaces:**
- Produces: migrated-schema-default admission tests, standalone-safe strategy registry fixtures, and a clean phase-range whitespace gate.

- [ ] **Step 1: Make migrated schema explicit in production-representative admission fixtures**

```python
assert conn.execute(
    "SELECT migration_checksum FROM schema_migrations WHERE migration_version='phase_7b_v5'"
).fetchone()["migration_checksum"] == MIGRATION_CHECKSUM_V5
```

Rename the pre-migration fixture to `legacy_pre_phase7b_store` and use it only in tests that explicitly prove legacy compatibility.

- [ ] **Step 2: Reproduce both standalone strategy failures**

```powershell
python -m pytest tests/test_phase5_integration.py -q
python -m pytest tests/test_strategy_base.py -q
```

Expected before the fix: 6 and 3 failures respectively due to concrete strategy modules remaining in `sys.modules` while `_STRATEGY_REGISTRY` is cleared.

- [ ] **Step 3: Make each registry fixture snapshot both registry and concrete-module state**

```python
_BUILTIN_STRATEGY_MODULES = (
    "tradebot.strategies.mean_reversion",
    "tradebot.strategies.momentum_breakout",
    "tradebot.strategies.trend_following",
)


@pytest.fixture
def clean_registry():
    original_registry = dict(strategy_base._STRATEGY_REGISTRY)
    original_modules = {name: sys.modules.get(name) for name in _BUILTIN_STRATEGY_MODULES}
    strategy_base._STRATEGY_REGISTRY.clear()
    for name in _BUILTIN_STRATEGY_MODULES:
        sys.modules.pop(name, None)
    yield strategy_base._STRATEGY_REGISTRY
    strategy_base._STRATEGY_REGISTRY.clear()
    strategy_base._STRATEGY_REGISTRY.update(original_registry)
    for name in _BUILTIN_STRATEGY_MODULES:
        sys.modules.pop(name, None)
        if original_modules[name] is not None:
            sys.modules[name] = original_modules[name]
```

If import restoration alone does not rerun decorators safely, use `importlib.reload` only inside the fixture and prove no registry mutation escapes teardown.

- [ ] **Step 4: Remove exactly the five pre-existing EOF blank lines and the spec-header whitespace**

Use `apply_patch` so each named file ends in exactly one newline and has no extra blank record. Do not perform a bulk encoding rewrite.

- [ ] **Step 5: Run standalone, combined, and range-diff gates**

```powershell
python -m pytest tests/test_phase5_integration.py -q
python -m pytest tests/test_strategy_base.py -q
python -m pytest tests/test_phase5_integration.py tests/test_strategy_base.py -q
python -O -m pytest tests/test_phase5_integration.py tests/test_strategy_base.py -q
git diff --check
git diff --check phase-6-complete
```

Expected: all tests pass and both diff checks produce no output.

- [ ] **Step 6: Update `PROJECT.md`, commit, and push**

```powershell
git add PROJECT.md tests/test_admission_store.py tests/test_oto_submitter.py tests/test_phase5_integration.py tests/test_strategy_base.py automation/prompts/claude-implement.md automation/prompts/claude-remediate.md automation/prompts/codex-plan.md automation/prompts/codex-review.md tools/run_claude_step.ps1 docs/superpowers/specs/2026-08-04-phase7-oto-protection-completion-design.md
git commit -m "test: close phase 7 audit hygiene findings"
git diff --check phase-6-complete..HEAD
git push origin codex/phase-7b-slice-10
```

### Task 8: Final Phase 7 Verification, Independent Review, and Cowork Boundary

**Files:**
- Modify: `PROJECT.md`
- Modify ignored artifact: `reports/phase7_completion_boundary.json`
- Create ignored artifact: `reports/phase7_cowork_reaudit_packet.json`

**Interfaces:**
- Consumes: exact pushed candidate from Tasks 1–7.
- Produces: deterministic evidence, independent capital-sensitive approval, pushed Phase 7 candidate, and the exact Cowork copy-paste re-audit prompt.

- [ ] **Step 1: Run focused normal and optimized gates**

```powershell
python -m pytest tests/test_admission_store.py tests/test_oto_submitter.py tests/test_admission_phase7b_schema.py tests/test_phase7b_entry_reservation_admission.py tests/test_oto_protection_store.py tests/test_broker_position_stop_provenance_adapter.py tests/test_risk_context_service.py tests/test_exposure_ledger.py tests/test_architecture_boundaries.py tests/test_phase5_integration.py tests/test_strategy_base.py -q
python -O -m pytest tests/test_admission_store.py tests/test_oto_submitter.py tests/test_admission_phase7b_schema.py tests/test_phase7b_entry_reservation_admission.py tests/test_oto_protection_store.py tests/test_broker_position_stop_provenance_adapter.py tests/test_risk_context_service.py tests/test_exposure_ledger.py tests/test_architecture_boundaries.py tests/test_phase5_integration.py tests/test_strategy_base.py -q
```

- [ ] **Step 2: Run full repository gates in both modes**

```powershell
python -m pytest -q
python -O -m pytest -q
python -m ruff check .
python -m black --check .
git diff --check
git diff --check phase-6-complete..HEAD
```

Record exact pass/skip counts and command exit codes; do not infer success from earlier runs.

- [ ] **Step 3: Re-prove immutable migration history**

```powershell
python -m pytest tests/test_admission_phase7b_schema.py -k "checksum and (pinned or prior or v1 or v2 or v3 or v4)" -q
```

Because v5 legitimately changes `phase7b_schema.py`, approval depends on the pinned v1–v4 DDL/checksum tests rather than a whole-file zero diff. Emit their observed hashes into `reports/phase7_completion_boundary.json`.

- [ ] **Step 4: Run the consolidated Semgrep boundary**

Run Semgrep CE with metrics disabled using the same approved registry families (`p/security-audit`, `p/secrets`, `p/python`) plus the existing local Trail of Bits Python/YAML/generic rules. Save parseable JSON and SARIF results under `reports/`, record effective rule/target/result/error counts, and require zero findings and zero errors.

- [ ] **Step 5: Obtain independent capital-sensitive exact-candidate review**

The reviewer must inspect the full `phase-6-complete..HEAD` range plus the Cowork audit JSON and verify: migrated T2a ordering, no broker call before durable validation, v5 checksum/upgrade/rollback/fingerprint behavior, exact arithmetic, one-transaction lifecycle creation, replay zero-write behavior, broker provenance closure, and no weakened hold/safety/close invariants. Any Critical or Important finding returns to the smallest affected task under strict TDD; Minor findings are fixed unless demonstrably false.

- [ ] **Step 6: Write final structured boundary evidence and update `PROJECT.md`**

```powershell
$candidateCommit = git rev-parse HEAD
$candidateCommit | Set-Content -Encoding ascii reports/phase7_candidate_commit.txt
```

Write `reports/phase7_completion_boundary.json` with the exact observed normal/optimized pass and skip counts, every gate exit code, v1–v5 checksum values, Semgrep rule/target/finding/error counts, independent-review verdict/counts, `broker_accessed=false`, `paper_traded=false`, and `live_traded=false`. Hash-bind `reports/phase7_cowork_reaudit_packet.json` to `$candidateCommit`, the SHA-256 of `reports/phase7_cowork_audit.json`, and the SHA-256 of the completion-boundary JSON. Validate both artifacts with `python -m json.tool` before relying on them.

- [ ] **Step 7: Commit and push the exact green candidate**

```powershell
git add PROJECT.md
git commit -m "docs: record remediated phase 7 boundary"
git push origin codex/phase-7b-slice-10
git status --short --branch
git rev-parse HEAD
git rev-list --left-right --count origin/codex/phase-7b-slice-10...HEAD
```

Expected: clean tree and divergence `0 0`.

- [ ] **Step 8: Stop at the required Cowork boundary with the exact prompt**

Provide one copy-paste prompt instructing Cowork Opus Max to read `reports/phase7_cowork_reaudit_packet.json`, `reports/phase7_cowork_audit.json`, the approved design, the implementation plan, `PROJECT.md` §40 and later completion entry, inspect the exact candidate range, rerun decisive gates, and return a structured APPROVE/REJECT JSON. Do not tag Phase 7 complete or begin Phase 8 until that audit approves.

## Plan Self-Review

- Spec coverage: canonical T2a ordering is Task 1; additive v5 and trigger authority are Task 2; deterministic IDs/models are Task 3; production writer and replay are Task 4; full failure matrix is Task 5; unchanged provenance acceptance is Task 6; all three Minor findings are Task 7; deterministic/security/review/Cowork completion is Task 8.
- Placeholder scan: the plan contains no deferred implementation markers; final evidence values must come from observed command output.
- Type consistency: Task 3 defines every identity, result type, and error used by Tasks 4–6; Task 4 defines the only lifecycle method used later; Task 2 defines `MIGRATION_VERSION_V5`/`MIGRATION_CHECKSUM_V5` used by Task 7.
