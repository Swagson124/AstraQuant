# Phase 8 All-Five Entry Protection Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make `ENTER_LONG` admission for all five configured symbols (SPY, QQQ, GLD, USO — equity; BTC/USD — crypto) produce one consistent, correctly-shaped executable OTO entry: equity keeps limit-DAY entry plus a plain STOP child; BTC/USD gains limit-GTC entry plus a STOP_LIMIT child with an exact protective limit price — closing the chain of five rejecting/undersized call sites the design (`docs/superpowers/specs/2026-08-09-phase-8-all-five-entry-protection-design.md`, v4 final) traced from `phase7b_entry_reservation_store.py` through `store.py`, `models.py`, `oto_submitter.py`, `phase8_execution_schema.py` (a new standalone v5+v6), and `SimulatedExecutionHandler`.

**Architecture:** One consolidated, lowest-layer market-type execution-terms resolver (`store.py::resolve_entry_execution_terms`) is read by Phase 7B admission, the new standalone Phase 8 v5 table (`executable_entry_protective_specs`, no FK/read dependency on the frozen v2 `executable_entry_specs`), and a minimal four-column v6 companion table (`oto_expected_child_protective_limits`) that carries the protective child's own shape without ever `ALTER`ing the sealed Phase 7 `oto_expected_children` table. `AdmissionStore`, `OtoSubmitter`/`OtoOrderPort`, and `SimulatedExecutionHandler` are extended additively to carry and authenticate a `protective_order_type`/`limit_price` pair end to end, with SELL-only STOP_LIMIT support (persistent activation state, conservative OHLC sequencing, post-cost limit enforcement) added to the backtest simulator. Five strict-TDD slices land in the design's approved sequential order — schema/config, then Phase 7B/RiskContext, then model+store+OTO, then simulator, then one component-level all-five integration test — each slice's own gate proven green before the next begins.

**Tech Stack:** Python 3.11+ (this worktree runs Python 3.14.6 via `C:\Projects\TradingBot\.venv`), pydantic v2 (frozen models, `ConfigDict(extra="forbid")`), sqlite3 (stdlib), pytest, PowerShell/Windows.

## Global Constraints

- Test runner (PowerShell): `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest <args>`. Optimized-mode counterpart: `C:\Projects\TradingBot\.venv\Scripts\python.exe -O -m pytest <args>`. Every gate below must pass under **both**.
- Python 3.11+ full type hints; pydantic models `frozen=True` where the design states it; no bare `except`; docstrings on public interfaces (CLAUDE.md conventions).
- UTC internally; `is_canonical_utc_iso` / existing scale/rounding helpers (`tradebot.core.scaled_decimal.RoundingDirection`, `from_scaled_int`, `to_scaled_int`) are reused, never reimplemented.
- Config in YAML under `config/`; no hardcoded trading parameters (CLAUDE.md rule #7). The new `crypto_protective_stop_limit_buffer_bps` value lives in `config/settings.yaml` under a new `execution:` section.
- **No sealed Phase 7 DDL, checksum, or fingerprint is ever edited.** `oto_expected_children` (`src/tradebot/execution/admission/schema.py`) is never `ALTER`ed. `executable_entry_specs` (Phase 8 v2) keeps its exact DDL/`MIGRATION_CHECKSUM_V2`/`OWNED_SCHEMA_FINGERPRINT_V2` byte-for-byte and receives **no new writes** from this design onward. `phase8_expected_time_in_force_for_symbol` / `_EXPECTED_TIME_IN_FORCE_FUNCTION` / `resolve_symbol_time_in_force_map` / `_MARKET_TYPE_TO_TARGET_TIME_IN_FORCE` (the v4 exit-side authority) are never renamed or repointed.
- No production orchestration gateway (`AdmissionExecutionGateway`, `EventDrivenEngine`) exists in `src/` today and this plan does not create one. Every cross-layer ordering requirement is proven by the owning layer's own tests/preconditions, never assumed from a gateway. Slice 5's test is an explicit **component-level integration test**, not an engine/gateway E2E test.
- Every slice's gate command includes every test file its own step touches, plus every test file its own source change could break — never deferred to a later slice's gate (design's Finding F6 ownership rule).
- This plan does not implement: the production orchestration gateway/engine wiring, Gate A, Gate B, paper/live trading, or any metrics/fixture acceleration lane. Those are explicitly out of this plan's scope (see "Out of scope" at the end).
- Do not commit `.env`, `data/`, or `logs/`. Make a small commit at every green-test state and immediately push it to `origin/codex/phase-8`, as required by AGENTS.md and PROJECT.md §9.5.

---

## File Structure

| File | Responsibility |
|---|---|
| `config/settings.yaml` | Gains `execution: { crypto_protective_stop_limit_buffer_bps: 50 }`. |
| `src/tradebot/core/config.py` | Gains `ExecutionConfig` (frozen, `extra="forbid"`) and `Settings.execution: ExecutionConfig` (required, no default). |
| `src/tradebot/execution/admission/store.py` | Gains the one consolidated market-type→execution-terms resolver (`MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS`, `resolve_entry_execution_terms`), the v6 owned-object constants/fingerprint function, `AdmissionStore.__init__`'s `config_dir` keyword, the limit-price economics check, `_verify_oec_binds_to_v5`, `_require_v6_companion_schema_authority`, and the extended T2a/T2a-replay/T2b companion-row logic. |
| `src/tradebot/execution/admission/phase7b_entry_reservation_store.py` | `_resolve_execution_terms` becomes a genuine pass-through (no TIF/order-type gate); `Phase7BEntryReservationStore.__init__` gains `config_dir`. |
| `src/tradebot/execution/admission/risk_context_service.py` | `_ensure_schema` gains v3–v6 migration calls in order; `ExecutableEntrySubmissionSpec` gains six fields and drops `time_in_force`; the v5 writer replaces the v2 writer; `Phase7BEntryReservationStore(conn, config_dir=self._config_dir)` construction site. |
| `src/tradebot/execution/admission/phase8_execution_schema.py` | Gains the standalone v5 table (`executable_entry_protective_specs`), the minimal v6 companion table (`oto_expected_child_protective_limits`), six new additively-registered SQL UDFs, `compute_protective_stop_limit_price_scaled`, `build_execution_policy_canonical_content`/`_from_persisted`, `migrate_phase8_execution_schema_v5`/`_v6`, `verify_v5_schema_authority`/`verify_v6_schema_authority`. |
| `src/tradebot/execution/admission/models.py` | `ExpectedChildSpec`/`ResolvedChildEvidence` gain a required-but-nullable `limit_price: int | None` field. |
| `src/tradebot/execution/oto_submitter.py` | `OtoOrderPort.submit_oto`/`OtoSubmitter.submit` gain required `child_order_type`/`child_limit_price` (port) and `protective_order_type`/`protective_limit_price` (submitter) parameters; the hardcoded `order_type="stop"` is removed. |
| `src/tradebot/backtest/execution.py` | `SimulatedExecutionHandler` gains `OrderType.STOP_LIMIT` support: pre-mutation shape validation, persistent activation state, conservative OHLC sequencing, post-cost limit enforcement, and `replace_protection`/`submit_oto` shape authentication. |
| `tests/test_config.py`, `tests/test_phase8_execution_schema.py`, `tests/test_admission_store.py`, `tests/test_phase7b_entry_reservation_admission.py`, `tests/test_risk_context_service.py`, `tests/test_oto_submitter.py`, `tests/test_oto_protection_store.py`, `tests/test_strategy_base.py`, `tests/test_phase5_integration.py`, `tests/phase7b_admission_testkit.py`, `tests/backtest/test_execution.py`, `tests/test_architecture_boundaries.py` | Existing test files touched per the blast-radius inventory below. |
| `tests/backtest/test_all_five_entry_protection_e2e.py` | New: the one component-level all-five synthetic integration test (Slice 5). |

---

### Task 1: Schema, config, and standalone v5/v6 fields (Slice 1)

**Files:**
- Modify: `config/settings.yaml`
- Modify: `src/tradebot/core/config.py`
- Modify: `src/tradebot/execution/admission/phase8_execution_schema.py`
- Modify: `src/tradebot/execution/admission/store.py` (additive only: `MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS`, `UnsupportedMarketTypeForEntryExecutionError`, `resolve_entry_execution_terms`, `MIGRATION_VERSION_V6`, `_V6_OWNED_TABLE_NAME`, `_V6_OWNED_TRIGGER_NAMES`, `OWNED_SCHEMA_FINGERPRINT_V6`, `compute_owned_schema_fingerprint_v6`)
- Modify: `tests/test_strategy_base.py` (`_write_config_dir` helper, line ~174)
- Modify: `tests/test_phase5_integration.py` (its own `tmp_path` settings.yaml writer, line ~263)
- Test: `tests/test_config.py`, `tests/test_phase8_execution_schema.py`, `tests/test_admission_store.py` (resolver-only tests), `tests/test_strategy_base.py`, `tests/test_phase5_integration.py`

**Interfaces:**
- Consumes: nothing from a prior task (this is the first slice). Reads existing `DEFAULT_CONFIG_DIR` from `tradebot.core.config`, existing `load_settings`.
- Produces (for Tasks 2–4): `store.MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS: dict[str, tuple[str, str, str]]`, `store.resolve_entry_execution_terms(symbol: str, config_dir: Path = DEFAULT_CONFIG_DIR) -> tuple[str, str, str]`, `store.UnsupportedMarketTypeForEntryExecutionError`, `store.MIGRATION_VERSION_V6`, `store._V6_OWNED_TABLE_NAME`, `store._V6_OWNED_TRIGGER_NAMES`, `store.OWNED_SCHEMA_FINGERPRINT_V6`, `store.compute_owned_schema_fingerprint_v6(conn) -> str`, `phase8_execution_schema.compute_protective_stop_limit_price_scaled(protective_stop_price_scaled: int, buffer_bps: int) -> int`, `phase8_execution_schema.build_execution_policy_canonical_content(config_dir=DEFAULT_CONFIG_DIR) -> tuple[str, int, str]`, `phase8_execution_schema.build_execution_policy_canonical_content_from_persisted(buffer_bps: int, schema_version: int) -> tuple[str, str]`, `phase8_execution_schema.resolve_expected_entry_execution_terms` (thin re-export), `phase8_execution_schema.migrate_phase8_execution_schema_v5(conn, *, config_dir=DEFAULT_CONFIG_DIR, fail_at=None, now=None)`, `phase8_execution_schema.migrate_phase8_execution_schema_v6(conn, *, config_dir=DEFAULT_CONFIG_DIR, fail_at=None, now=None)`, `phase8_execution_schema.verify_v5_schema_authority(conn)`, `phase8_execution_schema.verify_v6_schema_authority(conn)`, `config.ExecutionConfig`, `Settings.execution: ExecutionConfig`.

#### Step 1.1 — RED: config.py `ExecutionConfig` tests

Add to `tests/test_config.py`:

```python
def test_load_settings_includes_execution_config():
    settings = load_settings()
    assert settings.execution.crypto_protective_stop_limit_buffer_bps > 0


def test_execution_config_rejects_non_positive_buffer_bps():
    with pytest.raises(ValidationError):
        ExecutionConfig(crypto_protective_stop_limit_buffer_bps=0)


def test_execution_config_rejects_buffer_bps_at_or_above_ten_thousand():
    with pytest.raises(ValidationError):
        ExecutionConfig(crypto_protective_stop_limit_buffer_bps=10_000)


def test_execution_config_rejects_non_strict_int_buffer_bps():
    with pytest.raises(ValidationError):
        ExecutionConfig(crypto_protective_stop_limit_buffer_bps=50.0)
    with pytest.raises(ValidationError):
        ExecutionConfig(crypto_protective_stop_limit_buffer_bps=True)


def test_execution_config_frozen_rejects_mutation():
    config = ExecutionConfig(crypto_protective_stop_limit_buffer_bps=50)
    with pytest.raises(ValidationError):
        config.crypto_protective_stop_limit_buffer_bps = 100
```

Add `ExecutionConfig` to the existing `tradebot.core.config` import block in `tests/test_config.py`.

- [ ] **Step 1.1a: Write the five failing tests above into `tests/test_config.py`**

- [ ] **Step 1.1b: Run to verify failure**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_config.py -k execution_config or includes_execution -v`
Expected: FAIL — `ImportError: cannot import name 'ExecutionConfig'` (or `AttributeError: 'Settings' object has no attribute 'execution'` once the import is stubbed) for every new test.

#### Step 1.2 — GREEN: implement `ExecutionConfig`

In `src/tradebot/core/config.py`, add after `LoggingConfig` and before `Settings` (currently lines 51–68):

```python
class ExecutionConfig(BaseModel):
    """Execution-shape policy parameters (config/settings.yaml `execution:`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    crypto_protective_stop_limit_buffer_bps: int = Field(gt=0, lt=10_000, strict=True)
    """Basis-point buffer subtracted from the protective stop price to derive the STOP_LIMIT
    child's limit price for crypto entries. A STOP_LIMIT order only bounds the price at which the
    child, once triggered, is allowed to fill -- it never caps the maximum realized loss, because a
    fast decline through both stop and limit can leave the order entirely unfilled while the
    position keeps losing value."""
```

Change `Settings` (line 60) to add the new required field:

```python
class Settings(BaseModel):
    """Global, non-strategy, non-risk settings (config/settings.yaml)."""

    environment: Literal["paper", "live"]
    timezone: str
    symbols: list[SymbolConfig]
    data: DataConfig
    logging: LoggingConfig
    execution: ExecutionConfig
```

In `config/settings.yaml`, append a new top-level section after `logging:`:

```yaml
execution:
  crypto_protective_stop_limit_buffer_bps: 50 # 0.50% -- see PROJECT.md open questions before changing
```

- [ ] **Step 1.2a: Add `ExecutionConfig` class to `src/tradebot/core/config.py`**
- [ ] **Step 1.2b: Add `execution: ExecutionConfig` field to `Settings`**
- [ ] **Step 1.2c: Append the `execution:` section to `config/settings.yaml`**

- [ ] **Step 1.2d: Run to verify pass**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_config.py -v`
Expected: PASS for all tests in the file, including the five new ones. Direct `Settings` construction failures are handled by Step 1.4's caller audit.

#### Step 1.3 — Blast-radius audit: synthetic settings.yaml writers

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/ -x -q 2>&1 | Select-String -Pattern "FAILED|ERROR" | Select-Object -First 40` to enumerate every test now broken by `execution:` becoming required. Cross-check against these two PowerShell searches (both must be re-run at implementation time, not trusted from the design doc alone):

- `grep -rn "Settings(\|LoggingConfig(\|SymbolConfig(\|DataConfig(" tests src` — direct model construction.
- `grep -rn "settings.yaml.*write_text\|yaml.safe_dump" tests` — synthetic settings-writer helpers.

The design's own audit (re-verify, don't just trust) found exactly three synthetic writers needing a fix: `tests/test_strategy_base.py` (`_write_config_dir`, ~line 174), `tests/test_phase5_integration.py` (~line 263), and `tests/test_phase8_execution_schema.py` (`_write_settings_yaml`, ~line 115 — already parameterized by `symbols_yaml`, fixed in Step 1.6 alongside this task's own v5/v6 tests since that file's writer is this task's own territory).

- [ ] **Step 1.3a: Run the two greps above and the full-suite failure enumeration; confirm the writer list matches (or supersedes) the three files named**

#### Step 1.4 — GREEN: fix the two Slice-1-owned synthetic writers

In `tests/test_strategy_base.py`, inside `_write_config_dir`, add the `execution:` fragment to the written `settings.yaml` text (same string-building style already used for `symbols:`/`data:`/`logging:` there):

```python
"execution:\n  crypto_protective_stop_limit_buffer_bps: 50\n"
```

Add the same two-line YAML fragment to `tests/test_phase5_integration.py`'s `tmp_path` settings writer, immediately after its existing `logging:` block.

- [ ] **Step 1.4a: Add the `execution:` fragment to `tests/test_strategy_base.py`'s `_write_config_dir`**
- [ ] **Step 1.4b: Add the equivalent fragment to `tests/test_phase5_integration.py`'s settings.yaml writer**

- [ ] **Step 1.4c: Run to verify pass**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_strategy_base.py tests/test_phase5_integration.py -v`
Expected: PASS — no `pydantic.ValidationError: execution Field required` anywhere in either file.

#### Step 1.5 — RED: `store.py` market-type resolver tests

Add to `tests/test_admission_store.py`:

```python
def test_resolve_entry_execution_terms_all_five_symbols():
    for symbol, expected in (
        ("SPY", ("limit", "day", "stop")),
        ("QQQ", ("limit", "day", "stop")),
        ("GLD", ("limit", "day", "stop")),
        ("USO", ("limit", "day", "stop")),
        ("BTC/USD", ("limit", "gtc", "stop_limit")),
    ):
        assert resolve_entry_execution_terms(symbol) == expected


def test_resolve_entry_execution_terms_rejects_unknown_market_type(tmp_path):
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "settings.yaml").write_text(
        "environment: paper\ntimezone: UTC\n"
        "symbols:\n  - symbol: FAKE\n    market_type: futures\n"
        "data:\n  provider: alpaca\n  feed_tier: iex\n"
        "logging:\n  level: INFO\n  format: json\n  directory: logs\n  filename: tradebot.log\n"
        "execution:\n  crypto_protective_stop_limit_buffer_bps: 50\n"
    )
    with pytest.raises(UnsupportedMarketTypeForEntryExecutionError):
        resolve_entry_execution_terms("FAKE", config_dir=config_dir)


def test_resolve_entry_execution_terms_rejects_duplicated_symbol(tmp_path):
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "settings.yaml").write_text(
        "environment: paper\ntimezone: UTC\n"
        "symbols:\n  - symbol: SPY\n    market_type: equity\n"
        "  - symbol: SPY\n    market_type: equity\n"
        "data:\n  provider: alpaca\n  feed_tier: iex\n"
        "logging:\n  level: INFO\n  format: json\n  directory: logs\n  filename: tradebot.log\n"
        "execution:\n  crypto_protective_stop_limit_buffer_bps: 50\n"
    )
    with pytest.raises(UnsupportedMarketTypeForEntryExecutionError):
        resolve_entry_execution_terms("SPY", config_dir=config_dir)


def test_resolve_entry_execution_terms_rejects_missing_or_malformed_config(tmp_path):
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    with pytest.raises(UnsupportedMarketTypeForEntryExecutionError):
        resolve_entry_execution_terms("SPY", config_dir=empty_dir)

    malformed_dir = tmp_path / "malformed"
    malformed_dir.mkdir()
    (malformed_dir / "settings.yaml").write_text("not: [valid: yaml: at: all")
    with pytest.raises(UnsupportedMarketTypeForEntryExecutionError):
        resolve_entry_execution_terms("SPY", config_dir=malformed_dir)


def test_resolve_entry_execution_terms_symbol_absent_from_config():
    with pytest.raises(UnsupportedMarketTypeForEntryExecutionError):
        resolve_entry_execution_terms("NOTASYMBOL")
```

Add the needed imports to `tests/test_admission_store.py`'s existing import block:
Add `resolve_entry_execution_terms` and `UnsupportedMarketTypeForEntryExecutionError` to the existing `tradebot.execution.admission.store` import block.

- [ ] **Step 1.5a: Write the five failing tests into `tests/test_admission_store.py`**
- [ ] **Step 1.5b: Run to verify failure**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_admission_store.py -k resolve_entry_execution_terms -v`
Expected: FAIL — `ImportError: cannot import name 'resolve_entry_execution_terms'`.

#### Step 1.6 — GREEN: implement `resolve_entry_execution_terms` in `store.py`

In `src/tradebot/execution/admission/store.py`, near the existing `_EQUITY_OTO_TIME_IN_FORCE = "day"` (currently line 71 — this constant is **not** removed in this task; Task 3 removes it once every caller has moved to the new resolver), add:

```python
MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS: dict[str, tuple[str, str, str]] = {
    "equity": ("limit", "day", "stop"),
    "crypto": ("limit", "gtc", "stop_limit"),
}
"""(entry_order_type, entry_time_in_force, protective_order_type) -- the one committed,
config/settings.yaml-market_type-keyed entry-execution-shape authority. Owned here, the lowest of
the three layers that need it, so Phase 7B (phase7b_entry_reservation_store.py) and Phase 8
(phase8_execution_schema.py) both import it without inverting either existing dependency edge. Never
reused for the unrelated exit-side target_time_in_force authority
(phase8_execution_schema._MARKET_TYPE_TO_TARGET_TIME_IN_FORCE), which governs a different order (the
protective-exit *replacement*, not the entry or its original protective child)."""


class UnsupportedMarketTypeForEntryExecutionError(T2aBindingViolationError):
    """Raised by resolve_entry_execution_terms for a market_type outside {"equity", "crypto"}, a
    config/settings.yaml load failure, a duplicated symbol entry, or a symbol absent from
    config/settings.yaml entirely -- fail-closed, never a silent default."""


def resolve_entry_execution_terms(
    symbol: str, config_dir: Path = DEFAULT_CONFIG_DIR
) -> tuple[str, str, str]:
    """Resolves (entry_order_type, entry_time_in_force, protective_order_type) for `symbol` from
    the committed config/settings.yaml via core.config.load_settings -- never a caller-supplied
    override. Raises UnsupportedMarketTypeForEntryExecutionError fail-closed for a config-load
    failure, a duplicated symbol entry, a symbol missing from config/settings.yaml, or a
    market_type outside MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS."""
    try:
        settings = load_settings(config_dir)
    except Exception as exc:  # noqa: BLE001 -- deliberately catches any config-load failure, fail-closed
        raise UnsupportedMarketTypeForEntryExecutionError(
            f"failed to load config/settings.yaml from {config_dir!r}: {exc!r}"
        ) from exc
    seen_symbols: set[str] = set()
    market_type_by_symbol: dict[str, str] = {}
    for entry in settings.symbols:
        if entry.symbol in seen_symbols:
            raise UnsupportedMarketTypeForEntryExecutionError(
                f"config/settings.yaml declares symbol {entry.symbol!r} more than once"
            )
        seen_symbols.add(entry.symbol)
        market_type_by_symbol[entry.symbol] = entry.market_type
    market_type = market_type_by_symbol.get(symbol)
    if market_type is None:
        raise UnsupportedMarketTypeForEntryExecutionError(
            f"symbol {symbol!r} is not present in config/settings.yaml"
        )
    terms = MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS.get(market_type)
    if terms is None:
        raise UnsupportedMarketTypeForEntryExecutionError(
            f"market_type {market_type!r} for symbol {symbol!r} has no entry-execution-terms "
            f"support (supported market types: {sorted(MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS)})"
        )
    return terms
```

Add `from tradebot.core.config import DEFAULT_CONFIG_DIR, load_settings` to `store.py`'s existing import block if not already imported (check first — `phase7b_entry_reservation_store.py` already imports `DEFAULT_CONFIG_DIR`; `store.py` may not yet).

- [ ] **Step 1.6a: Add `MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS`, `UnsupportedMarketTypeForEntryExecutionError`, `resolve_entry_execution_terms` to `store.py`**
- [ ] **Step 1.6b: Add the `DEFAULT_CONFIG_DIR`/`load_settings` import if missing**

- [ ] **Step 1.6c: Run to verify pass**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_admission_store.py -k resolve_entry_execution_terms -v`
Expected: PASS for all five tests.

#### Step 1.7 — RED: v5 table, six new UDFs, migration ordering tests in `tests/test_phase8_execution_schema.py`

Add these tests (mirroring the existing v2/v3/v4 test patterns already in that file — read the existing `test_migrate_phase8_execution_schema_v4_*` tests immediately above your insertion point to match fixture/connection setup style exactly):

```python
def test_compute_protective_stop_limit_price_scaled_at_max_scaled_int_boundary():
    from fractions import Fraction

    protective_stop_price_scaled = 4_503_599_627_370_495  # 2**52 - 1
    buffer_bps = 9_999
    expected = int(
        Fraction(protective_stop_price_scaled) * Fraction(10_000 - buffer_bps, 10_000)
    )
    assert (
        compute_protective_stop_limit_price_scaled(protective_stop_price_scaled, buffer_bps)
        == expected
    )


def test_naive_sql_integer_multiplication_overflows_at_this_boundary():
    import sqlite3

    conn = sqlite3.connect(":memory:")
    try:
        row = conn.execute("SELECT typeof(4503599627370495 * 9999)").fetchone()
        assert row[0] == "real"
    finally:
        conn.close()


def test_v5_sql_udf_and_python_resolver_agree_for_all_five_symbols(tmp_path):
    conn = _v6_prerequisite_connection(tmp_path)
    register_phase8_execution_sql_functions(conn)
    for symbol in ("SPY", "QQQ", "GLD", "USO", "BTC/USD"):
        udf_result = conn.execute(
            "SELECT phase8_expected_entry_protective_order_type_for_symbol(?)", (symbol,)
        ).fetchone()[0]
        assert udf_result == resolve_entry_execution_terms(symbol)[2]


def test_register_phase8_execution_sql_functions_preserves_v4_exit_side_function_name(tmp_path):
    conn = _v6_prerequisite_connection(tmp_path)
    register_phase8_execution_sql_functions(conn)
    day_result = conn.execute(
        "SELECT phase8_expected_time_in_force_for_symbol('SPY')"
    ).fetchone()[0]
    gtc_result = conn.execute(
        "SELECT phase8_expected_time_in_force_for_symbol('BTC/USD')"
    ).fetchone()[0]
    assert day_result == "DAY"
    assert gtc_result == "GTC"


def test_ensure_v5_v6_migration_applies_and_noops(tmp_path):
    conn = _v4_prerequisite_connection(tmp_path)
    result_v5_first = migrate_phase8_execution_schema_v5(conn)
    assert result_v5_first == "APPLIED"
    result_v5_second = migrate_phase8_execution_schema_v5(conn)
    assert result_v5_second == "NOOP_ALREADY_APPLIED"
    result_v6_first = migrate_phase8_execution_schema_v6(conn)
    assert result_v6_first == "APPLIED"
    result_v6_second = migrate_phase8_execution_schema_v6(conn)
    assert result_v6_second == "NOOP_ALREADY_APPLIED"
    verify_v5_schema_authority(conn)
    verify_v6_schema_authority(conn)
```

Extend the existing v2/v3/v4 connection helper in `tests/test_phase8_execution_schema.py` through v6; do not introduce a second migration fixture.

- [ ] **Step 1.7a: Read the existing v4 migration tests in `tests/test_phase8_execution_schema.py` to match fixture style exactly**
- [ ] **Step 1.7b: Write the six failing tests above into `tests/test_phase8_execution_schema.py`, matching the file's existing fixture/helper names**
- [ ] **Step 1.7c: Run to verify failure**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_phase8_execution_schema.py -k "protective_stop_limit or v5_sql_udf or preserves_v4_exit_side or ensure_v5_v6" -v`
Expected: FAIL — `NameError`/`ImportError` for `compute_protective_stop_limit_price_scaled`, `migrate_phase8_execution_schema_v5`, `migrate_phase8_execution_schema_v6`, `verify_v5_schema_authority`, `verify_v6_schema_authority`, `phase8_expected_entry_protective_order_type_for_symbol` (as a missing SQL function inside the UDF test), `phase8_expected_entry_time_in_force_for_symbol`.

#### Step 1.7d — RED: complete v5/v6 authority, DDL, and rollback matrix

Use the existing `tests/test_phase8_execution_schema.py::_v4_prerequisite_connection(tmp_path)` directly. Add this exact helper next to it; it is the sole new v5/v6 setup helper:

```python
def _v6_prerequisite_connection(tmp_path, name: str = "phase8_v6.sqlite3"):
    conn = _v4_prerequisite_connection(tmp_path, name)
    migrate_phase8_execution_schema_v4(conn)
    migrate_phase8_execution_schema_v5(conn)
    return conn
```

Add tests named `test_v5_rejects_precreated_owned_object_before_first_apply`, `test_v5_rejects_preexisting_v5_data_before_first_apply`, `test_v5_fail_at_rolls_back_every_owned_object`, `test_v5_noop_rejects_predecessor_drift`, `test_v5_noop_rejects_live_ledger_source_drift`, `test_v5_update_and_delete_are_immutable`, and matching v6 versions. Object/data checks raise `Phase8ExecutionSchemaDriftError`; injected seams raise `InjectedPhase8ExecutionMigrationFailure`; malformed configuration/UDF registration raises `Phase8ExecutionSchemaTimeInForceAuthorityError` until Task 1 adds `Phase8ExecutionSchemaConfigPolicyError`. Call `_seed_admission_evidence` with its existing named arguments, then `_insert_matching_v5_spec(conn, evidence)`. The new v5 helper calls the canonical builder, inserts every v5 column, and binds the complete trigger/verdict/reservation/CPA/orders graph from `evidence`.

Add `test_v5_raw_row_rejects_every_local_column_mismatch`, parameterized one field at a time over the actual v5 columns `spec_id`, `trigger_key`, `verdict_id`, `verdict_hash`, `entry_reservation_id`, `contingent_authorization_id`, `parent_client_order_id`, `canonical_identity`, `strategy_id`, `symbol`, `quantity_scale`, `price_scale`, `entry_quantity_scaled`, `entry_limit_price_scaled`, `protective_stop_price_scaled`, `entry_time_in_force`, `protective_order_type`, `protective_limit_price_scaled`, `policy_buffer_bps`, `config_policy_schema_version`, `config_policy_hash`, `canonical_json`, `spec_hash`, and `created_at`. For each case, seed a valid complete graph, change only the named v5 value to a distinct schema-valid value, execute the raw INSERT, and assert `sqlite3.IntegrityError`.

Add a separate `test_v5_rejects_every_referenced_graph_mutation`, parameterized over exact `(table, column)` pairs for `triggers.trigger_key`, `admission_verdicts.verdict_id`, `admission_verdicts.verdict_hash`, `entry_reservations.entry_reservation_id`, `entry_reservations.strategy_id`, `entry_reservations.symbol`, `contingent_protective_authorizations.contingent_authorization_id`, `contingent_protective_authorizations.strategy_id`, `contingent_protective_authorizations.symbol`, `orders.client_order_id`, `orders.strategy_id`, `orders.symbol`, `orders.order_type`, `orders.time_in_force`, `orders.quantity`, and `orders.limit_price`. Each case seeds the valid graph, changes exactly one referenced value through the test's established hostile-raw-SQL seam, restores the exact schema triggers, attempts the otherwise matching v5 INSERT, and asserts `sqlite3.IntegrityError`. `orders.order_type` is tested here because it is authoritative referenced evidence, not a v5 column.

Add `test_v6_raw_row_rejects_every_oec_v5_relationship_mismatch`, parameterized over `expected_child_spec_id`, `parent_client_order_id`, `protective_order_type`, plus `protective_limit_price_scaled`; seed one valid v5 row, OEC, parent order, reservation, and CPA, change one companion value, and assert `sqlite3.IntegrityError`. These tests are the complete fail-closed relationship matrix; canonical/hash-only mutations are not accepted as a substitute. Call `_insert_matching_v6_companion(conn, parent_client_order_id, expected_child_spec_id, order_type, limit_price)` only after the positive full graph is inserted.

For v6, use `_v6_prerequisite_connection`, `oto_expected_child_protective_limits`, `migrate_phase8_execution_schema_v6`, `compute_owned_schema_fingerprint_v6`, and `verify_v6_schema_authority` with the identical object/data/rollback/drift/immutability cases. Add `test_v5_registration_is_per_connection_and_fail_closed`: register UDFs on a connection from `_v4_prerequisite_connection`, open a second `sqlite3.connect(conn.execute("PRAGMA database_list").fetchone()[2])` connection, assert executing `SELECT phase8_expected_entry_time_in_force_for_symbol('SPY')` raises `sqlite3.OperationalError`, then call `register_phase8_execution_sql_functions(second, config_dir=tmp_path / "missing")` and assert `Phase8ExecutionSchemaConfigPolicyError` before any v5 DDL.

- [ ] **Step 1.7d-1: Add `_v6_prerequisite_connection` and every named v5/v6 authority test above**
- [ ] **Step 1.7d-2: Run the complete schema RED set**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_phase8_execution_schema.py -k "v5 or v6 or protective_stop_limit" -v`
Expected: FAIL only because v5/v6 symbols and DDL do not yet exist.

#### Step 1.8 — GREEN: implement v5 (`executable_entry_protective_specs`), economics function, config-policy hash builders

In `src/tradebot/execution/admission/phase8_execution_schema.py`, add (near the existing v4 section, after `OWNED_SCHEMA_FINGERPRINT_V4`/`compute_owned_schema_fingerprint_v4`/`verify_v4_schema_authority`/`migrate_phase8_execution_schema_v4`, ~after line 2955):

```python
def compute_protective_stop_limit_price_scaled(
    protective_stop_price_scaled: int, buffer_bps: int
) -> int:
    """Exact, deterministic Python-integer floor: floor(stop * (10_000 - buffer_bps) / 10_000).
    Pure integer arithmetic (`*`, `//`) on Python's arbitrary-precision int -- exact for every value
    in the schema's declared domain (protective_stop_price_scaled up to 4_503_599_627_370_495, i.e.
    2**52 - 1; the product with a bps factor up to 9_999 is ~4.5e19, far beyond SQLite's signed
    64-bit INTEGER range of ~9.22e18 -- this is why the SQL-side check cannot use naive INTEGER
    multiplication). Fail-closed (raises ValueError, never clamps) unless the result is strictly
    between 0 and protective_stop_price_scaled."""
    _require_positive_int("protective_stop_price_scaled", protective_stop_price_scaled)
    _require_positive_int("buffer_bps", buffer_bps)
    if buffer_bps >= 10_000:
        raise ValueError(f"buffer_bps must be strictly less than 10,000, got {buffer_bps!r}")
    limit = protective_stop_price_scaled * (10_000 - buffer_bps) // 10_000
    if not (0 < limit < protective_stop_price_scaled):
        raise ValueError(
            f"computed limit {limit!r} is not strictly between 0 and "
            f"protective_stop_price_scaled {protective_stop_price_scaled!r}"
        )
    return limit


EXECUTION_POLICY_HASH_SCHEMA_VERSION = 1
"""Bumped only if the canonical-content shape below changes; persisted per row
(config_policy_schema_version) so a historical row's hash can always be recomputed and
authenticated from its own persisted `(buffer_bps, schema_version)` pair, independent of live config
config/settings.yaml currently contains."""


def build_execution_policy_canonical_content(
    config_dir: Path = DEFAULT_CONFIG_DIR,
) -> tuple[str, int, str]:
    """Returns (canonical_json, buffer_bps, config_policy_hash) for the committed
    config/settings.yaml `execution:` section, at EXECUTION_POLICY_HASH_SCHEMA_VERSION. Raises
    Phase8ExecutionSchemaConfigPolicyError fail-closed on a config-load failure."""
    try:
        settings = load_settings(config_dir)
    except Exception as exc:  # noqa: BLE001 -- deliberately catches any config-load failure
        raise Phase8ExecutionSchemaConfigPolicyError(
            f"failed to load config/settings.yaml execution policy from {config_dir!r}: {exc!r}"
        ) from exc
    buffer_bps = settings.execution.crypto_protective_stop_limit_buffer_bps
    return build_execution_policy_canonical_content_from_persisted(
        buffer_bps, EXECUTION_POLICY_HASH_SCHEMA_VERSION
    ) + (buffer_bps,)


def build_execution_policy_canonical_content_from_persisted(
    buffer_bps: int, schema_version: int
) -> tuple[str, str]:
    """The same (canonical_json, config_policy_hash) pair build_execution_policy_canonical_content
    returns, computed purely from a row's own already-persisted (policy_buffer_bps, schema_version)
    columns -- no config_dir, no I/O. Can never disagree with the live builder for a row minted
    under the same schema_version, because both build the identical canonical_json shape from the
    identical field set."""
    canonical_json = json.dumps(
        {
            "domain": "phase8_execution_policy",
            "schema_version": schema_version,
            "crypto_protective_stop_limit_buffer_bps": buffer_bps,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return canonical_json, _sqlite_sha256_hex(canonical_json)


class Phase8ExecutionSchemaConfigPolicyError(Exception):
    """Raised by build_execution_policy_canonical_content on a config/settings.yaml load failure."""
```

Fix the return shape: `build_execution_policy_canonical_content` must return `(canonical_json, buffer_bps, config_policy_hash)` in that order per its docstring, so correct the composition:

```python
def build_execution_policy_canonical_content(
    config_dir: Path = DEFAULT_CONFIG_DIR,
) -> tuple[str, int, str]:
    """Return `(canonical_json, buffer_bps, config_policy_hash)`."""
    try:
        settings = load_settings(config_dir)
    except Exception as exc:  # noqa: BLE001
        raise Phase8ExecutionSchemaConfigPolicyError(
            f"failed to load config/settings.yaml execution policy from {config_dir!r}: {exc!r}"
        ) from exc
    buffer_bps = settings.execution.crypto_protective_stop_limit_buffer_bps
    canonical_json, config_policy_hash = build_execution_policy_canonical_content_from_persisted(
        buffer_bps, EXECUTION_POLICY_HASH_SCHEMA_VERSION
    )
    return canonical_json, buffer_bps, config_policy_hash
```

Add `MIGRATION_VERSION_V5 = "phase_8_execution_v5"` and the v5 DDL (adapt from the design's Section 3 SQL, which is copied verbatim into this step) plus `NEW_TABLE_DDL_V5`, `TRIGGER_DDL_V5`, `OWNED_SCHEMA_FINGERPRINT_V5` (computed by running the migration once against a scratch connection and reading back `compute_owned_schema_fingerprint_v5`'s output — see Step 1.9), `compute_owned_schema_fingerprint_v5`, `verify_v5_schema_authority`, `migrate_phase8_execution_schema_v5`, mirroring v4's exact shape (`migrate_phase8_execution_schema_v4`) with the added `config_dir` keyword:

```python
MIGRATION_VERSION_V5 = "phase_8_execution_v5"
_PROTECTIVE_ENTRY_SPEC_TABLE = "executable_entry_protective_specs"

NEW_TABLE_DDL_V5 = """
CREATE TABLE IF NOT EXISTS executable_entry_protective_specs (
    spec_id TEXT PRIMARY KEY,
    trigger_key TEXT NOT NULL UNIQUE REFERENCES triggers(trigger_key),
    verdict_id TEXT NOT NULL UNIQUE REFERENCES admission_verdicts(verdict_id),
    verdict_hash TEXT NOT NULL CHECK (length(verdict_hash) = 64),
    entry_reservation_id TEXT NOT NULL UNIQUE
        REFERENCES entry_reservations(entry_reservation_id),
    contingent_authorization_id TEXT NOT NULL UNIQUE
        REFERENCES contingent_protective_authorizations(contingent_authorization_id),
    parent_client_order_id TEXT NOT NULL UNIQUE REFERENCES orders(client_order_id),
    canonical_identity TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    quantity_scale INTEGER NOT NULL CHECK (typeof(quantity_scale) = 'integer' AND quantity_scale BETWEEN 0 AND 8),
    price_scale INTEGER NOT NULL CHECK (typeof(price_scale) = 'integer' AND price_scale BETWEEN 0 AND 8),
    entry_quantity_scaled INTEGER NOT NULL CHECK (typeof(entry_quantity_scaled) = 'integer' AND entry_quantity_scaled BETWEEN 1 AND 4503599627370495),
    entry_limit_price_scaled INTEGER NOT NULL CHECK (typeof(entry_limit_price_scaled) = 'integer' AND entry_limit_price_scaled BETWEEN 1 AND 4503599627370495),
    protective_stop_price_scaled INTEGER NOT NULL CHECK (typeof(protective_stop_price_scaled) = 'integer' AND protective_stop_price_scaled BETWEEN 1 AND 4503599627370495),
    entry_time_in_force TEXT NOT NULL CHECK (entry_time_in_force IN ('day', 'gtc')),
    protective_order_type TEXT NOT NULL CHECK (protective_order_type IN ('stop', 'stop_limit')),
    protective_limit_price_scaled INTEGER CHECK (
        (protective_limit_price_scaled IS NULL AND protective_order_type = 'stop')
        OR (protective_order_type = 'stop_limit'
            AND typeof(protective_limit_price_scaled) = 'integer'
            AND protective_limit_price_scaled BETWEEN 1 AND 4503599627370495)
    ),
    policy_buffer_bps INTEGER NOT NULL
        CHECK (typeof(policy_buffer_bps) = 'integer' AND policy_buffer_bps BETWEEN 1 AND 9999),
    config_policy_schema_version INTEGER NOT NULL
        CHECK (typeof(config_policy_schema_version) = 'integer' AND config_policy_schema_version >= 1),
    config_policy_hash TEXT NOT NULL
        CHECK (length(config_policy_hash) = 64 AND config_policy_hash NOT GLOB '*[^0-9a-f]*'),
    canonical_json TEXT NOT NULL CHECK (json_valid(canonical_json)),
    spec_hash TEXT NOT NULL CHECK (length(spec_hash) = 64 AND spec_hash NOT GLOB '*[^0-9a-f]*'),
    created_at TEXT NOT NULL CHECK (is_canonical_utc_iso(created_at) = 1),
    CHECK (protective_stop_price_scaled < entry_limit_price_scaled),
    CHECK (protective_order_type = 'stop' OR protective_limit_price_scaled < protective_stop_price_scaled),
    CHECK (entry_time_in_force = 'day' OR protective_order_type = 'stop_limit')
)
"""
```

Add the v5 update/delete immutability triggers by copying v2's exact DDL pattern. Add `trg_executable_entry_protective_specs_relationship_shape` with the complete Section 3 predicate list: identity/hash, sealed-table bindings, symbol-derived order/TIF terms, persisted policy fields, and computed protective-limit equality.

Add the two new closures `_make_sqlite_expected_entry_time_in_force_for_symbol`/`_make_sqlite_expected_entry_protective_order_type_for_symbol` (mirroring `_make_sqlite_expected_time_in_force_for_symbol`'s existing shape, built from `resolve_entry_execution_terms` per configured symbol) plus `_EXPECTED_ENTRY_TIME_IN_FORCE_FUNCTION`/`_EXPECTED_ENTRY_PROTECTIVE_ORDER_TYPE_FUNCTION` name constants, and register all six new UDFs inside `register_phase8_execution_sql_functions` (currently starting at line 806): the two entry-shape functions, `phase8_expected_protective_limit_buffer_bps()`, `phase8_expected_config_policy_hash()`, `phase8_expected_config_policy_schema_version()` (all three zero-argument, closed over `build_execution_policy_canonical_content(config_dir=config_dir)`'s result at registration time — this requires `register_phase8_execution_sql_functions` to gain its own `config_dir: Path = DEFAULT_CONFIG_DIR` keyword, threaded from every migration call site), and `phase8_compute_protective_stop_limit_price_scaled(stop_price_scaled, buffer_bps)` (a `conn.create_function` wrapper whose body calls `compute_protective_stop_limit_price_scaled` directly).

`compute_owned_schema_fingerprint_v5` mirrors `compute_owned_schema_fingerprint_v4`'s exact shape, scoped to v5's own table/trigger names. `verify_v5_schema_authority` calls `verify_v4_schema_authority(conn)` first, then v5's own ledger checksum, then the three-way fingerprint match. `migrate_phase8_execution_schema_v5(conn, *, config_dir=DEFAULT_CONFIG_DIR, fail_at=None, now=None)` mirrors `migrate_phase8_execution_schema_v4`'s exact APPLY/NOOP contract (registers UDFs unconditionally first; NOOP branch calls `verify_v5_schema_authority`; APPLY branch calls `verify_v4_schema_authority`, checks no v5 object pre-exists, runs the DDL with `fail_at` seams, runs `PRAGMA foreign_key_check`, computes and compares the fingerprint, commits, returns `"APPLIED"`).

Resolver changes: `ExecutableEntrySubmissionSpec` (line 1003) gains six fields (`entry_time_in_force: str`, `protective_order_type: str`, `protective_limit_price_scaled: int | None`, `policy_buffer_bps: int`, `config_policy_schema_version: int`, `config_policy_hash: str`) and drops `time_in_force: str` (line 1027) — **this dataclass edit is Task 2's own responsibility (it lives in `risk_context_service.py`, not this task's `phase8_execution_schema.py`); do not edit it here.** This task only adds `resolve_expected_entry_execution_terms` as a thin re-export of `resolve_entry_execution_terms` from `store.py`, for `risk_context_service.py` to import in Task 2.

- [ ] **Step 1.8a: Add `compute_protective_stop_limit_price_scaled`, `EXECUTION_POLICY_HASH_SCHEMA_VERSION`, `build_execution_policy_canonical_content`, `build_execution_policy_canonical_content_from_persisted`, `Phase8ExecutionSchemaConfigPolicyError` to `phase8_execution_schema.py`**
- [ ] **Step 1.8b: Add `MIGRATION_VERSION_V5`, `NEW_TABLE_DDL_V5`, `TRIGGER_DDL_V5` (immutability + relationship-shape triggers)**
- [ ] **Step 1.8c: Add the two entry-shape UDF closures/name constants and the three Section-2 UDFs and the compute UDF; register all six inside `register_phase8_execution_sql_functions`, adding its own `config_dir` keyword**
- [ ] **Step 1.8d: Add `compute_owned_schema_fingerprint_v5`, `verify_v5_schema_authority`, `migrate_phase8_execution_schema_v5`, `resolve_expected_entry_execution_terms`**

#### Step 1.9 — Compute and pin `OWNED_SCHEMA_FINGERPRINT_V5`

Run a throwaway scratch script (do not commit it) to compute the real fingerprint from the exact DDL just written:

```powershell
& C:\Projects\TradingBot\.venv\Scripts\python.exe -c "
import sqlite3
from tradebot.execution.admission import phase8_execution_schema as s
from tradebot.execution.admission.schema import init_schema
conn = sqlite3.connect(':memory:')
init_schema(conn)
s.migrate_phase8_execution_schema(conn)
s.migrate_phase8_execution_schema_v2(conn)
s.migrate_phase8_execution_schema_v3(conn)
s.migrate_phase8_execution_schema_v4(conn)
conn.execute('DELETE FROM schema_migrations WHERE migration_version = ?', (s.MIGRATION_VERSION_V5,))
s.NEW_TABLE_DDL_V5 and conn.executescript(s.NEW_TABLE_DDL_V5 + s.TRIGGER_DDL_V5)
print(s.compute_owned_schema_fingerprint_v5(conn))
"
```

(Adjust the script if `migrate_phase8_execution_schema_v5`'s own first-APPLY path already computes and can print the fingerprint before comparing — prefer calling the real migration function once against a fresh in-memory connection and reading `compute_owned_schema_fingerprint_v5(conn)` immediately after, rather than re-running raw DDL by hand.)

- [ ] **Step 1.9a: Run the scratch script and capture the printed hex fingerprint**
- [ ] **Step 1.9b: Paste the scratch command's printed 64-character lowercase hexadecimal result into `OWNED_SCHEMA_FINGERPRINT_V5`**

#### Step 1.10 — GREEN: implement v6 (`oto_expected_child_protective_limits`)

Add `MIGRATION_VERSION_V6`, `_V6_OWNED_TABLE_NAME`, `_V6_OWNED_TRIGGER_NAMES`, `OWNED_SCHEMA_FINGERPRINT_V6` (empty in RED and pinned in Step 1.11), and `compute_owned_schema_fingerprint_v6` in `src/tradebot/execution/admission/store.py`.

```python
MIGRATION_VERSION_V6 = "phase_8_execution_v6"
_V6_OWNED_TABLE_NAME = "oto_expected_child_protective_limits"
_V6_OWNED_TRIGGER_NAMES = (
    "trg_oto_expected_child_protective_limits_immutable_update",
    "trg_oto_expected_child_protective_limits_immutable_delete",
    "trg_oto_expected_child_protective_limits_relationship_shape",
)
OWNED_SCHEMA_FINGERPRINT_V6 = ""


def compute_owned_schema_fingerprint_v6(conn: sqlite3.Connection) -> str:
    """sha256 hex over the live sqlite_master `sql` text of exactly the v6-owned table and its three
    triggers, ordered deterministically -- mirrors every compute_owned_schema_fingerprint_v*'s
    existing shape in phase8_execution_schema.py, scoped to v6's own four object names only, and
    defined here (not phase8_execution_schema.py) so both store.py's own T2a/T2b preflight and
    phase8_execution_schema.py's migration/verifier read the identical function -- no duplicate
    literal, no import cycle."""
    names = (_V6_OWNED_TABLE_NAME, *_V6_OWNED_TRIGGER_NAMES)
    rows = []
    for name in names:
        row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE name = ? ORDER BY type, name", (name,)
        ).fetchone()
        rows.append(row[0] if row else "")
    canonical = "\n".join(rows)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
```

(Add `import hashlib` to `store.py` if not already imported — check first.)

In `phase8_execution_schema.py`, add the v6 DDL (`NEW_TABLE_DDL_V6`, `TRIGGER_DDL_V6` per the design's Section 4 exact SQL for `oto_expected_child_protective_limits` and its three triggers), then `migrate_phase8_execution_schema_v6(conn, *, config_dir=DEFAULT_CONFIG_DIR, fail_at=None, now=None)` and `verify_v6_schema_authority(conn)`, both importing `MIGRATION_VERSION_V6`, `_V6_OWNED_TABLE_NAME`, `_V6_OWNED_TRIGGER_NAMES`, `OWNED_SCHEMA_FINGERPRINT_V6`, `compute_owned_schema_fingerprint_v6` from `store.py` (add `from tradebot.execution.admission.store import (MIGRATION_VERSION_V6, _V6_OWNED_TABLE_NAME, _V6_OWNED_TRIGGER_NAMES, OWNED_SCHEMA_FINGERPRINT_V6, compute_owned_schema_fingerprint_v6)` — verify this does not create a cycle: `store.py` must not import anything from `phase8_execution_schema.py` at module scope; confirm via `grep -n "^from tradebot.execution.admission.phase8_execution_schema\|^import.*phase8_execution_schema" src/tradebot/execution/admission/store.py` returning nothing before this edit).

`migrate_phase8_execution_schema_v6` requires (in order): `MIGRATION_VERSION` (v1) plus `oto_expected_children`/`contingent_protective_authorizations` existing, and `verify_v5_schema_authority(conn)` (wrapped into a new `Phase8ExecutionSchemaV6PrerequisiteError`). It registers UDFs unconditionally via `register_phase8_execution_sql_functions(conn, config_dir=config_dir)` even though v6's own DDL needs no UDF itself. `verify_v6_schema_authority` calls `verify_v5_schema_authority(conn)` first, then the same three-way fingerprint match `compute_owned_schema_fingerprint_v6`/`OWNED_SCHEMA_FINGERPRINT_V6` provide.

- [ ] **Step 1.10a: Add `MIGRATION_VERSION_V6`, `_V6_OWNED_TABLE_NAME`, `_V6_OWNED_TRIGGER_NAMES`, `compute_owned_schema_fingerprint_v6` to `store.py`; confirm no import cycle**
- [ ] **Step 1.10b: Add `NEW_TABLE_DDL_V6`, `TRIGGER_DDL_V6`, `migrate_phase8_execution_schema_v6`, `Phase8ExecutionSchemaV6PrerequisiteError`, `verify_v6_schema_authority` to `phase8_execution_schema.py`, importing the owned-object constants from `store.py`**

#### Step 1.11 — Compute and pin `OWNED_SCHEMA_FINGERPRINT_V6`

Same technique as Step 1.9, scoped to v6:

```powershell
& C:\Projects\TradingBot\.venv\Scripts\python.exe -c "
import sqlite3
from tradebot.execution.admission import phase8_execution_schema as s
from tradebot.execution.admission import store as st
from tradebot.execution.admission.schema import init_schema
conn = sqlite3.connect(':memory:')
init_schema(conn)
s.migrate_phase8_execution_schema(conn)
s.migrate_phase8_execution_schema_v2(conn)
s.migrate_phase8_execution_schema_v3(conn)
s.migrate_phase8_execution_schema_v4(conn)
s.migrate_phase8_execution_schema_v5(conn)
s.migrate_phase8_execution_schema_v6(conn)
print(st.compute_owned_schema_fingerprint_v6(conn))
"
```

- [ ] **Step 1.11a: Run the scratch script and capture the fingerprint**
- [ ] **Step 1.11b: Paste the scratch command's printed 64-character lowercase hexadecimal result into `OWNED_SCHEMA_FINGERPRINT_V6`**

#### Step 1.12 — Fix Slice-1-owned `tests/test_phase8_execution_schema.py` synthetic writer

Add the `execution:` fragment to `_write_settings_yaml` (~line 115) in `tests/test_phase8_execution_schema.py`, matching that helper's existing `symbols_yaml`-parameterized string-building style.

- [ ] **Step 1.12a: Edit `_write_settings_yaml` in `tests/test_phase8_execution_schema.py`**

#### Step 1.13 — GREEN: run the full Slice 1 gate

- [ ] **Step 1.13a: Run the plain gate**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_config.py tests/test_phase8_execution_schema.py tests/test_admission_store.py tests/test_strategy_base.py tests/test_phase5_integration.py -q`
Expected: PASS, 0 failed.

- [ ] **Step 1.13b: Run the optimized-mode gate**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -O -m pytest tests/test_config.py tests/test_phase8_execution_schema.py tests/test_admission_store.py tests/test_strategy_base.py tests/test_phase5_integration.py -q`
Expected: PASS, 0 failed (one expected pytest optimization warning, matching every prior Phase 8 task's own `-O` run).

#### Step 1.14 — Scoped quality gates, then commit

- [ ] **Step 1.14a: Run scoped Ruff on every file this task touched**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m ruff check src/tradebot/core/config.py src/tradebot/execution/admission/store.py src/tradebot/execution/admission/phase8_execution_schema.py tests/test_config.py tests/test_phase8_execution_schema.py tests/test_admission_store.py tests/test_strategy_base.py tests/test_phase5_integration.py`
Expected: `All checks passed!`

- [ ] **Step 1.14b: Run scoped Black `--check` on the same files**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m black --check src/tradebot/core/config.py src/tradebot/execution/admission/store.py src/tradebot/execution/admission/phase8_execution_schema.py tests/test_config.py tests/test_phase8_execution_schema.py tests/test_admission_store.py tests/test_strategy_base.py tests/test_phase5_integration.py`
Expected: `All done!` / no files would be reformatted. If either gate fails, run `python.exe -m ruff check --fix` / `python.exe -m black` on the flagged files, then re-run Steps 1.13a–1.13b (the format/lint fix itself is a code change) before proceeding.

- [ ] **Step 1.14c: Stage every actual changed file, then check the diff for whitespace/EOL problems**

Run: `git add config/settings.yaml src/tradebot/core/config.py src/tradebot/execution/admission/store.py src/tradebot/execution/admission/phase8_execution_schema.py tests/test_config.py tests/test_phase8_execution_schema.py tests/test_admission_store.py tests/test_strategy_base.py tests/test_phase5_integration.py`
Then run `git status` and confirm the staged file list exactly matches this task's own File Structure entry — no unrelated file (e.g. a stray scratch script from Step 1.9/1.11) is staged.
Run: `git diff --check --cached`
Expected: no output, exit code 0 (no trailing-whitespace or conflict-marker problems in the staged diff).

- [ ] **Step 1.14d: Commit and push**

```bash
git commit -m "feat(phase8): standalone v5/v6 execution schema, entry execution-terms resolver, execution config"
git push origin codex/phase-8
```

---

### Task 2: `phase7b_entry_reservation_store` + `RiskContextService` (Slice 2)

**Files:**
- Modify: `src/tradebot/execution/admission/phase7b_entry_reservation_store.py`
- Modify: `src/tradebot/execution/admission/risk_context_service.py`
- Test: `tests/test_risk_context_service.py`
- Test: `tests/test_phase7b_entry_reservation_admission.py`

**Interfaces:**
- Consumes (from Task 1): `store.resolve_entry_execution_terms`, `store.UnsupportedMarketTypeForEntryExecutionError`, `phase8_execution_schema.migrate_phase8_execution_schema_v5`/`_v6`, `phase8_execution_schema.build_execution_policy_canonical_content_from_persisted`.
- Produces (for Tasks 3–5): `Phase7BEntryReservationStore.__init__(conn, config_dir: Path = DEFAULT_CONFIG_DIR)`; `RiskContextService._ensure_schema` running v1→v2→v3→v4→v5→v6 in order; `ExecutableEntrySubmissionSpec` with the six new fields, `time_in_force` removed; a v5-only write path from `evaluate_and_admit_entry`.

#### Step 2.1 — RED: `_resolve_execution_terms` pass-through and `config_dir` threading tests

Add to `tests/test_phase7b_entry_reservation_admission.py`:

```python
def test_admit_reserved_accepts_btc_usd_limit_gtc_entry(tmp_path):
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-btc-limit-gtc"
    trigger_key = "trg-btc-limit-gtc"
    _create_reserved(
        db_path,
        entry_reservation_id=entry_reservation_id,
        trigger_key=trigger_key,
        strategy_id=CRYPTO_STRATEGY_ID,
        symbol=CRYPTO_SYMBOL,
        quantity_scale=8,
    )

    conn = open_connection(db_path)
    record = Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    order_row = conn.execute(
        "SELECT order_type, time_in_force FROM orders WHERE client_order_id = ?",
        (record.claimed_client_order_id,),
    ).fetchone()
    assert order_row["order_type"] == "limit"
    assert order_row["time_in_force"] == "gtc"
    conn.close()


def test_admit_reserved_resolves_execution_terms_from_non_default_config_dir(tmp_path):
    """The equity SPY reservation resolves to crypto limit-GTC terms once
    `config_dir` names a settings.yaml that reclassifies SPY as market_type
    crypto — proving `Phase7BEntryReservationStore.__init__`'s new
    `config_dir` keyword is actually threaded into `_resolve_execution_terms`,
    not read from `DEFAULT_CONFIG_DIR` regardless of the argument."""
    db_path = _migrated_db(tmp_path)
    entry_reservation_id = "er-non-default-config"
    trigger_key = "trg-non-default-config"
    _create_reserved(db_path, entry_reservation_id=entry_reservation_id, trigger_key=trigger_key)

    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "settings.yaml").write_text(
        "environment: paper\ntimezone: UTC\n"
        f"symbols:\n  - symbol: {SYMBOL}\n    market_type: crypto\n"
        "data:\n  provider: alpaca\n  feed_tier: iex\n"
        "logging:\n  level: INFO\n  format: json\n  directory: logs\n  filename: tradebot.log\n"
        "execution:\n  crypto_protective_stop_limit_buffer_bps: 50\n"
    )

    conn = open_connection(db_path)
    record = Phase7BEntryReservationStore(conn, config_dir=config_dir).admit_entry_reservation(
        entry_reservation_id
    )
    order_row = conn.execute(
        "SELECT order_type, time_in_force FROM orders WHERE client_order_id = ?",
        (record.claimed_client_order_id,),
    ).fetchone()
    assert order_row["order_type"] == "limit"
    assert order_row["time_in_force"] == "gtc"  # the tmp_path config reclassifies SPY as crypto
    conn.close()
```

Both tests reuse this file's own real production helpers (`_migrated_db`, `_create_reserved`,
`CRYPTO_STRATEGY_ID`/`CRYPTO_SYMBOL`, `Phase7BEntryReservationStore(conn).admit_entry_reservation(
entry_reservation_id)`) — the same ones `test_btc_usd_reservation_fails_closed_with_no_mutation`
(this file, market-type-boundary section) already exercises. No new fixture is introduced.

- [ ] **Step 2.1a: Write the two tests above into `tests/test_phase7b_entry_reservation_admission.py`, immediately below `test_btc_usd_reservation_fails_closed_with_no_mutation`**
- [ ] **Step 2.1b: Run to verify failure**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_phase7b_entry_reservation_admission.py -k "btc_usd_limit_gtc or non_default_config_dir" -v`
Expected: FAIL — `UnsupportedMarketTypeForAdmissionError` raised for the BTC/USD test (today's equity-only guard still rejects `crypto`); `TypeError: Phase7BEntryReservationStore.__init__() got an unexpected keyword argument 'config_dir'` for the second test.

#### Step 2.2 — GREEN: corrected pass-through wrapper + `config_dir` threading

In `src/tradebot/execution/admission/phase7b_entry_reservation_store.py`, replace `_resolve_execution_terms` (currently line 148, using `_MARKET_TYPE_EXECUTION_TERMS` at line 90):

```python
def _resolve_execution_terms(
    symbol: str, config_dir: Path = DEFAULT_CONFIG_DIR
) -> tuple[str, str]:
    try:
        order_type, time_in_force, _protective_order_type = resolve_entry_execution_terms(
            symbol, config_dir=config_dir
        )
    except UnsupportedMarketTypeForEntryExecutionError as exc:
        raise UnsupportedMarketTypeForAdmissionError(str(exc)) from exc
    return order_type, time_in_force
```

Delete `_MARKET_TYPE_EXECUTION_TERMS` (line 90) — it is fully superseded by `store.MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS`. Add the import: `from tradebot.execution.admission.store import resolve_entry_execution_terms, UnsupportedMarketTypeForEntryExecutionError`.

Change `Phase7BEntryReservationStore.__init__` (line 232), preserving its existing two-line body
(`self._uow = Phase7BUnitOfWork(conn)`, `self._reservations = EntryReservationRepository()`)
unchanged and only adding the new parameter and assignment:

```python
def __init__(self, conn: sqlite3.Connection, config_dir: Path = DEFAULT_CONFIG_DIR) -> None:
    self._uow = Phase7BUnitOfWork(conn)
    self._reservations = EntryReservationRepository()
    self._config_dir = config_dir
```

In `_admit_entry_reservation_using_connection` (line 243), change the call at line 284:

```python
order_type, time_in_force = _resolve_execution_terms(
    reservation_row["symbol"], config_dir=self._config_dir
)
```

- [ ] **Step 2.2a: Rewrite `_resolve_execution_terms` as the pass-through above; delete `_MARKET_TYPE_EXECUTION_TERMS`**
- [ ] **Step 2.2b: Add `config_dir` parameter and `self._config_dir` to `Phase7BEntryReservationStore.__init__`**
- [ ] **Step 2.2c: Thread `config_dir=self._config_dir` into the `_resolve_execution_terms` call site**
- [ ] **Step 2.2d: Run to verify pass**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_phase7b_entry_reservation_admission.py -v`
Expected: PASS, including every pre-existing equity test in the file (the pass-through must not change equity behavior) plus the two new tests.

#### Step 2.3 — RED: `_ensure_schema` v1–v6 ordering test

Add to `tests/test_risk_context_service.py`:

```python
def test_ensure_schema_applies_v1_through_v6_in_order(tmp_path):
    service = RiskContextService.bootstrap(
        db_path=tmp_path / "j.sqlite3", broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
    )
    conn = open_connection(tmp_path / "j.sqlite3")
    service._ensure_schema(conn)
    rows = conn.execute(
        "SELECT migration_version, applied_at FROM schema_migrations "
        "WHERE migration_version LIKE 'phase_8_execution_v%' ORDER BY applied_at"
    ).fetchall()
    versions = [r["migration_version"] for r in rows]
    assert versions == [
        "phase_8_execution_v1",
        "phase_8_execution_v2",
        "phase_8_execution_v3",
        "phase_8_execution_v4",
        "phase_8_execution_v5",
        "phase_8_execution_v6",
    ]
    applied_ats = [r["applied_at"] for r in rows]
    assert applied_ats == sorted(applied_ats)
    # calling twice is idempotent
    service._ensure_schema(conn)
    rows_second = conn.execute(
        "SELECT COUNT(*) AS n FROM schema_migrations WHERE migration_version LIKE 'phase_8_execution_v%'"
    ).fetchone()
    assert rows_second["n"] == 6
```

Import and use the v1 `MIGRATION_VERSION` constant from `phase8_execution_schema.py`; do not duplicate the string literal.

- [ ] **Step 2.3a: Read the actual `MIGRATION_VERSION` (v1) string constant in `phase8_execution_schema.py`**
- [ ] **Step 2.3b: Write the test above into `tests/test_risk_context_service.py`, using the file's real fixture name**
- [ ] **Step 2.3c: Run to verify failure**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_risk_context_service.py -k ensure_schema_applies_v1_through_v6 -v`
Expected: FAIL — `versions` only contains v1/v2 today (`_ensure_schema` at line 1517 calls only `migrate_phase8_execution_schema`/`_v2`).

#### Step 2.4 — GREEN: extend `_ensure_schema` with v3–v6, thread `config_dir`

In `src/tradebot/execution/admission/risk_context_service.py`, extend `_ensure_schema` (line 1517) immediately after its existing `migrate_phase8_execution_schema_v2(conn)` call:

```python
phase8_execution_schema.migrate_phase8_execution_schema_v3(conn)
phase8_execution_schema.migrate_phase8_execution_schema_v4(conn)
phase8_execution_schema.migrate_phase8_execution_schema_v5(conn, config_dir=self._config_dir)
phase8_execution_schema.migrate_phase8_execution_schema_v6(conn, config_dir=self._config_dir)
```

(`self._config_dir` already exists on `RiskContextService` per line 1465 — reuse it, do not add a second config-dir attribute.)

- [ ] **Step 2.4a: Add the four migration calls to `_ensure_schema`**
- [ ] **Step 2.4b: Run to verify pass**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_risk_context_service.py -k ensure_schema_applies_v1_through_v6 -v`
Expected: PASS.

#### Step 2.5 — RED: `ExecutableEntrySubmissionSpec` new fields + v5 persistence test

Add these two exact tests to `TestExecutableEntrySpecPersistenceAndResolver`, using the class's existing `_admit` helper and `self._trigger_key(signal)`:

```python
def test_v5_write_failure_rolls_back_the_same_begin_immediate_unit(self, tmp_path, monkeypatch):
    db_path, service, signal, source_bar = self._ready_service(tmp_path)
    writer = rcs._persist_executable_entry_protective_spec_using_connection
    monkeypatch.setattr(
        rcs,
        "_persist_executable_entry_protective_spec_using_connection",
        lambda *args, **kwargs: writer(*args, **kwargs, fail_at="after_v5_insert"),
    )
    before = self._snapshot_admission_unit(db_path)
    with pytest.raises(RuntimeError, match="forced v5 write failure"):
        self._admit(service, signal, source_bar)
    assert self._snapshot_admission_unit(db_path) == before

def test_fresh_and_replayed_v5_admission_never_write_v2(self, tmp_path):
    db_path, service, signal, source_bar = self._ready_service(tmp_path)
    self._admit(service, signal, source_bar)
    self._admit(service, signal, source_bar)
    conn = open_connection(db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM executable_entry_specs").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM executable_entry_protective_specs").fetchone()[0] == 1
    finally:
        conn.close()
```

Define `_ready_service`, `_admit`, and `_snapshot_admission_unit` in that class by extracting the exact setup and admission call from its existing `test_admitted_entry_persists_exact_evidence`. `_snapshot_admission_unit` returns `SELECT * ORDER BY rowid` tuples for `risk_evaluation_attempts`, `admission_verdicts`, `entry_reservations`, `contingent_protective_authorizations`, `orders`, `executable_entry_specs`, and `executable_entry_protective_specs`. The production writer gains a keyword-only `fail_at: str | None = None`; immediately after its real v5 INSERT, `fail_at == "after_v5_insert"` raises `RuntimeError("forced v5 write failure")`. The wrapper above therefore exercises the real INSERT inside the real admission `BEGIN IMMEDIATE` before forcing rollback.

Add to `tests/test_risk_context_service.py`, inside `TestExecutableEntrySpecPersistenceAndResolver`
(the class that already owns `_trigger_key`, `_initialize_anchors`, `RiskContextService.bootstrap`,
and `rcs.resolve_executable_entry_submission_spec` — read `test_admitted_entry_persists_exact_evidence`,
line 3360, immediately above this insertion point, to confirm the exact fixture/assertion style before
writing). `evaluate_and_admit_entry` returns an admission *verdict* (`outcome`, `entry_reservation_id`,
`contingent_authorization_id`, `candidate_symbol`, `verdict_hash` — see `test_happy_path_admits_a_real_gld_entry`,
line 484), not the persisted spec; the spec itself is read back via the real module-level resolver
`rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)` (line 3675), where `rcs` is this
file's existing `import tradebot.execution.admission.risk_context_service as rcs` alias and `trigger_key`
comes from `self._trigger_key(signal)`:

```python
    def test_evaluate_and_admit_entry_persists_v5_protective_spec_for_equity(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()  # defaults to strategy_id="gld_trend_following", symbol="GLD"
        verdict = service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert verdict.outcome == "ADMITTED"

        trigger_key = self._trigger_key(signal)
        spec = rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)
        assert spec.entry_time_in_force == "day"
        assert spec.protective_order_type == "stop"
        assert spec.protective_limit_price_scaled is None
        assert spec.policy_buffer_bps >= 1
        assert spec.config_policy_schema_version == 1

        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT * FROM executable_entry_protective_specs WHERE trigger_key = ?",
                (trigger_key,),
            ).fetchone()
            assert row is not None
            legacy_row = conn.execute(
                "SELECT * FROM executable_entry_specs WHERE trigger_key = ?", (trigger_key,)
            ).fetchone()
            assert legacy_row is None  # v2 receives no new writes from this design onward
        finally:
            conn.close()

    def test_evaluate_and_admit_entry_persists_v5_protective_spec_for_btc_usd(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal(strategy_id="btc_momentum_breakout", symbol="BTC/USD")
        verdict = service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(symbol="BTC/USD"),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert verdict.outcome == "ADMITTED"

        trigger_key = self._trigger_key(signal)
        spec = rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)
        assert spec.entry_time_in_force == "gtc"
        assert spec.protective_order_type == "stop_limit"
        assert spec.protective_limit_price_scaled is not None
        assert spec.protective_limit_price_scaled < spec.protective_stop_price_scaled
```

`_signal`/`_bar` are this file's existing module-level factories (lines 187/204) — `_signal(**overrides)`
and `_bar(**overrides)` both merge `overrides` over their equity-GLD defaults, so passing
`symbol="BTC/USD"` alone is sufficient; `_bar`'s own default `symbol="GLD"` must be overridden too,
since `evaluate_and_admit_entry` validates `signal.symbol == source_bar.symbol`. Before writing the
BTC/USD test, confirm `config/settings.yaml`'s committed `symbols:` list actually maps `BTC/USD` to
Assert the committed BTC/USD configuration has `market_type: crypto` and strategy `btc_momentum_breakout`.

- [ ] **Step 2.5a: Confirm the real `evaluate_and_admit_entry`/`resolve_executable_entry_submission_spec` signatures above against `risk_context_service.py` and confirm BTC/USD's configured `strategy_id` against `config/settings.yaml`**
- [ ] **Step 2.5b: Write the two tests above into `TestExecutableEntrySpecPersistenceAndResolver` in `tests/test_risk_context_service.py`**
- [ ] **Step 2.5c: Run to verify failure**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_risk_context_service.py -k persists_v5_protective_spec -v`
Expected: FAIL — `AttributeError` on `spec.entry_time_in_force`/`spec.protective_order_type` (the spec still only has the v2 `time_in_force` field and no protective fields); `executable_entry_protective_specs` row is `None` (nothing writes it yet, so `row is None`, failing the `assert row is not None` first).

#### Step 2.6 — GREEN: implement the v5 resolver/writer, extend `ExecutableEntrySubmissionSpec`

In `risk_context_service.py`, change `ExecutableEntrySubmissionSpec` (line 1003): remove `time_in_force: str` (line 1027), add `entry_time_in_force: str`, `protective_order_type: str`, `protective_limit_price_scaled: int | None`, `policy_buffer_bps: int`, `config_policy_schema_version: int`, `config_policy_hash: str`. Rename `_CanonicalExecutableEntrySpecPayload` (line 1033) to `_CanonicalExecutableEntryProtectiveSpecPayload`, reconstructed against `executable_entry_protective_specs`'s columns with the corresponding domain checks (`entry_time_in_force: Literal["day", "gtc"]`, `protective_order_type: Literal["stop", "stop_limit"]`, `policy_buffer_bps: int` bounded 1–9999, NULL-iff-stop rule for `protective_limit_price_scaled`).

Replace the v2 writer and call site with a v5 writer. It resolves entry terms, persists policy canonical content for every row, computes a limit only for STOP_LIMIT, includes every v5 column in the canonical hash, and inserts into `executable_entry_protective_specs`.

Historical-row authentication: the resolver (`_row_to_executable_entry_spec`/`_resolve_executable_entry_spec_using_connection`, renamed to their `_protective_spec` equivalents) calls `phase8_execution_schema.build_execution_policy_canonical_content_from_persisted(row["policy_buffer_bps"], row["config_policy_schema_version"])` and compares against `row["config_policy_hash"]`, raising `ExecutableEntrySpecSchemaAuthorityError` on mismatch. `SELECT * FROM executable_entry_protective_specs WHERE trigger_key = ?` replaces the v2 query, no join to v2.

Add `MissingExecutableEntryProtectiveSpecError` (same fail-closed family as `ExecutableEntrySpecSchemaAuthorityError`), raised when an otherwise-ADMITTED trigger has no v5 row.

- [ ] **Step 2.6a: Change `ExecutableEntrySubmissionSpec`'s fields (remove `time_in_force`, add the six new fields)**
- [ ] **Step 2.6b: Rename and extend `_CanonicalExecutableEntrySpecPayload` → `_CanonicalExecutableEntryProtectiveSpecPayload`**
- [ ] **Step 2.6c: Replace `_persist_executable_entry_spec_using_connection` with the v5 writer described above**
- [ ] **Step 2.6d: Rename the resolver methods to their `_protective_spec` equivalents; add historical-row hash authentication and `MissingExecutableEntryProtectiveSpecError`**
- [ ] **Step 2.6e: Run to verify pass**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_risk_context_service.py -k persists_v5_protective_spec -v`
Expected: PASS for both tests.

#### Step 2.7 — Fix the `Phase7BEntryReservationStore` construction call site

In `risk_context_service.py`, change `_admit_reserved_entry_using_connection`'s construction (line ~2170):

```python
entry_store = Phase7BEntryReservationStore(conn, config_dir=self._config_dir)
```

- [ ] **Step 2.7a: Edit the construction call site**

#### Step 2.8 — GREEN: run the full Slice 2 gate

- [ ] **Step 2.8a: Run the plain gate**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_risk_context_service.py tests/test_phase7b_entry_reservation_admission.py -q`
Expected: PASS, 0 failed.

- [ ] **Step 2.8b: Run the optimized-mode gate**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -O -m pytest tests/test_risk_context_service.py tests/test_phase7b_entry_reservation_admission.py -q`
Expected: PASS, 0 failed.

- [ ] **Step 2.8c: Re-run Task 1's gate to confirm no regression**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_config.py tests/test_phase8_execution_schema.py tests/test_admission_store.py tests/test_strategy_base.py tests/test_phase5_integration.py -q`
Expected: PASS, 0 failed.

#### Step 2.9 — Scoped quality gates, then commit

- [ ] **Step 2.9a: Ruff** — Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m ruff check src/tradebot/execution/admission/phase7b_entry_reservation_store.py src/tradebot/execution/admission/risk_context_service.py tests/test_risk_context_service.py tests/test_phase7b_entry_reservation_admission.py` — Expected: `All checks passed!`
- [ ] **Step 2.9b: Black `--check`** — Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m black --check src/tradebot/execution/admission/phase7b_entry_reservation_store.py src/tradebot/execution/admission/risk_context_service.py tests/test_risk_context_service.py tests/test_phase7b_entry_reservation_admission.py` — Expected: `All done!`. On failure of either gate, fix and re-run Step 2.8's gates before continuing.
- [ ] **Step 2.9c: Stage, verify file list, `git diff --check --cached`**

```bash
git add src/tradebot/execution/admission/phase7b_entry_reservation_store.py src/tradebot/execution/admission/risk_context_service.py tests/test_risk_context_service.py tests/test_phase7b_entry_reservation_admission.py
git status
git diff --check --cached
```
Expected: staged file list matches this task's File Structure entry exactly; `git diff --check --cached` produces no output.

- [ ] **Step 2.9d: Commit and push**

```bash
git commit -m "feat(phase8): Phase 7B genuinely admits crypto entries; RiskContextService writes standalone v5 protective specs"
git push origin codex/phase-8
```

---

### Task 3: Model + `AdmissionStore` + `OtoSubmitter`/`OtoOrderPort` T2a-T2b (Slice 3)

**Files:**
- Modify: `src/tradebot/execution/admission/models.py`
- Modify: `src/tradebot/execution/oto_submitter.py`
- Modify: `src/tradebot/execution/admission/store.py`
- Test: `tests/test_oto_submitter.py`
- Test: `tests/test_admission_store.py`
- Test: `tests/test_oto_protection_store.py`
- Modify (constructor-argument-only, `limit_price=None`): `tests/phase7b_admission_testkit.py`, `tests/test_phase8_execution_schema.py`, `tests/test_phase7b_entry_reservation_admission.py`, `tests/backtest/test_execution.py`
- Test (re-run, not modified further here): `tests/test_phase8_execution_schema.py`, `tests/test_phase7b_entry_reservation_admission.py`, `tests/backtest/test_execution.py`

**Interfaces:**
- Consumes (from Tasks 1–2): `store.resolve_entry_execution_terms`, `store.MIGRATION_VERSION_V6`/`_V6_OWNED_TABLE_NAME`/`_V6_OWNED_TRIGGER_NAMES`/`OWNED_SCHEMA_FINGERPRINT_V6`/`compute_owned_schema_fingerprint_v6`, `store.T2aBindingViolationError`/`AdmissionRowMissingError` (already exist), the v5/v6 tables written by `RiskContextService`.
- Produces (for Task 4): `ExpectedChildSpec.limit_price: int | None`, `ResolvedChildEvidence.limit_price: int | None`, the explicit `OtoOrderPort.submit_oto` signature in Step 3.7, and `OtoSubmitter.submit` with `protective_order_type: str` and `protective_limit_price: int | None`.

#### Step 3.1 — RED: `models.py` required-but-nullable `limit_price`

Add to `tests/test_admission_store.py`, which already constructs `ExpectedChildSpec` directly:

```python
def test_expected_child_spec_requires_limit_price_argument():
    with pytest.raises(ValidationError):
        ExpectedChildSpec(
            parent_client_order_id="y",
            symbol="SPY",
            side="sell",
            max_quantity=100,
            quantity_scale=0,
            stop_price=1000,
            price_scale=2,
            order_type="stop",
            time_in_force="day",
            # limit_price intentionally omitted
        )


def test_expected_child_spec_accepts_explicit_none_limit_price():
    spec = ExpectedChildSpec(
        parent_client_order_id="y",
        symbol="SPY",
        side="sell",
        max_quantity=100,
        quantity_scale=0,
        stop_price=1000,
        price_scale=2,
        order_type="stop",
        time_in_force="day",
        limit_price=None,
    )
    assert spec.limit_price is None
```

`ExpectedChildSpec` (`src/tradebot/execution/admission/models.py:19`), verified against the checked-out file, currently has exactly these fields: `parent_client_order_id`, `symbol`, `side`, `max_quantity`, `quantity_scale`, `stop_price`, `price_scale`, `order_type`, and `time_in_force` — **no** `expected_child_spec_id` and **no** `contingent_authorization_id` field exists on this model (those are `AdmissionStore.t2a_presubmit_admission`'s own return value and one of its own separate keyword arguments, respectively — never fields of `ExpectedChildSpec` itself; a prior draft of this plan wrongly passed both into this constructor, which `pydantic`'s default `extra="ignore"` on this model would have silently swallowed rather than erroring, masking the mistake). The two calls above deliberately provide every existing required field, none else. Add the new required field after `order_type` in both production models and add it at every construction call.

- [ ] **Step 3.1a: Write the two tests above into `tests/test_admission_store.py` exactly as shown**
- [ ] **Step 3.1c: Run to verify failure**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_admission_store.py -k expected_child_spec_requires_limit_price -v`
Expected: FAIL — the first test currently succeeds without error (no `limit_price` field exists yet to require), so this assertion inverts: today's construction with no `limit_price` field silently works. Confirm the RED state is "construction succeeds when it should raise" before proceeding (if the test file doesn't yet import `ValidationError`/`pytest`, add those imports).

#### Step 3.2 — GREEN: add `limit_price` to `models.py`

In `src/tradebot/execution/admission/models.py`, add to both `ExpectedChildSpec` (line 19) and `ResolvedChildEvidence` (line 37):

```python
    limit_price: int | None
```

(No `= None` default — pydantic then requires the argument at every call site regardless of nullability.) Place it immediately after the existing `order_type: str` field in each class, matching the field's own scale (`price_scale`, already present on both models).

- [ ] **Step 3.2a: Add `limit_price: int | None` to `ExpectedChildSpec`**
- [ ] **Step 3.2b: Add `limit_price: int | None` to `ResolvedChildEvidence`**
- [ ] **Step 3.2c: Run to verify pass**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_admission_store.py -k expected_child_spec -v`
Expected: PASS for the two new tests. Expect many other pre-existing tests in this run to now fail with `pydantic.ValidationError: limit_price Field required` — this is the blast radius Step 3.3 fixes.

#### Step 3.3 — Constructor-argument-only fixups across every caller (`limit_price=None`)

Run `grep -rln "ExpectedChildSpec(\|ResolvedChildEvidence(" tests` to get the exhaustive, current caller list — do not trust a hardcoded list from the design doc without re-running this grep. Add `limit_price=None` (or `limit_price=<int>` where a test's own narrative already implies a stop_limit shape — default to `None` for every pre-existing equity-path construction) to every call in:

- `tests/test_oto_submitter.py` — also update its fake `OtoOrderPort.submit_oto` implementation to accept the two new keyword parameters from Step 3.5 (`child_order_type`, `child_limit_price`), and every existing equity-path call site to pass `child_order_type="stop", child_limit_price=None` explicitly.
- `tests/test_admission_store.py`
- `tests/phase7b_admission_testkit.py` (shared fixture module, not itself pytest-collected — no separate gate needed, exercised via the two files above).
- `tests/test_oto_protection_store.py`
- `tests/test_phase7b_entry_reservation_admission.py`
- `tests/test_phase8_execution_schema.py`
- `tests/backtest/test_execution.py`

- [ ] **Step 3.3a: Run `grep -rln "ExpectedChildSpec(\|ResolvedChildEvidence(" tests` and confirm the file list above is complete/current**
- [ ] **Step 3.3b: Add `limit_price=None` to every `ExpectedChildSpec` and `ResolvedChildEvidence` construction across all files found**
- [ ] **Step 3.3c: Update `tests/test_oto_submitter.py`'s fake `OtoOrderPort.submit_oto` and its equity-path call sites for the two new keyword parameters (implemented in Step 3.5)**

#### Step 3.4 — RED: `AdmissionStore` limit-price economics + v6 companion tests

Add the two transaction-boundary tests below to `tests/test_admission_store.py`; both use the exact `_t2a_kwargs(case)` helper defined in this task:

```python
def test_t2a_companion_insert_failure_rolls_back_oec_and_companion(tmp_path, monkeypatch):
    case = phase7b_v5_admission_case(tmp_path)
    case.admit("trg-1")
    _migrate_phase8_v1_through_v6(open_connection(case.db_path))
    monkeypatch.setattr(AdmissionStore, "_insert_oto_expected_child_protective_limit", _raise_companion_failure)
    with pytest.raises(RuntimeError, match="forced companion failure"):
        case.store.t2a_presubmit_admission(**_t2a_kwargs(case))
    conn = open_connection(case.db_path)
    try:
        parent = case.primary.parent_client_order_id
        assert conn.execute("SELECT COUNT(*) FROM oto_expected_children WHERE parent_client_order_id=?", (parent,)).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM oto_expected_child_protective_limits WHERE parent_client_order_id=?", (parent,)).fetchone()[0] == 0
    finally:
        conn.close()

def test_oto_port_second_connection_write_commits_while_rpc_is_in_flight(tmp_path):
    case = phase7b_v5_admission_case(tmp_path)
    case.admit("trg-1")
    port = _SecondConnectionWritingOtoPort(case.db_path)
    OtoSubmitter(port, case.store).submit(**_submit_kwargs(case))
    conn = open_connection(case.db_path)
    try:
        assert conn.execute("SELECT probe FROM oto_port_rpc_probe").fetchone()[0] == "committed"
    finally:
        conn.close()
```

Define `_raise_companion_failure` as a static function that raises `RuntimeError("forced companion failure")`. Define standalone `_SecondConnectionWritingOtoPort` in `tests/test_admission_store.py` with both `OtoOrderPort` methods. Its `submit_oto` opens `sqlite3.connect(self._db_path)`, creates `oto_port_rpc_probe`, inserts `"committed"`, commits, closes, and returns an `OtoParentSubmissionResult` containing a fully constructed `ResolvedChildEvidence`; `recover_oto` returns that same stored result. This proves T2a committed before the RPC and no SQLite transaction spans it.

Use the existing `phase7b_v5_admission_case(tmp_path)` factory. Its `case.admit("trg-1")` performs the real schema/intake/T1/claim sequence; `case.primary.expected_child` is the exact claimed-SPY child spec. Define these exact local helpers in `tests/test_admission_store.py`:

```python
def _t2a_kwargs(case, **overrides):
    """Returns a fresh kwargs dict for `case.store.t2a_presubmit_admission` every call --
    never a shared/module-level dict -- so a caller can safely override `expected_child` (or any
    other keyword) via `overrides` without ever expanding `**_t2a_kwargs(case)` and then also
    passing that same keyword a second time (that combination raises
    `TypeError: t2a_presubmit_admission got multiple values for one keyword`)."""
    identity = case.primary
    kwargs = {
        "entry_reservation_id": identity.entry_reservation_id,
        "contingent_authorization_id": identity.contingent_authorization_id,
        "parent_client_order_id": identity.parent_client_order_id,
        "canonical_identity": identity.canonical_identity,
        "strategy_id": identity.strategy_id,
        "symbol": identity.symbol,
        "quantity": 100.0,
        "limit_price": 10.0,
        "time_in_force": "day",
        "expected_child": identity.expected_child,
    }
    kwargs.update(overrides)
    return kwargs

def _replace_expected_child(child, **updates):
    return child.model_copy(update=updates)
```

Every fresh/replay T2a test calls `case.store.t2a_presubmit_admission(**_t2a_kwargs(case))`; a changed child uses `case.store.t2a_presubmit_admission(**_t2a_kwargs(case, expected_child=_replace_expected_child(case.primary.expected_child, **updates)))` — a single `**` expansion of the already-overridden dict, never a `**_t2a_kwargs(case)` expansion followed by a second explicit `expected_child=` keyword (that exact combination is a `TypeError`, since `expected_child` would then be supplied twice). For the existing SPY fixture, use the concrete hostile values `max_quantity=999999`, `quantity_scale=7`, `stop_price=1`, `time_in_force="gtc"`, `symbol="QQQ"`, and `order_type="stop_limit"` (each passed as its own single-field `updates` case to `_replace_expected_child`, one hostile field mutated per test — never multiple hostile fields in the same call, so each test isolates exactly one binding check). Insert only the needed v6 migrations after the existing Phase 7B factory setup, through a test-local `_migrate_phase8_v1_through_v6(conn)` that calls the six named Phase 8 migration functions (`migrate_phase8_execution_schema`, `_v2`, `_v3`, `_v4`, `_v5`, `_v6`) in order.

- [ ] **Step 3.4a: Add the two helpers above and `_migrate_phase8_v1_through_v6(conn)` to `tests/test_admission_store.py`**
- [ ] **Step 3.4b: Add tests for stop/stop-limit limit-price shape, missing/forged/coordinated-drift v6 authority, exact replay, conflicting limit replay, missing companion row, and each six-field hostile OEC mutation using the exact T2a call above**
- [ ] **Step 3.4c: Run to verify failure**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_admission_store.py tests/test_oto_submitter.py -k "stop_limit_child or v6_schema or hostile_oec or replay_detects or replay_accepts or replay_raises_on_oec or companion_insert_failure or second_connection_write" -v`
Expected: FAIL — `TypeError` on `AdmissionStore.__init__`'s missing `config_dir` keyword, `ImportError`/`NameError` on `V6CompanionSchemaAuthorityMissingError`/`V6CompanionSchemaAuthorityDriftError`/`AdmissionStore._verify_oec_binds_to_v5`, and `T2aBindingViolationError` not raised where it should be (today's `store.py` has no v6 preflight, no limit-price economics check, no OEC-binds-to-v5 re-verification).

#### Step 3.5 — GREEN: implement `store.py`'s Section 4/5 additions

In `src/tradebot/execution/admission/store.py`:

1. `AdmissionStore.__init__` (line 226) gains `config_dir: Path = DEFAULT_CONFIG_DIR`, stored as `self._config_dir`.
2. Add `V6CompanionSchemaAuthorityMissingError`, `V6CompanionSchemaAuthorityDriftError` (both `T2aBindingViolationError` subclasses) and `_require_v6_companion_schema_authority(conn)` per the design's Section 4 exact implementation (three-way live/ledger/source-pinned check against `MIGRATION_VERSION_V6`/`_V6_OWNED_TABLE_NAME`/`_V6_OWNED_TRIGGER_NAMES`/`OWNED_SCHEMA_FINGERPRINT_V6`/`compute_owned_schema_fingerprint_v6`, all already defined in this same file per Task 1).
3. Add `AdmissionStore._verify_oec_binds_to_v5(conn, *, parent_client_order_id)` as a `@staticmethod`, per the design's Section 4 exact SQL join and mismatch-dict implementation, raising `AdmissionRowMissingError` when no v5 row exists and `T2aBindingViolationError` on any bound-field disagreement (including the `companion_protective_order_type`/`companion_limit_price` comparison only when a companion row already exists).
4. `t2a_presubmit_admission`'s `_unit_of_work` (line 230) calls `_require_v6_companion_schema_authority(conn)` once at its very top, before either the replay-detection or fresh-insert branch.
5. `_require_expected_child_binds_to_cpa` (line 1608): change `expected_child["order_type"] != "stop"` (line 1686) to resolve `expected_protective_order_type` via `resolve_entry_execution_terms(symbol, config_dir=self._config_dir)[2]` and compare against that instead of the hardcoded `"stop"`. Add the limit-price economics check gated on `expected_protective_order_type == "stop_limit"` per the design's Section 5 exact code block (using `AdmissionStore._require_finite_positive_at_scale`, already defined at line 1501, and comparing against `real_stop_price`, already computed nearby per line 1711).
6. `_require_parent_order_terms_agree` (line 1528): change the `time_in_force != _EQUITY_OTO_TIME_IN_FORCE` check (line 1594) to compare against `resolve_entry_execution_terms(symbol, config_dir=self._config_dir)[1]` instead.
7. Add `_insert_oto_expected_child_protective_limit(conn, *, expected_child_spec_id, parent_client_order_id, protective_order_type, protective_limit_price_scaled)` as the single companion INSERT seam. Immediately after `_insert_oto_expected_children_row(conn, expected_child=expected_child)`, call `_verify_oec_binds_to_v5(conn, parent_client_order_id=expected_child.parent_client_order_id)`, compare `order_type`, `stop_price`, and `price_scale` to `expected_child`, then call that helper with the exact four companion values. The rollback RED monkeypatches this named helper after the OEC INSERT.
8. `_require_t2a_replay_matches_persisted` (line 905): first line becomes a call to `_verify_oec_binds_to_v5`; its `existing_expected` query becomes the `LEFT JOIN`-based query from the design's Section 5 (against `oto_expected_child_protective_limits`); on `expected_protective_order_type IS NULL`, raise `AdmissionRowMissingError` (never adopt/backfill); its comparison loop gains `limit_price`.
9. `t2b_response_ingestion` calls `_require_v6_companion_schema_authority(conn)` then `_verify_oec_binds_to_v5(conn, parent_client_order_id=parent_client_order_id)` at its top; its initial query becomes the `INNER JOIN` form of the replay query. `_spec_mismatch` gains the `limit_price` comparison; `_materialized_child_mismatch` joins `orders.limit_price`.

- [ ] **Step 3.5a: Add `config_dir` to `AdmissionStore.__init__`**
- [ ] **Step 3.5b: Add `V6CompanionSchemaAuthorityMissingError`, `V6CompanionSchemaAuthorityDriftError`, `_require_v6_companion_schema_authority`**
- [ ] **Step 3.5c: Add `AdmissionStore._verify_oec_binds_to_v5`**
- [ ] **Step 3.5d: Call `_require_v6_companion_schema_authority` at the top of `t2a_presubmit_admission`'s `_unit_of_work`**
- [ ] **Step 3.5e: Replace the hardcoded `"stop"`/`_EQUITY_OTO_TIME_IN_FORCE` checks in `_require_expected_child_binds_to_cpa`/`_require_parent_order_terms_agree` with `resolve_entry_execution_terms`-derived values; add the limit-price economics check**
- [ ] **Step 3.5f: Call `_verify_oec_binds_to_v5` and insert the four-column companion row after the OEC insert in the fresh-T2a path**
- [ ] **Step 3.5g: Extend `_require_t2a_replay_matches_persisted` with the `_verify_oec_binds_to_v5` call, the `LEFT JOIN` query, and the `limit_price` comparison**
- [ ] **Step 3.5h: Call `_require_v6_companion_schema_authority` and `_verify_oec_binds_to_v5` at the top of `t2b_response_ingestion`; extend `_spec_mismatch`/`_materialized_child_mismatch` with `limit_price`**
- [ ] **Step 3.5i: Run to verify pass**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_admission_store.py -v`
Expected: PASS for every test in the file, including every pre-existing equity test (the `_EQUITY_OTO_TIME_IN_FORCE`-based checks must produce identical behavior for equity once routed through `resolve_entry_execution_terms`).

Delete `_EQUITY_OTO_TIME_IN_FORCE` (line 71) once Step 3.5's edits confirm no remaining reference to it in `store.py` (`grep -n "_EQUITY_OTO_TIME_IN_FORCE" src/tradebot/execution/admission/store.py` returns nothing outside its own now-removed definition).

- [ ] **Step 3.5j: Delete `_EQUITY_OTO_TIME_IN_FORCE` once no reference remains**

#### Step 3.6 — RED: `OtoOrderPort`/`OtoSubmitter` port-threading tests

Add to `tests/test_oto_submitter.py`, reusing its existing `_FakeOtoPort`, `_submit_kwargs`, and `phase7b_v5_admission_case` helpers:

```python
def test_submit_threads_protective_order_type_and_limit_price_for_stop_limit(tmp_path):
    case = phase7b_v5_admission_case(tmp_path)
    _admit(case)
    port = _FakeOtoPort()
    submitter = OtoSubmitter(port, case.store)
    result = submitter.submit(
        **_submit_kwargs(case),
        protective_order_type="stop_limit",
        protective_limit_price=895000,
    )
    assert result.outcome is T2bIngestionOutcome.RESOLVED
    assert port.submit_calls[-1]["child_order_type"] == "stop_limit"
    assert port.submit_calls[-1]["child_limit_price"] == 8950.0


def test_submit_stop_child_passes_none_child_limit_price(tmp_path):
    case = phase7b_v5_admission_case(tmp_path)
    _admit(case)
    port = _FakeOtoPort()
    submitter = OtoSubmitter(port, case.store)
    result = submitter.submit(
        **_submit_kwargs(case),
        protective_order_type="stop",
        protective_limit_price=None,
    )
    assert result.outcome is T2bIngestionOutcome.RESOLVED
    assert port.submit_calls[-1]["child_order_type"] == "stop"
    assert port.submit_calls[-1]["child_limit_price"] is None
```

- [ ] **Step 3.6a: Extend `_FakeOtoPort.submit_oto` to preserve `child_order_type` and `child_limit_price` in its returned `ResolvedChildEvidence`**
- [ ] **Step 3.6b: Write the two tests above exactly as shown**
- [ ] **Step 3.6c: Run to verify failure**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_oto_submitter.py -k "threads_protective_order_type or stop_child_passes_none" -v`
Expected: FAIL — `TypeError: submit() got an unexpected keyword argument 'protective_order_type'`.

#### Step 3.7 — GREEN: implement port/submitter threading

In `src/tradebot/execution/oto_submitter.py`:

```python
class OtoOrderPort(Protocol):
    def submit_oto(
        self,
        *,
        client_order_id: str,
        symbol: str,
        quantity: float,
        limit_price: float,
        time_in_force: str,
        stop_price: float,
        child_order_type: str,
        child_limit_price: float | None,
    ) -> OtoParentSubmissionResult:
        raise NotImplementedError
```

`OtoSubmitter.submit` gains `protective_order_type: str` and `protective_limit_price: int | None`, converts the latter with `float(from_scaled_int(protective_limit_price, price_scale))` when non-null, builds `ExpectedChildSpec` with `order_type=protective_order_type` and `limit_price=protective_limit_price`, and forwards both child keywords to `self._port.submit_oto`.

- [ ] **Step 3.7a: Extend `OtoOrderPort.submit_oto`'s signature**
- [ ] **Step 3.7b: Extend `OtoSubmitter.submit`'s signature and body, removing the hardcoded `order_type="stop"`**
- [ ] **Step 3.7c: Run to verify pass**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_oto_submitter.py -v`
Expected: PASS for every test in the file.

#### Step 3.8 — GREEN: run the full Slice 3 gate

- [ ] **Step 3.8a: Run the plain gate**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_oto_submitter.py tests/test_admission_store.py tests/test_oto_protection_store.py tests/test_phase8_execution_schema.py tests/test_phase7b_entry_reservation_admission.py tests/backtest/test_execution.py -q`
Expected: PASS, 0 failed (`tests/backtest/test_execution.py` may still be failing pre-existing tests unrelated to this change only if Task 4 hasn't landed yet — since Task 3 only touched this file's `ExpectedChildSpec`/`ResolvedChildEvidence` constructor calls, not its own STOP_LIMIT logic, this run should be fully green already).

- [ ] **Step 3.8b: Run the optimized-mode gate**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -O -m pytest tests/test_oto_submitter.py tests/test_admission_store.py tests/test_oto_protection_store.py tests/test_phase8_execution_schema.py tests/test_phase7b_entry_reservation_admission.py tests/backtest/test_execution.py -q`
Expected: PASS, 0 failed.

- [ ] **Step 3.8c: Re-run Tasks 1–2's gates to confirm no regression**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_config.py tests/test_strategy_base.py tests/test_phase5_integration.py tests/test_risk_context_service.py -q`
Expected: PASS, 0 failed.

#### Step 3.9 — Scoped quality gates, then commit

- [ ] **Step 3.9a: Ruff** — Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m ruff check src/tradebot/execution/admission/models.py src/tradebot/execution/oto_submitter.py src/tradebot/execution/admission/store.py tests/test_oto_submitter.py tests/test_admission_store.py tests/test_oto_protection_store.py tests/test_phase8_execution_schema.py tests/test_phase7b_entry_reservation_admission.py tests/backtest/test_execution.py tests/phase7b_admission_testkit.py` — Expected: `All checks passed!`
- [ ] **Step 3.9b: Black `--check`** — Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m black --check src/tradebot/execution/admission/models.py src/tradebot/execution/oto_submitter.py src/tradebot/execution/admission/store.py tests/test_oto_submitter.py tests/test_admission_store.py tests/test_oto_protection_store.py tests/test_phase8_execution_schema.py tests/test_phase7b_entry_reservation_admission.py tests/backtest/test_execution.py tests/phase7b_admission_testkit.py` — Expected: `All done!`. On failure, fix and re-run Step 3.8's gates before continuing.
- [ ] **Step 3.9c: Stage, verify file list, `git diff --check --cached`**

```bash
git add src/tradebot/execution/admission/models.py src/tradebot/execution/oto_submitter.py src/tradebot/execution/admission/store.py tests/test_oto_submitter.py tests/test_admission_store.py tests/test_oto_protection_store.py tests/test_phase8_execution_schema.py tests/test_phase7b_entry_reservation_admission.py tests/backtest/test_execution.py tests/phase7b_admission_testkit.py
git status
git diff --check --cached
```
Expected: staged file list matches this task's File Structure entry exactly; `git diff --check --cached` produces no output.

- [ ] **Step 3.9d: Commit and push**

```bash
git commit -m "feat(phase8): AdmissionStore/OtoSubmitter carry and authenticate protective child shape end to end"
git push origin codex/phase-8
```

---

### Task 4: Simulator STOP_LIMIT support + replacement (Slice 4)

**Files:**
- Modify: `src/tradebot/backtest/execution.py`
- Test: `tests/backtest/test_execution.py`
- Test (read-only assertion updates, only if order-type enumeration exists there): `tests/test_architecture_boundaries.py`

**Interfaces:**
- Consumes (from Task 3): `ExpectedChildSpec`/`ResolvedChildEvidence` with `limit_price: int | None`.
- Produces (for Task 5): `SimulatedExecutionHandler.submit_oto` with the explicit `child_order_type` and `child_limit_price` signature from Task 3; `SimulatedExecutionHandler.submit`/`replace_protection` accepting `OrderType.STOP_LIMIT`.

#### Step 4.1 — RED: pre-mutation BUY STOP_LIMIT rejection + shape validation

Add to `tests/backtest/test_execution.py` (match the file's existing `submit`-rejection test style — e.g. its existing STOP-shape-rejection test — exactly):

These two tests are written to assert on the **new, specific rejection message** Step 4.2's `elif instruction.order_type is OrderType.STOP_LIMIT:` block will raise — never the generic
`f"submit: unsupported order_type {instruction.order_type!r}"` message `submit` (`src/tradebot/backtest/execution.py:404`) already raises for every currently-unsupported type today. Asserting only `pytest.raises(ValueError)` here would be vacuous: `OrderType.STOP_LIMIT` is already rejected by that pre-existing generic branch before this task starts, so a bare `pytest.raises(ValueError)` would pass unchanged both before and after Step 4.2's edit, proving nothing about the new shape-guard code. Matching the new message text is what makes the RED→GREEN transition real.

```python
def test_submit_rejects_buy_stop_limit_pre_mutation():
    handler = _handler()
    instruction = _instruction(
        order_type=OrderType.STOP_LIMIT, side=OrderSide.BUY, stop_price=100.0, limit_price=99.0
    )
    with pytest.raises(ValueError, match="STOP_LIMIT is only implemented for SELL"):
        handler.submit(instruction)
    assert handler.get_order("instr-1") is None
    assert handler.list_open_orders() == []


def test_submit_rejects_stop_limit_missing_stop_or_limit_price():
    handler = _handler()
    missing_limit = _instruction(
        order_type=OrderType.STOP_LIMIT, side=OrderSide.SELL, stop_price=100.0, limit_price=None
    )
    with pytest.raises(
        ValueError, match="a STOP_LIMIT order requires exactly stop_price and limit_price"
    ):
        handler.submit(missing_limit)
    assert handler.get_order("instr-1") is None
    assert handler.list_open_orders() == []
```

- [ ] **Step 4.1a: Read the file's existing STOP-shape-rejection test to match fixture/assertion style**
- [ ] **Step 4.1b: Write the two tests above**
- [ ] **Step 4.1c: Run to verify failure**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/backtest/test_execution.py -k "rejects_buy_stop_limit or missing_stop_or_limit_price" -v`
Expected: FAIL — today, both instructions are rejected by the pre-existing generic `f"submit: unsupported order_type {instruction.order_type!r}"` branch (line 404), so `pytest.raises(ValueError, match="STOP_LIMIT is only implemented for SELL")` / `match="a STOP_LIMIT order requires exactly stop_price and limit_price"` both fail with `Regex pattern did not match` — a real failure distinct from "no exception raised," proving these tests discriminate the new guard from the old generic rejection.

#### Step 4.2 — GREEN: add `OrderType.STOP_LIMIT` support + pre-mutation guard

In `src/tradebot/backtest/execution.py`:

```python
_SUPPORTED_ORDER_TYPES = (OrderType.MARKET, OrderType.LIMIT, OrderType.STOP, OrderType.STOP_LIMIT)
```

In `submit` (line 377), after the existing `elif instruction.order_type is OrderType.STOP:` block (line 420), add:

```python
elif instruction.order_type is OrderType.STOP_LIMIT:
    if instruction.stop_price is None or instruction.limit_price is None:
        raise ValueError(
            "submit: a STOP_LIMIT order requires exactly stop_price and limit_price"
        )
    if instruction.side is not OrderSide.SELL:
        raise ValueError("submit: STOP_LIMIT is only implemented for SELL")
```

- [ ] **Step 4.2a: Add `OrderType.STOP_LIMIT` to `_SUPPORTED_ORDER_TYPES`**
- [ ] **Step 4.2b: Add the pre-mutation `elif` block to `submit`**
- [ ] **Step 4.2c: Run to verify pass**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/backtest/test_execution.py -k "rejects_buy_stop_limit or missing_stop_or_limit_price" -v`
Expected: PASS for both tests.

#### Step 4.3 — RED: persistent activation, conservative OHLC sequencing, post-cost limit enforcement

Add to `tests/backtest/test_execution.py`:

```python
def test_stop_limit_activates_same_bar_when_open_below_stop_and_fills_at_close_if_close_above_limit():
    handler = _handler()
    instruction = _instruction(
        order_type=OrderType.STOP_LIMIT, side=OrderSide.SELL, stop_price=100.0, limit_price=98.0,
        parent_instruction_id="parent-1", source_bar_end=T0,
    )
    handler.submit(instruction)
    bar = _bar(start=T0, end=T1, open_=99, high=99.5, low=97, close=99, volume=1000)
    results = handler.on_bar(bar)
    assert len(results) == 1
    assert results[0].fill.price >= 98.0


def test_stop_limit_activates_intrabar_no_fill_when_close_below_limit():
    handler = _handler()
    instruction = _instruction(
        order_type=OrderType.STOP_LIMIT, side=OrderSide.SELL, stop_price=100.0, limit_price=98.0,
        parent_instruction_id="parent-1", source_bar_end=T0,
    )
    handler.submit(instruction)
    bar = _bar(start=T0, end=T1, open_=101, high=101, low=99, close=97, volume=1000)
    results = handler.on_bar(bar)
    assert results == ()
    next_bar = _bar(start=T1, end=T2, open_=97, high=99, low=96, close=96, volume=1000)
    next_results = handler.on_bar(next_bar)
    assert next_results == ()  # high never reached back up to limit


def test_stop_limit_sell_fill_never_realizes_below_limit_price_after_cost_model():
    handler = _handler(cost_model=_real_cost_model())
    instruction = _instruction(
        instruction_id="stop-limit-1", parent_instruction_id="parent-1",
        order_type=OrderType.STOP_LIMIT, side=OrderSide.SELL,
        stop_price=100.0, limit_price=99.9, source_bar_end=T0,
    )
    handler.submit(instruction)
    bar = _bar(start=T0, end=T1, open_=99.9, high=99.9, low=99.9, close=99.9, volume=1000)
    results = handler.on_bar(bar)
    assert results == ()  # cost-adjusted SELL price would be below the 99.9 limit


def test_stop_limit_activation_state_commits_atomically_with_bar():
    handler = _handler()
    handler.submit(_instruction(instruction_id="parent-1", source_bar_end=T0))
    handler.submit(_instruction(
        instruction_id="stop-limit-1", parent_instruction_id="parent-1",
        side=OrderSide.SELL, order_type=OrderType.STOP_LIMIT,
        stop_price=95.0, limit_price=90.0, source_bar_end=T0,
    ))
    before = dict(handler._stop_limit_activated)
    with pytest.raises(ValueError):
        handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=94, close=94, volume=0))
    assert handler._stop_limit_activated == before
```

Use the exact helpers `_handler`, `_instruction`, `_bar`, and `_real_cost_model` already defined in this test module. The fourth test follows `test_failed_fill_atomically_leaves_no_order_or_ledger_mutation` and asserts that the staged STOP_LIMIT activation map does not commit.

- [ ] **Step 4.3a: Read the file's existing STOP fill/gap/OHLC and preflight-rejection test fixtures**
- [ ] **Step 4.3b: Write the four tests above (completing the fourth with a concrete preflight-rejection scenario), using the real fixture API**
- [ ] **Step 4.3c: Run to verify failure**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/backtest/test_execution.py -k stop_limit -v`
Expected: FAIL — `_reference_price` has no `OrderType.STOP_LIMIT` branch yet, so these either raise or silently fall through to `None`/incorrect reference prices.

#### Step 4.4 — GREEN: implement persistent activation, `_reference_price`, post-cost check, `on_bar` staging

In `src/tradebot/backtest/execution.py`:

1. Add `self._stop_limit_activated: dict[str, bool] = {}` to `__init__` beside the other handler state maps.
2. `_reference_price` (`src/tradebot/backtest/execution.py:182`) currently has the signature `(order: Order, bar: Bar) -> Decimal | None`, with exactly one call site (`src/tradebot/backtest/execution.py:1364`, inside `_plan_fill_one`). To avoid a branch-dependent scalar/tuple return contract (one shape for `MARKET`/`LIMIT`/`STOP`, a different shape for `STOP_LIMIT`), this task changes `_reference_price` to **one uniform signature for every order type**, updating its single caller to match:

```python
def _reference_price(order: Order, bar: Bar, *, activated: bool = False) -> tuple[Decimal | None, bool]:
    """The pessimistic-cost-adjustment-free reference price for `order` against `bar`, or `None` if
    `order` does not trigger on this bar at all, paired with the STOP_LIMIT activation state that
    resulted (always `False` for every non-STOP_LIMIT order type -- ignored by every caller for those
    types, but always present, so every order_type branch returns the identical `(price, activated)`
    shape and no caller ever unpacks a different arity depending on order_type)."""
    open_ = Decimal(str(bar.open))
    if order.order_type is OrderType.MARKET:
        return open_, False
    high = Decimal(str(bar.high))
    low = Decimal(str(bar.low))
    if order.order_type is OrderType.LIMIT:
        limit = Decimal(str(order.limit_price))
        if order.side is OrderSide.BUY:
            return (min(limit, open_) if low <= limit else None), False
        return (max(limit, open_) if high >= limit else None), False
    if order.order_type is OrderType.STOP:
        stop = Decimal(str(order.stop_price))
        if order.side is OrderSide.SELL:
            return (min(stop, open_) if low <= stop else None), False
        return (max(stop, open_) if high >= stop else None), False
    if order.order_type is OrderType.STOP_LIMIT:
        stop = Decimal(str(order.stop_price))
        limit = Decimal(str(order.limit_price))
        if activated:
            return (max(limit, open_) if high >= limit else None), True
        if open_ <= stop:
            return (max(limit, open_) if high >= limit else None), True
        if low <= stop:
            close_ = Decimal(str(bar.close))
            return (max(limit, close_) if close_ >= limit else None), True
        return None, False
    raise ValueError(f"_reference_price: unsupported order_type {order.order_type!r}")
```

Add a RED test to `tests/backtest/test_execution.py` proving the uniform contract before this GREEN step, alongside the fixture-style tests already read in Step 4.1a:

```python
def test_reference_price_returns_uniform_price_activated_tuple_for_every_supported_order_type():
    bar = _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100, volume=1000)
    for order_type, side, kwargs in (
        (OrderType.MARKET, OrderSide.BUY, {}),
        (OrderType.LIMIT, OrderSide.BUY, {"limit_price": 100.0}),
        (OrderType.STOP, OrderSide.SELL, {"stop_price": 100.0}),
        (OrderType.STOP_LIMIT, OrderSide.SELL, {"stop_price": 100.0, "limit_price": 99.0}),
    ):
        order = _order(order_type=order_type, side=side, **kwargs)
        result = _reference_price(order, bar)
        assert isinstance(result, tuple)
        assert len(result) == 2
        price, activated = result
        assert isinstance(activated, bool)
```

(`_order` is this file's own existing `Order`-construction helper; use it or the file's real equivalent — confirm the exact name during Step 4.1a's read-through, do not invent a second one.) Run `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/backtest/test_execution.py -k reference_price_returns_uniform -v` first; Expected: FAIL — today `_reference_price(order, bar)` returns a bare `Decimal | None` for `MARKET`/`LIMIT`/`STOP` (not a tuple), so `len(result)` raises `TypeError: object of type 'decimal.Decimal' has no len()` (or `NoneType has no len()`) before this branch exists.

3. `on_bar`'s Phase 1 (line 1239) gains `pending_stop_limit_activated = dict(self._stop_limit_activated)`, threaded into `_plan_fill_one` (line 1338) as a new keyword parameter; `_plan_fill_one`'s return type widens to `tuple[_FillPlan | None, Decimal, bool]` (third element: the order's `activated` value from the now-uniform `_reference_price` return — `False` for every non-STOP_LIMIT order, never `None`); Phase 1's loop writes `pending_stop_limit_activated[client_order_id] = activated` unconditionally for every order (a no-op write for non-STOP_LIMIT orders, since `self._stop_limit_activated` is never read for those). Phase 2, after `preflight_bar` succeeds, gains `self._stop_limit_activated.update(pending_stop_limit_activated)`. Every existing call site that unpacks `_reference_price(order, bar)`'s result as a bare price must be updated to unpack `price, _activated = _reference_price(order, bar)` instead — `_plan_fill_one`'s own call at line 1364 is this function's only such call site (confirmed above), so no other file requires a matching update.
4. In `_plan_fill_one`, immediately after computing `execution_price`, for `order.order_type is OrderType.STOP_LIMIT`:

```python
if order.order_type is OrderType.STOP_LIMIT and execution_price < Decimal(str(order.limit_price)):
    return None, Decimal(0), activated
```

5. `submit_oto` (line 1040) gains required `child_order_type: str, child_limit_price: float | None` keyword parameters: `"stop"` requires `child_limit_price is None` (child built as today, `OrderType.STOP`, no `limit_price`); `"stop_limit"` requires `child_limit_price` positive, exact-at-`price_scale`, strictly below `stop_price` (child built as `OrderType.STOP_LIMIT` with both `stop_price`/`limit_price` set, and `self._stop_limit_activated[child_client_order_id] = False` initialized at submission). `ResolvedChildEvidence`'s `order_type`/`limit_price` mirror the real values; the existing replay-match comparison gains `existing.child.order_type == child_order_type` and (when applicable) a `limit_price` equality check.
6. `replace_protection` (line 651): the `child_evidence.order_type != "stop"` / `target.order_type is not OrderType.STOP` checks become membership checks against `{"stop", "stop_limit"}`, both sides required to be the same one; for a `stop_limit` target, add `to_scaled_int(Decimal(str(target.limit_price)), child_evidence.price_scale, RoundingDirection.FLOOR) != child_evidence.limit_price` failing closed exactly like the existing stop-price parity check. The replacement is always a standalone MARKET SELL matching the target's own `time_in_force` regardless of `order_type`; if the target is `activated=True`, `replace_protection` still cancels/replaces it, leaving `self._stop_limit_activated` stale-but-inert for the canceled id.
7. `submit`'s parent-linked-child guard changes from `instruction.order_type is not OrderType.STOP` to `instruction.order_type not in (OrderType.STOP, OrderType.STOP_LIMIT)`, and, for `STOP_LIMIT`, requires `instruction.limit_price is not None`.

- [ ] **Step 4.4a: Add `self._stop_limit_activated` to `__init__`**
- [ ] **Step 4.4a2: Write `test_reference_price_returns_uniform_price_activated_tuple_for_every_supported_order_type` and confirm it fails as described**
- [ ] **Step 4.4b: Rewrite `_reference_price` to the uniform `(order, bar, *, activated=False) -> tuple[Decimal | None, bool]` signature above (all four order-type branches); update its one call site (line 1364) to unpack the tuple**
- [ ] **Step 4.4c: Thread `pending_stop_limit_activated` through `on_bar`'s Phase 1/Phase 2 and `_plan_fill_one`'s widened return**
- [ ] **Step 4.4d: Add the post-cost limit-enforcement check to `_plan_fill_one`**
- [ ] **Step 4.4e: Extend `submit_oto` with `child_order_type`/`child_limit_price`**
- [ ] **Step 4.4f: Extend `replace_protection` for the `stop`/`stop_limit` membership check and limit-price parity**
- [ ] **Step 4.4g: Extend `submit`'s parent-linked-child guard for `STOP_LIMIT`**
- [ ] **Step 4.4h: Run to verify pass**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/backtest/test_execution.py -v`
Expected: PASS for every test in the file, including every pre-existing plain-STOP/equity test (no behavior change for `OrderType.STOP`).

#### Step 4.5 — Read-only check: `tests/test_architecture_boundaries.py`

Run `grep -n "STOP\|_SUPPORTED_ORDER_TYPES\|OrderType" tests/test_architecture_boundaries.py`. If this file enumerates supported order types as a literal list/tuple, update that one assertion to include `OrderType.STOP_LIMIT`; otherwise make no change to this file.

- [ ] **Step 4.5a: Grep the file; update the enumeration only if one exists**

#### Step 4.6 — GREEN: run the full Slice 4 gate

- [ ] **Step 4.6a: Run the optimized-mode gate first (per the design's own gate ordering for this slice)**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -O -m pytest tests/backtest/test_execution.py tests/test_architecture_boundaries.py -q`
Expected: PASS, 0 failed.

- [ ] **Step 4.6b: Run the plain-mode gate**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/backtest/test_execution.py tests/test_architecture_boundaries.py -q`
Expected: PASS, 0 failed.

- [ ] **Step 4.6c: Re-run Task 3's gate to confirm no regression**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_oto_submitter.py tests/test_admission_store.py tests/test_oto_protection_store.py -q`
Expected: PASS, 0 failed.

#### Step 4.7 — Scoped quality gates, then commit

- [ ] **Step 4.7a: Ruff** — Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m ruff check src/tradebot/backtest/execution.py tests/backtest/test_execution.py tests/test_architecture_boundaries.py` — Expected: `All checks passed!`
- [ ] **Step 4.7b: Black `--check`** — Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m black --check src/tradebot/backtest/execution.py tests/backtest/test_execution.py tests/test_architecture_boundaries.py` — Expected: `All done!`. On failure, fix and re-run Step 4.6's gates before continuing.
- [ ] **Step 4.7c: Stage, verify file list, `git diff --check --cached`**

```bash
git add src/tradebot/backtest/execution.py tests/backtest/test_execution.py tests/test_architecture_boundaries.py
git status
git diff --check --cached
```
Expected: staged file list matches this task's File Structure entry exactly (only `tests/test_architecture_boundaries.py` if Step 4.5 actually changed it); `git diff --check --cached` produces no output.

- [ ] **Step 4.7d: Commit and push**

```bash
git commit -m "feat(phase8): SimulatedExecutionHandler supports SELL STOP_LIMIT protective children"
git push origin codex/phase-8
```

---

### Task 5: Combined component-level all-five synthetic integration test (Slice 5)

**Files:**
- Create: `tests/backtest/test_all_five_entry_protection_e2e.py`

**Interfaces:**
- Consumes (from Tasks 1–4): `RiskContextService`, `AdmissionStore`, `OtoSubmitter`, `SimulatedExecutionHandler` — all constructed directly, wired through the real `OtoOrderPort` protocol, exactly as `tests/backtest/test_execution.py` and `tests/test_risk_context_service.py` already construct their own fixtures individually.
- Produces: nothing consumed by a later task — this is the terminal slice of this plan.

#### Step 5.0 — Confirm every real name/signature this task depends on

Before writing anything, re-verify (do not trust the earlier design/plan drafts, which named a
resolver that does not exist):

- [ ] **Step 5.0a:** `grep -n "^def resolve_executable_entry_submission_spec\|^def resolve_executable_entry" src/tradebot/execution/admission/risk_context_service.py` — the **only** public read-only resolver is `resolve_executable_entry_submission_spec(db_path, trigger_key: str) -> ExecutableEntrySubmissionSpec` (`risk_context_service.py:1321`). There is no `resolve_executable_entry_protective_spec` anywhere in the codebase; never reference that name.
- [ ] **Step 5.0b:** `grep -n "class ExecutableEntrySubmissionSpec" -A 40 src/tradebot/execution/admission/risk_context_service.py` and confirm the exact field names to build `_submission_kwargs_from_spec` against (expected, per Task 2 Step 2.6 and the v5 DDL columns Task 1 Step 1.8 defines: `trigger_key`, `entry_reservation_id`, `contingent_authorization_id`, `parent_client_order_id`, `canonical_identity`, `strategy_id`, `symbol`, `quantity_scale`, `price_scale`, `entry_quantity_scaled`, `entry_limit_price_scaled`, `protective_stop_price_scaled`, `entry_time_in_force`, `protective_order_type`, `protective_limit_price_scaled`, `policy_buffer_bps`, `config_policy_schema_version`, `config_policy_hash`) — if the real dataclass disagrees with any name above, use the real name.
- [ ] **Step 5.0c:** `grep -n "^def __init__\|^    def bootstrap\|_reset_for_testing" src/tradebot/execution/admission/risk_context_service.py` — confirm `RiskContextService` is a **process-wide singleton** (`bootstrap` raises `RiskContextServiceAlreadyBootstrappedError` on a second call; `_reset_for_testing()` is the only way to bootstrap again). `tests/test_risk_context_service.py:298-302` already uses an `autouse=True` fixture that calls `RiskContextService._reset_for_testing()` both before and after every test — this new file needs the identical autouse fixture, or the second of this task's five parametrized-symbol test runs raises `RiskContextServiceAlreadyBootstrappedError` instead of exercising anything.
- [ ] **Step 5.0d:** `grep -n "symbol:" config/strategies/*.yaml` — confirms the committed, canonical symbol→strategy_id mapping: `SPY`→`spy_mean_reversion`, `QQQ`→`qqq_mean_reversion`, `GLD`→`gld_trend_following`, `USO`→`uso_trend_following`, `BTC/USD`→`btc_momentum_breakout` (file stem = `strategy_id`, matching how `tests/test_risk_context_service.py`'s own `_signal`/`config/strategies/*.yaml`-derived fixtures already use these five names). A single hardcoded `strategy_id` for every symbol (e.g. `"gld_trend_following"` used for all five) is wrong for four of the five symbols and is not used anywhere in this rebuilt task.
- [ ] **Step 5.0e:** Run `rg -n "^class Signal|^class Bar|^def _signal|^def _bar|^def _handler|^def _instruction|^class _FakeBroker|^class _FakeAtrProvider" src/tradebot/core/models.py tests/backtest/test_execution.py tests/test_risk_context_service.py`; define this file's own helpers inline from those exact signatures and defaults. Never import another test module.

#### Step 5.1 — RED: write the combined all-five test

Create `tests/backtest/test_all_five_entry_protection_e2e.py`. Define every local helper in that file from the exact source signatures named in Step 5.0e. Use one explicit `sqlite3.connect(db_path)` reader with `row_factory = sqlite3.Row` for keyed v5-row assertions.

```python
import sqlite3
from datetime import timedelta
from decimal import Decimal

import pytest

from tradebot.backtest.execution import SimulatedExecutionHandler
from tradebot.backtest.models import BacktestConfig
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.execution.admission.risk_context_service import (
    RiskContextService,
    resolve_executable_entry_submission_spec,
)
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.admission.phase8_execution_schema import (
    build_execution_policy_canonical_content_from_persisted,
    compute_protective_stop_limit_price_scaled,
)
from tradebot.execution.oto_submitter import OtoSubmitter

# Step 5.0e names the exact real production imports (Signal, Bar, a real cost model, a real
# BrokerEvidenceSource/AtrEvidenceSource fake pair) this file's own _signal/_bar/_zero_cost_model/
# _FakeBroker/_FakeAtrProvider helpers below are built from -- confirm every constructor field
# against the grep in Step 5.0e before filling these in; every helper here is a real, fully-defined
# function in this file, never a bare name with no body.

_SYMBOL_TO_STRATEGY_ID = {
    "SPY": "spy_mean_reversion",
    "QQQ": "qqq_mean_reversion",
    "GLD": "gld_trend_following",
    "USO": "uso_trend_following",
    "BTC/USD": "btc_momentum_breakout",
}
"""The committed config/strategies/*.yaml symbol->strategy_id mapping (Step 5.0d) -- never a single
hardcoded strategy_id reused across all five symbols; each symbol's admission below uses its own
real, configured strategy_id."""


@pytest.fixture(autouse=True)
def _reset_risk_context_service_singleton():
    """RiskContextService.bootstrap is a process-wide singleton (Step 5.0c) -- without this reset,
    the second of this file's five parametrized-symbol runs raises
    RiskContextServiceAlreadyBootstrappedError instead of exercising anything."""
    RiskContextService._reset_for_testing()
    yield
    RiskContextService._reset_for_testing()


class _SimulatedOtoPort:
    """Adapts SimulatedExecutionHandler to the OtoOrderPort protocol OtoSubmitter depends on --
    the same shared boundary any future paper/live handler implements, per the design's Section 6."""

    def __init__(self, handler: SimulatedExecutionHandler) -> None:
        self._handler = handler

    def submit_oto(self, **kwargs):
        return self._handler.submit_oto(**kwargs)

    def recover_oto(self, *, client_order_id: str):
        return self._handler.recover_oto(client_order_id=client_order_id)


@pytest.fixture
def all_five_fixture(tmp_path):
    db_path = tmp_path / "journal.sqlite3"
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    strategy_by_client_order_id: dict[str, str] = {}
    ledger = PortfolioLedger(BacktestConfig(starting_cash=Decimal("100000")))
    handler = SimulatedExecutionHandler(
        ledger, _zero_cost_model(), strategy_by_client_order_id.get,
        {"SPY": 6, "QQQ": 6, "GLD": 6, "USO": 6, "BTC/USD": 6},
        {"SPY": 2, "QQQ": 2, "GLD": 2, "USO": 2, "BTC/USD": 2},
    )
    risk_service = RiskContextService.bootstrap(
        db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider(),
        clock=lambda: BAR_END,
    )
    risk_service._ensure_schema(conn)
    admission_store = AdmissionStore(db_path)
    oto_submitter = OtoSubmitter(port=_SimulatedOtoPort(handler), store=admission_store)
    return {
        "conn": conn,
        "handler": handler,
        "risk_service": risk_service,
        "admission_store": admission_store,
        "oto_submitter": oto_submitter,
        "strategy_by_client_order_id": strategy_by_client_order_id,
    }


def _admit_and_submit(fixture, symbol: str):
    """Admits `symbol`'s ENTER_LONG signal, resolves its persisted v5 spec via the one real public
    resolver (`resolve_executable_entry_submission_spec` -- Step 5.0a), registers the resulting
    parent client_order_id against its own real strategy_id so `SimulatedExecutionHandler`'s
    `strategy_resolver` callback resolves correctly (canonical per-symbol mapping, Step 5.0d/`_SYMBOL_TO_STRATEGY_ID`),
    then submits through `OtoSubmitter`. Returns `(spec, submission)`."""
    strategy_id = _SYMBOL_TO_STRATEGY_ID[symbol]
    verdict = fixture["risk_service"].evaluate_and_admit_entry(
        signal=_signal(strategy_id=strategy_id, symbol=symbol),
        source_bar=_bar(symbol=symbol),
        economic_expiry_at=BAR_END + timedelta(minutes=2),
        entry_reservation_expires_at=BAR_END + timedelta(minutes=1),
        evaluated_at=BAR_END,
        ownership_token=f"e2e-{symbol}",
    )
    assert verdict.outcome == "ADMITTED"
    spec = resolve_executable_entry_submission_spec(fixture["risk_service"]._db_path, verdict.trigger_key)
    fixture["strategy_by_client_order_id"][spec.parent_client_order_id] = strategy_id
    submission = fixture["oto_submitter"].submit(
        entry_reservation_id=spec.entry_reservation_id,
        contingent_authorization_id=spec.contingent_authorization_id,
        parent_client_order_id=spec.parent_client_order_id,
        canonical_identity=spec.canonical_identity,
        strategy_id=spec.strategy_id,
        symbol=spec.symbol,
        quantity=spec.entry_quantity_scaled,
        limit_price=spec.entry_limit_price_scaled,
        stop_price=spec.protective_stop_price_scaled,
        time_in_force=spec.entry_time_in_force,
        quantity_scale=spec.quantity_scale,
        price_scale=spec.price_scale,
        protective_order_type=spec.protective_order_type,
        protective_limit_price=spec.protective_limit_price_scaled,
    )
    return spec, submission


@pytest.mark.parametrize(
    "symbol,market_type",
    [("SPY", "equity"), ("QQQ", "equity"), ("GLD", "equity"), ("USO", "equity"), ("BTC/USD", "crypto")],
)
def test_all_five_symbols_admit_and_submit_correctly_shaped_entry(all_five_fixture, symbol, market_type):
    spec, submission = _admit_and_submit(all_five_fixture, symbol)
    assert submission.outcome is T2bIngestionOutcome.RESOLVED
    parent = all_five_fixture["handler"].get_order(spec.parent_client_order_id)
    child = all_five_fixture["handler"].get_order(f"{spec.parent_client_order_id}-oto-stop")
    assert parent.client_order_id == spec.parent_client_order_id
    assert parent.symbol == spec.symbol == symbol
    assert parent.side is OrderSide.BUY
    assert parent.order_type is OrderType.LIMIT
    assert parent.time_in_force.value == spec.entry_time_in_force
    assert parent.quantity == from_scaled_int(spec.entry_quantity_scaled, spec.quantity_scale)
    assert parent.limit_price == from_scaled_int(spec.entry_limit_price_scaled, spec.price_scale)
    assert parent.broker_order_id is not None
    assert child.symbol == parent.symbol
    assert child.side is OrderSide.SELL
    assert child.time_in_force is parent.time_in_force
    assert child.quantity == parent.quantity
    assert child.stop_price == from_scaled_int(spec.protective_stop_price_scaled, spec.price_scale)
    assert child.broker_order_id is not None
    if market_type == "equity":
        assert spec.entry_time_in_force == "day"
        assert spec.protective_order_type == "stop"
        assert spec.protective_limit_price_scaled is None
    else:
        assert spec.entry_time_in_force == "gtc"
        assert spec.protective_order_type == "stop_limit"
        assert spec.protective_limit_price_scaled is not None
        assert spec.protective_limit_price_scaled < spec.protective_stop_price_scaled
        assert child.order_type is OrderType.STOP_LIMIT
        assert child.limit_price == from_scaled_int(spec.protective_limit_price_scaled, spec.price_scale)
    if market_type == "equity":
        assert child.order_type is OrderType.STOP
        assert child.limit_price is None


def test_equity_symbols_persist_the_pre_change_stop_shape_with_no_protective_limit(all_five_fixture):
    """Component-level shape proof for the four equity symbols -- **not** a byte-identical-artifact
    claim (this plan is component-only; no gateway/engine wiring exists to produce a full production
    artifact to diff against). Confirms only the two economically-load-bearing fields Task 1-4 change:
    entry_time_in_force stays 'day' and protective_order_type stays 'stop' with no protective limit,
    for every equity symbol."""
    for symbol in ("SPY", "QQQ", "GLD", "USO"):
        spec, _submission = _admit_and_submit(all_five_fixture, symbol)
        assert spec.entry_time_in_force == "day"
        assert spec.protective_order_type == "stop"
        assert spec.protective_limit_price_scaled is None


def test_btc_usd_admitted_economics_match_compute_function_exactly(all_five_fixture):
    spec, _submission = _admit_and_submit(all_five_fixture, "BTC/USD")
    expected_limit = compute_protective_stop_limit_price_scaled(
        spec.protective_stop_price_scaled, spec.policy_buffer_bps
    )
    assert spec.protective_limit_price_scaled == expected_limit  # integer equality, never float

    row = all_five_fixture["conn"].execute(
        "SELECT config_policy_hash, policy_buffer_bps, config_policy_schema_version "
        "FROM executable_entry_protective_specs WHERE trigger_key = ?",
        (spec.trigger_key,),
    ).fetchone()
    _, recomputed_hash = build_execution_policy_canonical_content_from_persisted(
        row["policy_buffer_bps"], row["config_policy_schema_version"]
    )
    assert recomputed_hash == row["config_policy_hash"]
```

Define `_zero_cost_model`, `_FakeBroker`, `_FakeAtrProvider`, `_signal`, `_bar`, and `BAR_END` in this new test module, above `_reset_risk_context_service_singleton`. Each is a full, self-contained definition — never a bare reference to a name defined only in another test file — built from the exact real constructor signatures confirmed in Step 5.0e (`Signal`, `Bar`, `CompositeCostModel`, the `BrokerEvidenceSource`/`AtrEvidenceSource` protocols `RiskContextService.bootstrap` requires). Do not import `tests.backtest.test_execution` or `tests.test_risk_context_service` — this codebase's `tests/` tree has no shared conftest fixture for these particular objects, and importing one test module from another is not an established pattern here (confirm via `grep -rn "^from tests\.\|^import tests\." tests/` before writing, per Step 5.0e).

A `replace_protection`-for-all-five test is out of scope for this rebuilt Task 5: `replace_protection` is exercised end-to-end for both `stop` and `stop_limit` shapes already, directly against `SimulatedExecutionHandler`, in Task 4's own gate (`tests/backtest/test_execution.py`, Step 4.3/4.4); duplicating that coverage through the full admission stack here would test Task 4's own logic a second time rather than the cross-layer wiring this component-level slice exists to prove, so it is dropped from this task rather than rebuilt with an invented fixture.

- [ ] **Step 5.1a: Complete Step 5.0's five confirmations**
- [ ] **Step 5.1b: Write `tests/backtest/test_all_five_entry_protection_e2e.py` with every helper above fully defined and the four tests shown**
- [ ] **Step 5.1c: Run to verify failure or immediate pass-through of individually-already-working pieces**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/backtest/test_all_five_entry_protection_e2e.py -v`
Expected: FAIL only on the new all-five assertions before their owning Task 1–4 implementation lands; imports and constructor calls are already exact per Step 5.0's confirmations.

#### Step 5.2 — GREEN: fix any integration-only gaps surfaced by the combined test

If Step 5.1's test run surfaces a genuine integration gap not covered by Tasks 1–4's own unit/component tests (e.g., a keyword mismatch between `OtoSubmitter.submit`'s signature and what `RiskContextService`'s v5 spec fields actually supply), fix it at its true source file (not by special-casing this test) and re-run.

- [ ] **Step 5.2a: Diagnose any failing assertion against its true source (Task 1–4 file), not by adding a workaround in this new test file**
- [ ] **Step 5.2b: Apply the minimal fix at the source file**
- [ ] **Step 5.2c: Run to verify pass**
- [ ] **Step 5.2d: If Step 5.2b touched a Task 1–4 source file, re-run that task's own full gate (both plain and `-O`, per that task's own Step X.Ya/Yb commands) before proceeding — a fix here must not silently regress the task that owns the file it landed in**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/backtest/test_all_five_entry_protection_e2e.py -v`
Expected: PASS for all four tests.

#### Step 5.3 — GREEN: run the full Slice 5 gate, both modes

- [ ] **Step 5.3a: Run the plain gate**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/backtest/test_all_five_entry_protection_e2e.py -q`
Expected: PASS, 0 failed.

- [ ] **Step 5.3b: Run the optimized-mode gate**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -O -m pytest tests/backtest/test_all_five_entry_protection_e2e.py -q`
Expected: PASS, 0 failed.

#### Step 5.4 — Full-plan regression gate

- [ ] **Step 5.4a: Run every test file touched by this plan together, plain mode**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest tests/test_config.py tests/test_phase8_execution_schema.py tests/test_admission_store.py tests/test_strategy_base.py tests/test_phase5_integration.py tests/test_risk_context_service.py tests/test_phase7b_entry_reservation_admission.py tests/test_oto_submitter.py tests/test_oto_protection_store.py tests/backtest/test_execution.py tests/test_architecture_boundaries.py tests/backtest/test_all_five_entry_protection_e2e.py -q`
Expected: PASS, 0 failed.

- [ ] **Step 5.4b: Run the same set, optimized mode**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -O -m pytest tests/test_config.py tests/test_phase8_execution_schema.py tests/test_admission_store.py tests/test_strategy_base.py tests/test_phase5_integration.py tests/test_risk_context_service.py tests/test_phase7b_entry_reservation_admission.py tests/test_oto_submitter.py tests/test_oto_protection_store.py tests/backtest/test_execution.py tests/test_architecture_boundaries.py tests/backtest/test_all_five_entry_protection_e2e.py -q`
Expected: PASS, 0 failed.

- [ ] **Step 5.4c: Run the complete repository test suite once, per CLAUDE.local.md's "run focused tests after edits and the complete suite once during final verification"**

Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m pytest -q`
Expected: PASS, 0 failed, 0 unexpected skips (compare skip count against the pre-existing baseline of 6 intentional skips recorded at Phase 8 worktree creation, PROJECT.md §55).

#### Step 5.5 — Scoped quality gates, then commit

- [ ] **Step 5.5a: Ruff** — Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m ruff check tests/backtest/test_all_five_entry_protection_e2e.py` — Expected: `All checks passed!`
- [ ] **Step 5.5b: Black `--check`** — Run: `C:\Projects\TradingBot\.venv\Scripts\python.exe -m black --check tests/backtest/test_all_five_entry_protection_e2e.py` — Expected: `All done!`. On failure, fix and re-run Step 5.4's gates before continuing.
- [ ] **Step 5.5c: Stage every file actually changed by Steps 5.1–5.2 (including any Task 1–4 production fix from Step 5.2b), verify, `git diff --check --cached`**

```bash
git add tests/backtest/test_all_five_entry_protection_e2e.py
git status
git diff --check --cached
```
If Step 5.2b applied a fix inside a Task 1–4 source file, `git add` that exact file too and confirm `git status` shows it staged before committing — that fix belongs in this commit (it was discovered and made here), not silently left uncommitted.
Expected: `git diff --check --cached` produces no output.

- [ ] **Step 5.5d: Commit and push**

```bash
git commit -m "test(phase8): component-level all-five entry-protection integration proof"
git push origin codex/phase-8
```

---

## Review boundaries

- **After Task 1 (commit):** scoped Ruff/Black/`git diff --check` on the changed files, per CLAUDE.md conventions; this is a schema/config-only slice with no behavior change to any existing call site — a reviewer can approve it independent of Tasks 2–5.
- **After Task 3 (commit):** this is the capital-sensitive core (T2a/T2b admission, replay, hostile-mutation rejection, exact-fingerprint schema authority) — per AGENTS.md, an independent Codex High review of this exact commit is the natural checkpoint before Task 4 begins, mirroring the review gate Task 4 (execution) received in Phase 8's own history (PROJECT.md §59).
- **After Task 5 (commit):** the full slice sequence is complete and independently gated; this is the natural point for the next Codex/Cowork checkpoint named in PROJECT.md's Phase 8 log (shared-handler compatibility remediation / Task 5C3 outcome resolution), not a checkpoint this plan itself performs.
- Each task's own commit is a meaningful, small, green-test commit point per CLAUDE.md conventions and is pushed immediately after creation.

## Out of scope

- **The production orchestration gateway/engine** (`AdmissionExecutionGateway`, `EventDrivenEngine`) that would wire `RiskContextService`, `AdmissionStore`/`OtoSubmitter`, and `SimulatedExecutionHandler` together as the actual shared production path. This plan proves the layers work correctly when wired directly (Task 5); building the gateway itself is separate, later work.
- **Any metrics or fixture acceleration lane** — e.g., parallelizing or fast-pathing the test fixtures this plan's slices build on, or any performance/metrics instrumentation of the admission/execution path — is independent of and does not block this plan's five sequential slices, and is not implemented here.
- Gate A (validation-to-paper), Gate B (paper-to-live), paper trading, live trading, and any broker/network/credential access.
- Any change to `executable_entry_specs` (Phase 8 v2), any sealed Phase 7 DDL/`schema.py` table body, `phase8_expected_time_in_force_for_symbol`'s registration or closure, or `docs/superpowers/specs/2026-08-08-phase-8-backtesting-design.md`.

## Self-review

**1. Spec coverage.** Sections 1–2 map to Tasks 1–2; Sections 3–4 map to Tasks 1–3; Sections 5–6 map to Task 3; Section 7 maps to Task 4; and Section 8 maps to the named transaction tests `test_v5_write_failure_rolls_back_the_same_begin_immediate_unit`, `test_fresh_and_replayed_v5_admission_never_write_v2`, `test_t2a_companion_insert_failure_rolls_back_oec_and_companion`, and `test_oto_port_second_connection_write_commits_while_rpc_is_in_flight`. Task 5 supplies the component-level all-five integration proof. Every design section has an owning RED, GREEN implementation step, focused gate, and commit boundary.

**2. Plan scan.** The required scans found no unfinished markers, no elided calls, and no unbound fixture names. Each code example either uses an existing named test helper or defines the helper it consumes in the same task.

**3. Type consistency.** `resolve_entry_execution_terms(symbol, config_dir) -> tuple[str, str, str]` (Task 1) is the exact signature `_resolve_execution_terms` (Task 2 Step 2.2), `_require_expected_child_binds_to_cpa`/`_require_parent_order_terms_agree` (Task 3 Step 3.5), and the two new SQL UDF closures (Task 1 Step 1.8) all consume identically. `ExpectedChildSpec`/`ResolvedChildEvidence.limit_price: int | None` (Task 3 Step 3.2) is the exact field name/type `OtoSubmitter.submit` (Task 3 Step 3.7), the v6 companion row insert (Task 3 Step 3.5), and `SimulatedExecutionHandler.submit_oto` (Task 4 Step 4.4) all thread through as `protective_limit_price`/`child_limit_price`. `ExecutableEntrySubmissionSpec.protective_order_type`/`protective_limit_price_scaled`/`policy_buffer_bps`/`config_policy_schema_version`/`config_policy_hash` (Task 2 Step 2.6) are the exact names Task 5's integration test (Step 5.1) asserts against and Task 3's `OtoSubmitter.submit` call (via the future gateway, or directly in Task 5's own wiring) consumes. `V6CompanionSchemaAuthorityMissingError`/`V6CompanionSchemaAuthorityDriftError` are defined once (Task 3 Step 3.5b) and referenced identically in every test that expects them (Task 3 Step 3.4). No naming drift found between task definitions and later consumers.
