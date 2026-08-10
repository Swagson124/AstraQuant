# Phase 8 Task 5C — all-five executable-entry and protection-shape design (v4, final)

## Objective and scope

This amends Phase 8 (`docs/superpowers/specs/2026-08-08-phase-8-backtesting-design.md`) so
`ENTER_LONG` admission for all five configured symbols (`config/settings.yaml`: SPY, QQQ, GLD, USO —
`market_type: equity`; BTC/USD — `market_type: crypto`) produces one consistent, correctly-shaped
executable OTO entry: equity submits limit-DAY entry plus a plain STOP child; BTC/USD submits
limit-GTC entry plus a STOP_LIMIT child with an exact protective limit price, because Alpaca crypto
accepts neither DAY nor a plain STOP (`config/settings.yaml`; existing
`phase7b_close_reservation_store` exit-side precedent). This document is architecture only — no
production/test/PROJECT.md/SPEC.md/existing-Phase-8-design edit occurs here.

This is v4, the final targeted correction of v3, which itself rewrote v2 (`REVISE`, digest
`8b9a3fc6e9882d39e7a3b82cade7222fa78df5ffaeee26225a29f2a9b5a4dc90`) and closed all eleven findings v2
was rejected on. Most of v3's content stood: the standalone-v5/sealed-companion direction, the
consolidated market-type resolver, the config-driven buffer, the simulator's STOP_LIMIT handling, and
the honest no-gateway wording are all unchanged here except where a subsection below states, inline,
which one of seven final findings it closes. Nothing outside these seven fixes is changed from v3
without a stated reason. v3's already-correct core remains: v5 is a complete, standalone table with
**no FK/read dependency on `executable_entry_specs` (v2)**, which is frozen from all new writes;
`oto_expected_children` (sealed Phase 7) is never `ALTER`ed; a Phase-8-owned immutable companion table
carries the child's protective-limit shape, now made genuinely minimal (Finding F1).

The seven final findings this revision closes: **F1** v3's v6 companion table carried three
self-referential "audit" columns (`canonical_json`, `content_hash`, `created_at`) whose only
cryptographic content was a hash of the row's own other columns — self-authenticating nothing a
reader couldn't already read directly, i.e. security theater; its relationship trigger also did not
yet bind the CPA and shared-price-scale/economics facts precisely enough. **F2** nothing stood between
"v6 might not be migrated" and a raw, untyped `sqlite3.OperationalError` reaching T2a/T2b callers.
**F3** `Phase7BEntryReservationStore`/`RiskContextService`/the market-shape authority did not thread
one explicit `config_dir` end to end, and no test exercised a non-default one. **F4** the Settings
fixture/caller inventory (Section 2) and the `ExpectedChildSpec`/`ResolvedChildEvidence` caller
inventory (Section 6) both undercounted real call sites this working tree actually has. **F5** the v5
migration's own signature omitted `config_dir` despite Section 3's prose already requiring it, and the
UDF-count prose miscounted how many new functions this design actually registers. **F6** the TDD slice
decomposition let Slice 1 depend on test coverage its own gate never ran. **F7** the honest
component-level-integration wording from v3 is correct and is retained unchanged.

## The real coupled chain

The task brief names three blockers. Reading the exact sources shows the chain is one symbol deeper
and touches five call sites, all application-layer (no sealed Phase 7 migration DDL/checksum):

1. **`phase7b_entry_reservation_store._MARKET_TYPE_EXECUTION_TERMS`** (equity-only:
   `{"equity": ("limit", "day")}`, `src/tradebot/execution/admission/phase7b_entry_reservation_store.py:90`)
   — `_resolve_execution_terms` (line 148) raises `UnsupportedMarketTypeForAdmissionError` for
   `market_type == "crypto"` before an entry reservation can even be claimed. This is upstream of
   every component the brief names: BTC/USD `ENTER_LONG` cannot be claimed at all today. **This module
   must become genuinely market-type-agnostic (Finding 1 fix, Section 1) — not merely re-wrapped
   around a still-rejecting guard.**
2. **`store.py` (`AdmissionStore.t2a_presubmit_admission` / `_require_parent_order_terms_agree` /
   `_require_expected_child_binds_to_cpa`)** — `_EQUITY_OTO_TIME_IN_FORCE = "day"`
   (`src/tradebot/execution/admission/store.py:71`) is checked twice (parent TIF, expected-child
   TIF), and `expected_child["order_type"] != "stop"` (line 1686) is rejected unconditionally. No
   limit-price economics exist for the child at all.
3. **`ExpectedChildSpec` / `ResolvedChildEvidence`** (`src/tradebot/execution/admission/models.py`)
   both already type `order_type` as `"stop" | "stop_limit"` in a comment but carry no `limit_price`
   field at all, so a stop-limit child's protective limit price has nowhere to travel from T2a
   through the broker/simulator RPC to T2b.
4. **`OtoOrderPort.submit_oto` / `OtoSubmitter.submit`** (`src/tradebot/execution/oto_submitter.py`)
   — the port signature has no limit-price parameter for the child, and `OtoSubmitter.submit`
   (line 123) hardcodes `order_type="stop"` when building `ExpectedChildSpec`.
5. **`executable_entry_specs` (Phase 8 v2)** — the table
   (`src/tradebot/execution/admission/phase8_execution_schema.py:265`) has `CHECK
   (time_in_force = 'DAY')`, `_CanonicalExecutableEntrySpecPayload.time_in_force: Literal["DAY"]`
   (`risk_context_service.py:1057`), and `build_executable_entry_spec_canonical_content` rejects
   anything but `"DAY"` (line 524). There is no column at all for the protective order's own type or
   limit price.
6. **`SimulatedExecutionHandler`** (`src/tradebot/backtest/execution.py`) — `_SUPPORTED_ORDER_TYPES`
   (line 80) excludes `OrderType.STOP_LIMIT`; `submit_oto` (line 1040) rejects any
   `time_in_force != "day"` and always constructs the child as `OrderType.STOP`; `replace_protection`
   (line 651) requires `child_evidence.order_type == "stop"` and `target.order_type is OrderType.STOP`
   (lines 746-749); `submit`'s parent-linked-child guard (line 475) requires
   `instruction.order_type is OrderType.STOP`.

`core.models.Order`/`OrderType.STOP_LIMIT`/`TimeInForce.GTC` already exist and already validate a
STOP_LIMIT order generically against both `limit_price` and `stop_price` (`core/models.py:86-190`).
`protective_stops.limit_price` and `oto_expected_children.order_type CHECK (... IN ('stop','stop_limit'))`
(`src/tradebot/execution/admission/schema.py:289-303`) and `orders.time_in_force`/`orders.order_type`
(unconstrained, `journal.py`) already support this shape generically. **No sealed Phase 7 DDL,
checksum, or fingerprint changes.** Task 5C2's `protective_exit_handoffs` (Phase 8 v4,
`phase8_execution_schema.py:1533-1641`) resolves `target_order_type`/`target_time_in_force`/
`target_limit_price_scaled` for the *replacement* stop from `config/settings.yaml` at handoff time,
reading `protective_stop_price_scaled`/`limit_price` off the *existing* `protective_stops` row. This
design supplies that row's correct values at entry time. v4's own mapping
(`_MARKET_TYPE_TO_TARGET_TIME_IN_FORCE`, exit-side) is a **separate authority** governing the
exit-time *replacement* order; it is read but never renamed, repointed, or reused for the entry side
(Finding 7 fix, Section 3).

## No production orchestration gateway exists yet — corrected call-site inventory (Finding 9 fix)

v2 repeatedly named `AdmissionExecutionGateway.route(...)` as the shared production call site that
wires `RiskContextService`, `AdmissionStore`/`OtoSubmitter`, and `SimulatedExecutionHandler` together.
That class does not exist anywhere in `src/` — it is only a *planned* name from
`docs/superpowers/plans/2026-08-08-phase-8-backtesting.md` and
`docs/superpowers/specs/2026-08-08-phase-8-backtesting-design.md`, neither of which this task may
edit, and `grep -rn "class AdmissionExecutionGateway" src` returns nothing. Confirmed by direct
inspection: `RiskContextService.evaluate_and_admit_entry` (`risk_context_service.py:1591`) has **no
caller anywhere in `src/`** today — `grep -rn "evaluate_and_admit_entry(" src` (excluding the
definition) returns nothing. There is no `EventDrivenEngine` in `src/tradebot/backtest/` either
(`config.py`, `costs.py`, `execution.py`, `feed.py`, `models.py`, `portfolio.py` only). Today, the only
callers of `evaluate_and_admit_entry`, `AdmissionStore.t2a_presubmit_admission`, and `OtoSubmitter.submit`
are tests (`tests/test_risk_context_service.py`, `tests/test_admission_store.py`,
`tests/test_oto_submitter.py`), each constructing and driving its own layer directly.

This design therefore does **not** claim or depend on an orchestration gateway that does not exist.
Every cross-layer ordering claim below (Section 8: "v6 must be migrated before T2a", "risk-admission
transaction commits before the broker RPC") is stated as a **precondition each layer's own caller must
satisfy**, proven by that layer's own tests, never as "the gateway already guarantees this." Slice 5's
all-five E2E (TDD Slice Decomposition) is a **new component-level integration test** that wires
`RiskContextService`, `AdmissionStore`, `OtoSubmitter`, and `SimulatedExecutionHandler` together
directly against the same `OtoOrderPort` protocol `OtoSubmitter` already depends on — it does not
invent or reference any gateway class, and it explicitly does not claim to be an engine-level test,
since no engine exists in this working tree yet.

## Required architecture

### 1. One consolidated, lower-layer market-type execution-terms authority; Phase 7B genuinely admits both shapes (Finding 1 fix)

`store.py` (Phase 7A) is never imported by `phase8_execution_schema.py` (Phase 8) or
`phase7b_entry_reservation_store.py` (Phase 7B) today, and `phase7b_entry_reservation_store.py`
already imports `CONTINGENT_AUTHORIZATION_TRANSITIONS` from `store.py`
(`phase7b_entry_reservation_store.py:74`) — Phase 7B already legitimately depends on Phase 7A. Phase 8
already imports several Phase 7 modules (`phase7b_schema`, `phase7d_schema`,
`phase7e_admission_verdict_schema`). So `store.py`, the lowest of the three layers, is the single owner
without inverting any existing dependency edge.

**`src/tradebot/execution/admission/store.py`** gains, near the existing (now-removed)
`_EQUITY_OTO_TIME_IN_FORCE`:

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
```

`DEFAULT_CONFIG_DIR` is imported from `tradebot.core.config` (already the case elsewhere).
`t2a_presubmit_admission`, `_require_parent_order_terms_agree`, and
`_require_expected_child_binds_to_cpa` (Section 5) all resolve terms once via this function, keyed by
the reservation's own `symbol`, threading the same `config_dir` `AdmissionStore` was constructed with
(new `AdmissionStore.__init__` keyword `config_dir: Path = DEFAULT_CONFIG_DIR`, stored as
`self._config_dir` exactly like `RiskContextService._config_dir` already does — Finding 6's
config_dir-threading fix, restated here since Section 1 is where the resolver is first called).

**`src/tradebot/execution/admission/phase7b_entry_reservation_store.py`** — `_resolve_execution_terms`
(line 148) becomes a genuine pass-through, not a re-statement of the equity-only rejection it was
supposed to remove. **v2's draft kept `if order_type != "limit" or time_in_force != "day": raise`
inside this wrapper — since crypto resolves to `("limit", "gtc", "stop_limit")`, that guard fires for
every BTC/USD reservation and the module still rejects GTC exactly as before the "fix"; this was v2's
Finding 1 defect.** The corrected wrapper:

```python
def _resolve_execution_terms(symbol: str) -> tuple[str, str]:
    try:
        order_type, time_in_force, _protective_order_type = resolve_entry_execution_terms(symbol)
    except UnsupportedMarketTypeForEntryExecutionError as exc:
        raise UnsupportedMarketTypeForAdmissionError(str(exc)) from exc
    return order_type, time_in_force
```

No TIF/order-type gate remains. `UnsupportedMarketTypeForAdmissionError` is still raised, but now only
for what `resolve_entry_execution_terms` itself fails closed on (an unresolvable `market_type`, a
config-load failure, a duplicated or missing symbol) — never for a legitimately resolved crypto tuple.
This module's own claim that BTC/USD's entry reservation is admitted by the same
`Phase7BUnitOfWork` path (no market-type branch) is therefore actually true: `_admit_reserved`'s order
insertion (`phase7b_entry_reservation_store.py:284`, `:339-350`) already writes whatever
`order_type`/`time_in_force` this function returns into the unconstrained `orders.order_type`/
`orders.time_in_force` columns (confirmed generic, Section "The real coupled chain" above) — no schema
change is needed in this module for crypto to flow through it.

**`tests/test_phase7b_entry_reservation_admission.py`** gains
`test_admit_reserved_accepts_btc_usd_limit_gtc_entry`: claims and admits a real BTC/USD reservation end
to end through `Phase7BUnitOfWork`/`AdmissionStore`, asserting the persisted `orders` row has
`order_type = "limit"`, `time_in_force = "gtc"`, and that no `UnsupportedMarketTypeForAdmissionError`
is raised — this is the regression test proving Finding 1 is actually closed, not merely re-labeled;
it must fail against v2's kept guard and pass against the corrected wrapper above.

**`Phase7BEntryReservationStore` threads one explicit `config_dir`, matching `RiskContextService`'s own
(Finding F3 fix).** `_resolve_execution_terms` above defaults its `resolve_entry_execution_terms` call
to `DEFAULT_CONFIG_DIR` (a plain module-level function, not a bound method, so it cannot itself read a
caller-supplied path from anywhere but its own parameter) — but the real caller,
`Phase7BEntryReservationStore`, is constructed once per connection today with **no** `config_dir`
parameter at all (`phase7b_entry_reservation_store.py:232`,
`def __init__(self, conn: sqlite3.Connection) -> None:`), and its own sole production call site,
`RiskContextService._admit_reserved_entry_using_connection` (`risk_context_service.py:2170`,
`entry_store = Phase7BEntryReservationStore(conn)`), never passes `RiskContextService._config_dir`
through either — so a `RiskContextService` constructed against a non-default `config_dir` (a real,
already-supported constructor keyword, `risk_context_service.py:1453`) would still resolve entry
execution terms against `DEFAULT_CONFIG_DIR`, silently ignoring its own configured directory the moment
this design's `resolve_entry_execution_terms` call is added. `Phase7BEntryReservationStore.__init__`
gains `config_dir: Path = DEFAULT_CONFIG_DIR`, stored as `self._config_dir`; its
`_admit_entry_reservation_using_connection`'s `_resolve_execution_terms(reservation_row["symbol"])`
call (currently `phase7b_entry_reservation_store.py:284`) becomes
`_resolve_execution_terms(reservation_row["symbol"], config_dir=self._config_dir)`, and
`_resolve_execution_terms` itself gains the matching `config_dir: Path = DEFAULT_CONFIG_DIR` keyword,
forwarded unchanged into `resolve_entry_execution_terms`. `RiskContextService`'s own construction call
site becomes `Phase7BEntryReservationStore(conn, config_dir=self._config_dir)`. This is the same
threading pattern Section 3's v5/v6 migrations and Section 1's `AdmissionStore.__init__` already use —
one `config_dir` value, set once at the outermost constructor, carried unchanged through every layer
that resolves `config/settings.yaml`, never re-defaulted partway through a call chain.
`tests/test_phase7b_entry_reservation_admission.py` gains
`test_admit_reserved_resolves_execution_terms_from_non_default_config_dir`: constructs
`Phase7BEntryReservationStore(conn, config_dir=<a tmp_path config dir whose settings.yaml maps the
reservation's symbol to a *different* market_type than the real `config/settings.yaml` does>)`, admits
a reservation for that symbol, and asserts the persisted `orders.order_type`/`orders.time_in_force`
reflect the tmp_path config's mapping, not the real one — a test that can only pass if `config_dir` is
genuinely threaded end to end, not merely accepted and ignored.

**`src/tradebot/execution/admission/phase8_execution_schema.py`** imports
`resolve_entry_execution_terms` from `store.py` for its v5 Python resolver
(`resolve_expected_entry_execution_terms`, a thin re-export used by `RiskContextService`) and for
building **one new, distinctly-named** SQL UDF closure (Section 3) — never by repointing or renaming
the existing exit-side UDF (Finding 7 fix). `SimulatedExecutionHandler` never resolves this mapping
itself — it only authenticates whatever `order_type`/`time_in_force`/`limit_price` the OTO port call
already carries (Section 6).

**Config-drift/parity tests**, `tests/test_admission_store.py`:

- `test_resolve_entry_execution_terms_all_five_symbols` — asserts the exact tuple for SPY, QQQ, GLD,
  USO (`("limit", "day", "stop")`) and BTC/USD (`("limit", "gtc", "stop_limit")`) against the real
  `config/settings.yaml`.
- `test_resolve_entry_execution_terms_rejects_unknown_market_type` — a `tmp_path` settings.yaml with
  a symbol whose `market_type` is neither `"equity"` nor `"crypto"`.
- `test_resolve_entry_execution_terms_rejects_duplicated_symbol` — two entries for the same symbol.
- `test_resolve_entry_execution_terms_rejects_missing_or_malformed_config` — a `config_dir` with no
  `settings.yaml`, and one with invalid YAML.
- `test_resolve_entry_execution_terms_symbol_absent_from_config` — a symbol string not present at all.

`tests/test_phase8_execution_schema.py` adds
`test_v5_sql_udf_and_python_resolver_agree_for_all_five_symbols`: registers
`register_phase8_execution_sql_functions` on a connection and asserts
`phase8_expected_entry_protective_order_type_for_symbol(symbol)` (Section 3's new, distinct function
name) equals `resolve_entry_execution_terms(symbol)[2]` for every configured symbol.

### 2. Config-driven protective stop-limit buffer (validated YAML, not a Python literal); every row states it (Finding 6 fix, first half)

`config/settings.yaml` gains one new top-level section:

```yaml
execution:
  crypto_protective_stop_limit_buffer_bps: 50 # 0.50% -- see PROJECT.md open questions before changing
```

**`src/tradebot/core/config.py`** gains:

```python
class ExecutionConfig(BaseModel):
    """Execution-shape policy parameters (config/settings.yaml `execution:`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    crypto_protective_stop_limit_buffer_bps: int = Field(gt=0, lt=10_000, strict=True)
    """Basis-point buffer subtracted from the protective stop price to derive the STOP_LIMIT
    child's limit price for crypto entries (Section 3). A STOP_LIMIT order only bounds the price at
    which the child, once triggered, is allowed to fill -- it never caps the maximum realized loss,
    because a fast decline through both stop and limit can leave the order entirely unfilled while
    the position keeps losing value (Section 7)."""
```

`Settings` gains `execution: ExecutionConfig` (required, no default — every field on `Settings` today
is required; this follows the existing convention rather than inventing a `None`-defaulted escape
hatch). **Blast-radius audit (Finding F4, "the Settings fixture/caller inventory undercounted real
call sites"):** `grep -rn "Settings(\|LoggingConfig(\|SymbolConfig(\|DataConfig(" tests src` shows
exactly two files construct any `Settings`-family model directly: `src/tradebot/core/config.py` itself
(the `Settings`/`SymbolConfig`/`DataConfig`/`LoggingConfig` class bodies) and `tests/test_logging.py`,
which constructs only `LoggingConfig(level=...)` directly and never `Settings` — unaffected. But
`Settings`-family construction is not the only way a test can produce a `settings.yaml` document that
`load_settings()` later parses: a **synthetic settings-writer** (a test helper that `write_text()`s its
own `settings.yaml`/`yaml.safe_dump(...)` under `tmp_path`, then loads it through the real
`load_settings()`) is exactly as load-bearing as a direct `Settings(...)` construction once `execution:`
becomes a required field, and v3's audit — which only grepped for direct model construction and
`load_settings` call sites in isolation — missed every one of these. `grep -rn "settings.yaml.*write_text\|yaml.safe_dump" tests`
finds three such writers, none discovered by v3's narrower grep: `tests/test_strategy_base.py`
(`_write_config_dir`, line 174, writes a `settings.yaml` with no `execution:` key, consumed by
`build_strategies_from_config()`'s own `load_settings()` call), `tests/test_phase5_integration.py`
(line 263, same pattern), and `tests/test_phase8_execution_schema.py` (`_write_settings_yaml`, line 115,
already parameterized by `symbols_yaml` and reused by dozens of that file's own market-type-authority
tests). **Every one of these three synthetic writers gains a hardcoded
`"execution:\n  crypto_protective_stop_limit_buffer_bps: 50\n"` fragment (or the equivalent
`"execution": {"crypto_protective_stop_limit_buffer_bps": 50}` dict key for the `yaml.safe_dump` caller)
appended to its written document, in the same slice that adds the required field** — a synthetic
settings.yaml missing `execution:` after this field lands raises `pydantic.ValidationError` the moment
`load_settings()` parses it, which would otherwise turn every test relying on these three helpers red
for a reason unrelated to what that test is actually asserting.

Every test that loads a `Settings` object through the real, committed `config/settings.yaml` (rather
than a synthetic one) goes through `load_settings()` unparameterized or with `DEFAULT_CONFIG_DIR`
(`grep -rln "load_settings" tests`: `tests/test_config.py`, `tests/test_integration_all_symbols.py`,
`tests/test_phase7b_entry_reservation_admission.py`, `tests/test_phase7b_signal_intake.py`), and each
of those four is unaffected by the field addition itself, since the real `config/settings.yaml` gains
`execution:` in this same slice (Section 2's YAML fragment above). The only `tmp_path`-config fixture
in `tests/test_config.py`, `test_risk_config_min_order_notional_usd_is_overridable`, writes only
`risk.yaml` and calls `load_risk_config`, a different loader that never touches `Settings` — still
unaffected. **Corrected required-update count: the real `config/settings.yaml` plus exactly three
synthetic-writer test helpers (`tests/test_strategy_base.py`, `tests/test_phase5_integration.py`,
`tests/test_phase8_execution_schema.py`), not "zero test fixtures beyond `config/settings.yaml`" as
v3 claimed.** This enumeration is the artifact the implementing slice re-verifies (its own gate re-runs
both greps above — direct-construction and synthetic-writer) rather than trusting it silently; if any
further direct `Settings(...)` construction or synthetic `settings.yaml` writer exists at
implementation time, that call site must be updated in the same slice, not deferred.

`load_settings` requires no code change (pydantic already validates every declared field from the YAML
document as loaded). `RiskConfig` (`config/risk.yaml`) is a different, already-versioned policy domain
and is deliberately not reused: the STOP_LIMIT buffer is an *execution-shape* parameter, not a
risk-sizing parameter.

`tests/test_config.py` gains: `test_load_settings_includes_execution_config` (real
`config/settings.yaml` parses to a positive `crypto_protective_stop_limit_buffer_bps`),
`test_execution_config_rejects_non_positive_buffer_bps`,
`test_execution_config_rejects_buffer_bps_at_or_above_ten_thousand`,
`test_execution_config_rejects_non_strict_int_buffer_bps` (float/bool), and
`test_execution_config_frozen_rejects_mutation`.

**Overflow-safe economics (Finding 5 fix).** `phase8_execution_schema.py` gains the pure economics
function (bps always a passed-in argument, sourced from config at the one call site):

```python
def compute_protective_stop_limit_price_scaled(
    protective_stop_price_scaled: int, buffer_bps: int
) -> int:
    """Exact, deterministic Python-integer floor: floor(stop * (10_000 - buffer_bps) / 10_000).
    Pure integer arithmetic (`*`, `//`) on Python's arbitrary-precision int -- exact for every value
    in the schema's declared domain (protective_stop_price_scaled up to 4_503_599_627_370_495, i.e.
    2**52 - 1; the product with a bps factor up to 9_999 is ~4.5e19, far beyond SQLite's signed
    64-bit INTEGER range of ~9.22e18 -- this is why the SQL-side check below cannot use naive
    INTEGER multiplication (Section 3)). Fail-closed (raises ValueError, never clamps) unless the
    result is strictly between 0 and protective_stop_price_scaled."""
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
```

`tests/test_phase8_execution_schema.py` gains explicit 2^52-boundary tests (Finding 5):
`test_compute_protective_stop_limit_price_scaled_at_max_scaled_int_boundary` (
`protective_stop_price_scaled = 4_503_599_627_370_495` i.e. `2**52 - 1`, `buffer_bps = 9_999`, asserts
the exact integer result, computed independently in the test via `Fraction` or Python `int` arithmetic
— never trusting the production function's own arithmetic to check itself), and
`test_naive_sql_integer_multiplication_overflows_at_this_boundary` — a small `sqlite3.connect(":memory:")`
scratch test asserting `SELECT typeof(4503599627370495 * 9999)` returns `'real'`, not `'integer'`,
proving in one directly-executable assertion why Section 3's trigger cannot use `(a * b) / c` and must
call the UDF below instead.

**Recoverable, schema-versioned policy hash, persisted for every row (Finding 6 fix, second half).**
The config-policy canonical content builder is versioned and self-describing, so a historical row can
be authenticated from its own persisted columns alone, without needing to re-load a `config/settings.yaml`
that may have since changed:

```python
EXECUTION_POLICY_HASH_SCHEMA_VERSION = 1
"""Bumped only if the canonical-content shape below changes; persisted per row
(config_policy_schema_version, Section 3) so a historical row's hash can always be recomputed and
authenticated from its own persisted (buffer_bps, schema_version) pair, independent of whatever
config/settings.yaml currently contains."""


def build_execution_policy_canonical_content(
    config_dir: Path = DEFAULT_CONFIG_DIR,
) -> tuple[str, int, str]:
    """Returns (canonical_json, buffer_bps, config_policy_hash) for the committed
    config/settings.yaml `execution:` section, at EXECUTION_POLICY_HASH_SCHEMA_VERSION. Raises
    Phase8ExecutionSchemaConfigPolicyError fail-closed on a config-load failure."""


def build_execution_policy_canonical_content_from_persisted(
    buffer_bps: int, schema_version: int
) -> tuple[str, str]:
    """The same (canonical_json, config_policy_hash) pair as above, computed purely from a row's own
    already-persisted (policy_buffer_bps, config_policy_schema_version) columns -- no config_dir, no
    I/O. This is what a historical-row authenticator (Section 3's Python reconstruction, Section 5's
    replay comparison) calls; it can never disagree with the live builder above for a row minted under
    the same schema_version, because both build the identical canonical_json shape from the identical
    field set."""
```

`canonical_json = json.dumps({"domain": "phase8_execution_policy", "schema_version": schema_version,
"crypto_protective_stop_limit_buffer_bps": buffer_bps}, sort_keys=True, separators=(",", ":"))`;
`config_policy_hash = sha256_hex(canonical_json)`. The `"domain"` and `"schema_version"` keys are new
relative to v2's draft, which hashed only the bare bps value — that made the hash unrecoverable for any
row once the live config diverged from what it was at admission time, since nothing durable told a
verifier *which* config content produced a given historical hash. With the schema-version-tagged shape,
`build_execution_policy_canonical_content_from_persisted` reconstructs the exact same hash from a row's
own two persisted columns alone, for the life of the schema version.

`register_phase8_execution_sql_functions` (Section 3) registers `phase8_expected_protective_limit_buffer_bps()`
and `phase8_expected_config_policy_hash()` (zero-argument, closed over `build_execution_policy_canonical_content`'s
result at registration time) plus `phase8_expected_config_policy_schema_version()`.

### 3. Persisted executable evidence: standalone Phase 8 execution schema v5

`executable_entry_specs` (v2) keeps its exact DDL, `CHECK (time_in_force = 'DAY')` included,
`MIGRATION_CHECKSUM_V2`, and `OWNED_SCHEMA_FINGERPRINT_V2` byte-for-byte; its migration
(`migrate_phase8_execution_schema_v2`) keeps running (its ledger/fingerprint chain remains a real
prerequisite for v3/v4/v5). **It receives no new writes, for any symbol, from this design onward.**
`_persist_executable_entry_spec_using_connection` (`risk_context_service.py:1339`) and its one call
site (`risk_context_service.py:2266`) are **replaced**, not supplemented, by the v5 writer below.

`executable_entry_protective_specs` (v5) is a complete, standalone table: every v2 field plus five new
ones (four from v2's draft, plus `config_policy_schema_version` per Finding 6), with **no
`FOREIGN KEY`/`JOIN` dependency on `executable_entry_specs`**:

```sql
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
```

**`policy_buffer_bps` is `NOT NULL` for every row, including equity/`stop` rows (Finding 6 fix).** v2's
draft left it `NULL` for equity, which meant an equity row's `config_policy_hash` had no persisted
content it actually described — a verifier could not tell, from the row alone, what config state
`config_policy_hash` was even a hash *of*. Every row, regardless of `protective_order_type`, now states
the exact `crypto_protective_stop_limit_buffer_bps` value live in `config/settings.yaml` at admission
time (unused in equity's own economics, but a durable, self-authenticating audit fact: "this is the
config state the whole admission ran under"), plus the `config_policy_schema_version` it was hashed
under. `price_scale` is the single scale column (`protective_limit_price_scaled` and
`protective_stop_price_scaled` both scaled at `price_scale`) — no `limit_price_scale` column, matching
v4's own `protective_exit_handoffs.target_limit_price_scaled`/`target_stop_price_scaled` precedent.

**Overflow-safe SQL economics check (Finding 5 fix).** `register_phase8_execution_sql_functions` gains
`phase8_compute_protective_stop_limit_price_scaled(stop_price_scaled, buffer_bps)`, a deterministic SQL
function whose Python body **calls `compute_protective_stop_limit_price_scaled` directly** (Section 2)
— not a re-implementation, so the SQL-side and Python-side economics are the literal same function, and
Python's arbitrary-precision `int` arithmetic makes the 2^52-scale overflow that breaks naive SQL
`INTEGER * INTEGER` (Section 2's boundary test) structurally impossible here. Companion triggers mirror
v2 exactly in spirit: `trg_executable_entry_protective_specs_immutable_update`/`_delete` (append-only),
and one `BEFORE INSERT` relationship-shape trigger,
`trg_executable_entry_protective_specs_relationship_shape`, requiring in one `WHEN`:

- `NEW.spec_id = 'xep-' || NEW.trigger_key` (`build_executable_entry_protective_spec_id`, a fresh,
  disjoint id derivation from v2's own `'xes-'` scheme).
- `NEW.canonical_json IS json_object(...)` over every column of this row.
- `NEW.spec_hash = sha256_hex(NEW.canonical_json)`.
- The same four `NOT EXISTS (...)` predicates v2's trigger already runs against
  `entry_reservations`/`admission_verdicts`/`contingent_protective_authorizations`/`orders`, applied
  against this row's own columns — including the `orders` predicate's `order_type = 'limit'` and
  `time_in_force = NEW.entry_time_in_force` (not a hardcoded `'day'`).
- `NEW.protective_order_type = phase8_expected_entry_protective_order_type_for_symbol(NEW.symbol)` —
  a **new, distinctly-named** function (Finding 7 fix, detailed below).
- `NEW.entry_time_in_force = phase8_expected_entry_time_in_force_for_symbol(NEW.symbol)` — also a
  **new, distinctly-named** function, closed over `resolve_entry_execution_terms`.
- `NEW.policy_buffer_bps = phase8_expected_protective_limit_buffer_bps()`,
  `NEW.config_policy_hash = phase8_expected_config_policy_hash()`, and
  `NEW.config_policy_schema_version = phase8_expected_config_policy_schema_version()` — required for
  **every** row now, not gated on `protective_order_type`.
- When `NEW.protective_order_type = 'stop_limit'`: the **exact-equality** economics check —
  `NEW.protective_limit_price_scaled = phase8_compute_protective_stop_limit_price_scaled(
  NEW.protective_stop_price_scaled, NEW.policy_buffer_bps)` — never SQL-native `(a * b) / c`, and never
  merely `<`.

**Distinct entry-side UDFs; the sealed v4 exit-side UDF is never touched (Finding 7 fix).** v2's draft
proposed renaming `phase8_expected_time_in_force_for_symbol` (`_EXPECTED_TIME_IN_FORCE_FUNCTION`,
`phase8_execution_schema.py:731`) to `phase8_expected_entry_time_in_force_for_symbol` "with the
exit-side function... otherwise unaffected" — but that function name is the exact one v4's own sealed
trigger DDL already references (`register_phase8_execution_sql_functions`,
`phase8_execution_schema.py:806-833`, is the **one** place every Phase 8 execution-schema UDF is
registered, and `_EXPECTED_TIME_IN_FORCE_FUNCTION` is registered there unconditionally on every call).
Renaming it would deregister the name v4's already-approved, already-fingerprinted trigger DDL invokes,
breaking v4 the moment `register_phase8_execution_sql_functions` runs. The corrected design **leaves
`phase8_expected_time_in_force_for_symbol` / `_EXPECTED_TIME_IN_FORCE_FUNCTION` /
`resolve_symbol_time_in_force_map` / `_MARKET_TYPE_TO_TARGET_TIME_IN_FORCE` completely untouched**, and
adds two brand-new, additively-registered functions instead:

```python
_EXPECTED_ENTRY_TIME_IN_FORCE_FUNCTION = "phase8_expected_entry_time_in_force_for_symbol"
_EXPECTED_ENTRY_PROTECTIVE_ORDER_TYPE_FUNCTION = "phase8_expected_entry_protective_order_type_for_symbol"


def _make_sqlite_expected_entry_time_in_force_for_symbol(symbol_map: dict[str, str]): ...
def _make_sqlite_expected_entry_protective_order_type_for_symbol(symbol_map: dict[str, str]): ...
```

both closed, at `register_phase8_execution_sql_functions` call time, over a
`{symbol: entry_time_in_force}` / `{symbol: protective_order_type}` map built once from
`resolve_entry_execution_terms` for every `config/settings.yaml` symbol (mirroring
`_make_sqlite_expected_time_in_force_for_symbol`'s existing closure-over-a-precomputed-map pattern
exactly, just under new names and a new source authority). `register_phase8_execution_sql_functions`'s
own body gains a `conn.create_function(...)` call for each of these two, plus one each for the three
Section 2 functions (`phase8_expected_protective_limit_buffer_bps`, `phase8_expected_config_policy_hash`,
`phase8_expected_config_policy_schema_version`) and one for
`phase8_compute_protective_stop_limit_price_scaled` below — **exactly six new, additively-registered
Phase-8-owned scalar UDFs** (Finding F5, "enumerate the actual six new functions"; v3's own prose here
undercounted this as "four," having only tallied the two entry-shape functions and silently dropped the
three Section 2 functions and the one overflow-safe compute function it *itself* introduces one
paragraph below):

1. `phase8_expected_entry_time_in_force_for_symbol(symbol)` — entry TIF, this subsection.
2. `phase8_expected_entry_protective_order_type_for_symbol(symbol)` — protective type, this subsection.
3. `phase8_expected_protective_limit_buffer_bps()` — bps, Section 2, zero-argument.
4. `phase8_expected_config_policy_hash()` — config-policy hash, Section 2, zero-argument.
5. `phase8_expected_config_policy_schema_version()` — policy version, Section 2, zero-argument.
6. `phase8_compute_protective_stop_limit_price_scaled(stop_price_scaled, buffer_bps)` — overflow-safe
   compute, this subsection below.

None of these six renames or repoints any pre-existing registration. After this change,
`register_phase8_execution_sql_functions` registers **ten** scalar functions total: the four that
already existed before this design (`sha256_hex`, `is_canonical_utc_iso`, `is_canonical_identifier`,
`phase8_expected_time_in_force_for_symbol`) plus these six, plus the one pre-existing exact-fill
aggregate (`conn.create_aggregate`, unaffected, not a scalar function and not counted above).
`tests/test_phase8_execution_schema.py` gains
`test_register_phase8_execution_sql_functions_preserves_v4_exit_side_function_name`: registers the
functions on a connection and asserts `phase8_expected_time_in_force_for_symbol` is still callable and
still returns v4's own day/gtc values — a regression test that fails immediately if a future edit ever
reintroduces the rename.

`compute_owned_schema_fingerprint_v5` and `verify_v5_schema_authority` mirror v2/v4's exact three-way
(live == ledger == source-pinned constant) verification, chaining through v4:

```python
def verify_v5_schema_authority(conn: sqlite3.Connection) -> None:
    verify_v4_schema_authority(conn)
    ...  # v5's own ledger checksum, then live == ledger == OWNED_SCHEMA_FINGERPRINT_V5
```

**Exact migration order, explicitly stated (Finding 2 fix).** `RiskContextService._ensure_schema`
(`risk_context_service.py:1517`) today calls only `migrate_phase8_execution_schema` (v1) and
`migrate_phase8_execution_schema_v2` (`risk_context_service.py:1547-1548`) — **it never calls v3 or
v4**; v3 is migrated only by `execution_lifecycle_store.py:206`, and v4 has no production caller at all
today (confirmed: `grep -rn "migrate_phase8_execution_schema_v4(" src` matches only its own
definition). `verify_v5_schema_authority` calling `verify_v4_schema_authority`, which itself requires
v3's ledger row already present, would raise `Phase8ExecutionSchemaV4PrerequisiteError` on a connection
that only ever ran v1+v2 — v2's draft never noticed this because it never traced `_ensure_schema`'s
actual call list. The fix: `_ensure_schema` gains **all four** missing calls, in the exact required
order, immediately after the existing v2 call:

```python
migrate_phase8_execution_schema(conn)          # v1 (existing)
phase8_execution_schema.migrate_phase8_execution_schema_v2(conn)  # v2 (existing)
phase8_execution_schema.migrate_phase8_execution_schema_v3(conn)  # v3 (new call site here)
phase8_execution_schema.migrate_phase8_execution_schema_v4(conn)  # v4 (new call site here)
phase8_execution_schema.migrate_phase8_execution_schema_v5(conn, config_dir=self._config_dir)  # v5 (new)
phase8_execution_schema.migrate_phase8_execution_schema_v6(conn, config_dir=self._config_dir)  # v6 (new, Section 4)
```

Every one of these is independently idempotent (`"NOOP_ALREADY_APPLIED"` on every call after the
first, per each migration's own existing/newly-added contract) — calling v3 here in addition to its
existing `execution_lifecycle_store.py` call site is therefore safe and required, not a duplicate
side effect. `tests/test_risk_context_service.py` gains
`test_ensure_schema_applies_v1_through_v6_in_order`: asserts `schema_migrations` contains all six
version rows with strictly increasing `applied_at`, and that calling `_ensure_schema` twice on the same
connection returns `"NOOP_ALREADY_APPLIED"` for every version the second time.

`migrate_phase8_execution_schema_v5(conn, *, config_dir: Path = DEFAULT_CONFIG_DIR, fail_at=None,
now=None)` mirrors v4's own exact shape (`migrate_phase8_execution_schema_v4`,
`phase8_execution_schema.py:2838-2955`) precisely, with one added keyword — v4's signature has no
`config_dir` parameter at all (it calls `register_phase8_execution_sql_functions(conn)` unparameterized,
defaulting silently to `DEFAULT_CONFIG_DIR`); v5 is the first migration in this file whose own trigger
authority depends on a `config_dir`-sensitive resolver (`resolve_entry_execution_terms`), so its
signature must state that dependency explicitly rather than inheriting v4's silent default (Finding F5,
"the v5 migration signature omitted `config_dir` despite Section 3's own prose already requiring it" —
v3's prose already described threading `config_dir` into this migration's body one bullet below without
ever adding the parameter the body would need to receive it). First APPLY / NOOP contract:

1. Register every connection-local UDF this migration or its trigger needs
   (`register_phase8_execution_sql_functions(conn, config_dir=config_dir)`, threading this function's
   own newly-added `config_dir` keyword — itself threaded from `RiskContextService._config_dir` at the
   `_ensure_schema` call site, Section 1's `AdmissionStore.__init__(config_dir=...)` at every
   isolated-fixture call site, and Section 4's v6 migration call site below — Finding F3's
   config_dir-threading fix) — run unconditionally, on every call (apply, noop, and any later runtime
   connection), never skipped on the NOOP branch.
2. If `MIGRATION_VERSION_V5` already has a `schema_migrations` row: call `verify_v5_schema_authority`
   and return `"NOOP_ALREADY_APPLIED"` — rejects partial/unledgered state fail-closed.
3. Otherwise, first APPLY: call `verify_v4_schema_authority(conn)` (wrapped into
   `Phase8ExecutionSchemaV5PrerequisiteError` on failure); check that none of v5's owned object names
   already exist in `sqlite_master` (source-pins only new objects, mirroring v4's own
   `_NO_FIRST_APPLY_ADOPTION_CHECK_NAMES` check); run `NEW_TABLE_DDL_V5` then `TRIGGER_DDL_V5`, with
   `fail_at in {"after_table", "after_triggers"}` injectable rollback seams; run
   `PRAGMA foreign_key_check` and raise on any violation; compute
   `compute_owned_schema_fingerprint_v5(conn)` and compare it to the source-pinned
   `OWNED_SCHEMA_FINGERPRINT_V5` constant before ever writing the ledger row; commit; return `"APPLIED"`.

`OWNED_SCHEMA_FINGERPRINT_V5` is a literal hex constant computed once by the implementing slice's own
test harness from the exact final DDL text, exactly as every prior `OWNED_SCHEMA_FINGERPRINT_V*`
constant in this file was produced.

**Resolver.** `ExecutableEntrySubmissionSpec` (`risk_context_service.py:1002`) gains six fields —
`entry_time_in_force: str`, `protective_order_type: str`, `protective_limit_price_scaled: int | None`,
`policy_buffer_bps: int`, `config_policy_schema_version: int`, `config_policy_hash: str` — and its
`time_in_force: str` field is **removed**. `_CanonicalExecutableEntrySpecPayload` is renamed
`_CanonicalExecutableEntryProtectiveSpecPayload` and reconstructed against
`executable_entry_protective_specs`'s own columns/domain rules, extended with the new fields' own
domain checks (`entry_time_in_force: Literal["day", "gtc"]`, `protective_order_type: Literal["stop",
"stop_limit"]`, `policy_buffer_bps: int` bounded `1..9999`, the NULL-iff-stop cross-field rule for
`protective_limit_price_scaled` re-proven in Python). **Historical-row authentication from persisted
fields alone (Finding 6 fix):** the resolver calls
`build_execution_policy_canonical_content_from_persisted(row["policy_buffer_bps"],
row["config_policy_schema_version"])` and compares the result to `row["config_policy_hash"]`, raising
`ExecutableEntrySpecSchemaAuthorityError` fail-closed on mismatch — this never calls
`build_execution_policy_canonical_content(config_dir=...)` (the live-config version) for
authentication, precisely so a historical row's hash is verified against *what it says it was hashed
from*, not against whatever `config/settings.yaml` currently contains. `_row_to_executable_entry_spec`
/ `_resolve_executable_entry_spec_using_connection` are renamed to their `_protective_spec` equivalents
and `SELECT * FROM executable_entry_protective_specs WHERE trigger_key = ?` replaces the v2 query — no
join to v2 anywhere.

Missing v5 evidence for an otherwise-ADMITTED trigger raises `MissingExecutableEntryProtectiveSpecError`
fail-closed (same "fails closed, never reconstructs" family as `ExecutableEntrySpecSchemaAuthorityError`).

### 4. Phase 7-owned `oto_expected_children` stays sealed; a minimal native-SQL companion carries the shape, bound to v5, with no UDF dependency on `AdmissionStore` connections (Findings F1 and F2 fix)

`oto_expected_children` (`src/tradebot/execution/admission/schema.py:289-303`, sealed Phase 7) is
**never** `ALTER`ed or rewritten. A new table, owned by Phase 8's own ledgered migration system
(`MIGRATION_VERSION_V6 = "phase_8_execution_v6"` — owned by `store.py`, imported from there by
`phase8_execution_schema.py`; see the exact-authority ownership design below), carries the child's own
limit price:

```sql
CREATE TABLE IF NOT EXISTS oto_expected_child_protective_limits (
    expected_child_spec_id TEXT PRIMARY KEY
        REFERENCES oto_expected_children(expected_child_spec_id),
    parent_client_order_id TEXT NOT NULL UNIQUE
        REFERENCES executable_entry_protective_specs(parent_client_order_id),
    protective_order_type TEXT NOT NULL CHECK (protective_order_type IN ('stop', 'stop_limit')),
    limit_price INTEGER CHECK (
        (limit_price IS NULL AND protective_order_type = 'stop')
        OR (protective_order_type = 'stop_limit'
            AND typeof(limit_price) = 'integer' AND limit_price BETWEEN 1 AND 4503599627370495)
    )
)
```

**Exactly four columns — this is the minimal native-SQL companion (Finding F1 fix).** v3's draft
carried three additional columns here — `canonical_json`, `content_hash`, `created_at` — whose only
purpose was to let the row prove its own internal consistency (`content_hash = sha256(canonical_json)`,
`canonical_json` restating this same row's own four other columns as JSON). That is security theater
for this table specifically: unlike v5 (`executable_entry_protective_specs`), which is genuinely
historical evidence a much-later reader must authenticate independent of any live config
(`build_execution_policy_canonical_content_from_persisted`, Section 3), a v6 row has no independent
content to authenticate — every fact it carries is already re-derivable, at read time, by re-joining
the immutable `oto_expected_children` row it references and the immutable v5 row its
`parent_client_order_id` FK points at. A self-hash of `(protective_order_type, limit_price)` proves
only that those two columns still equal themselves; it adds no authority beyond what the relationship
trigger below already enforces structurally at INSERT time, and (per Finding F2's own reasoning)
`created_at` is likewise dropped — this table needs no independent timestamp, since every reader that
cares when the protective shape was decided already reads v5's own `created_at` via the FK join. This
also removes every UDF-dependent expression that would otherwise appear in this table's trigger (a
`length(NEW.content_hash) = 64`/`json_valid(NEW.canonical_json)` restatement, and the `sha256_hex`
call the corresponding Python builder would need to match) — there is no hash or JSON column left to
validate.

`parent_client_order_id` is `UNIQUE REFERENCES executable_entry_protective_specs(parent_client_order_id)`
— the literal SQL-level binding to standalone v5. No `price_scale`/`limit_price_scale` column: the one
`price_scale` on the referenced `oto_expected_children` row (and, transitively, on the v5 row of the
same `parent_client_order_id`) is what every reader uses.

**Immutable, append-only, exactly like every other Phase 8 companion table.** `TRIGGER_DDL_V6` gains
the same append-only pair every other owned table in this file already has:

```sql
CREATE TRIGGER IF NOT EXISTS trg_oto_expected_child_protective_limits_immutable_update
BEFORE UPDATE ON oto_expected_child_protective_limits
BEGIN
    SELECT RAISE(ABORT, 'oto_expected_child_protective_limits is append-only: UPDATE is never permitted');
END;

CREATE TRIGGER IF NOT EXISTS trg_oto_expected_child_protective_limits_immutable_delete
BEFORE DELETE ON oto_expected_child_protective_limits
BEGIN
    SELECT RAISE(ABORT, 'oto_expected_child_protective_limits is append-only: DELETE is never permitted');
END;
```

**No custom SQL function on `AdmissionStore` connections ("UDFs absent on AdmissionStore
connections").** `schema.py`'s `init_schema` — the only schema setup `AdmissionStore._unit_of_work`
runs (`store.py:229-244`) — registers **no** `conn.create_function(...)` calls at all (confirmed:
`grep -n "create_function" src/tradebot/execution/admission/schema.py` returns nothing); `sha256_hex`,
`is_canonical_utc_iso`, etc. exist only as private functions inside `phase8_execution_schema.py`,
registered only by `register_phase8_execution_sql_functions`, which `store.py` never calls (calling it
would require importing `phase8_execution_schema.py`, inverting the Section 1 dependency direction).
The minimal four-column table above needs no such function at all: every constraint it states is
either a plain column `CHECK` (already shown) or a native, function-free `WHEN` predicate below.

`trg_oto_expected_child_protective_limits_relationship_shape` (`BEFORE INSERT`) exactly binds OEC
identity, v5 identity/parent, the CPA relationship, symbol, type, limit, shared price scale, side,
quantity, stop price, time-in-force, and economics — every OEC field this design has an authoritative v5
fact for (Finding F1 named the first set; this revision's Finding 1 adds `side`/`max_quantity`/
`quantity_scale`/`stop_price`/`time_in_force`) — in one native, UDF-free predicate:

```sql
CREATE TRIGGER IF NOT EXISTS trg_oto_expected_child_protective_limits_relationship_shape
BEFORE INSERT ON oto_expected_child_protective_limits
WHEN NOT EXISTS (
    SELECT 1
    FROM oto_expected_children oec
    JOIN executable_entry_protective_specs xep
      ON xep.parent_client_order_id = NEW.parent_client_order_id
    WHERE oec.expected_child_spec_id = NEW.expected_child_spec_id  -- OEC identity
      AND oec.parent_client_order_id = NEW.parent_client_order_id  -- v5 identity/parent
      AND oec.contingent_authorization_id = xep.contingent_authorization_id  -- CPA relationship
      AND oec.symbol = xep.symbol                                  -- symbol
      AND oec.order_type = NEW.protective_order_type                -- type (OEC side)
      AND xep.protective_order_type = NEW.protective_order_type     -- type (v5 side)
      AND xep.protective_limit_price_scaled IS NEW.limit_price      -- limit
      AND oec.price_scale = xep.price_scale                         -- shared price scale
      AND oec.side = 'sell'                                         -- side
      AND oec.max_quantity = xep.entry_quantity_scaled               -- max_quantity/entry_quantity
      AND oec.quantity_scale = xep.quantity_scale                    -- quantity_scale
      AND oec.stop_price = xep.protective_stop_price_scaled          -- stop_price
      AND oec.time_in_force = xep.entry_time_in_force                -- time_in_force
      AND (
          NEW.protective_order_type != 'stop_limit'
          OR NEW.limit_price < oec.stop_price                       -- economics
      )
)
BEGIN
    SELECT RAISE(ABORT,
        'oto_expected_child_protective_limits: NEW row does not bind to the required OEC/v5 relationship shape');
END;
```

- **OEC identity / v5 identity+parent**: the joined `oec` row must share `NEW.expected_child_spec_id`
  (the OEC side of the FK) and `NEW.parent_client_order_id` (both OEC's own `parent_client_order_id`
  and, via the join condition, v5's) — this is the two-sided version of "bind exactly to v5" v3's
  wording only stated one-sidedly.
- **CPA/trigger relationship**: `oec.contingent_authorization_id = xep.contingent_authorization_id`.
  This does not additionally join `entry_reservations` to re-derive `trigger_key` — v5's *own*
  `BEFORE INSERT` trigger (Section 3) already required, at v5's own insert time, that its
  `contingent_authorization_id`/`entry_reservation_id`/`trigger_key` mutually agree against
  `contingent_protective_authorizations`/`entry_reservations`, and v5 rows are immutable
  (`trg_executable_entry_protective_specs_immutable_update`/`_delete`). So requiring this row's CPA to
  equal v5's already-verified CPA transitively re-proves the trigger relationship too, without
  re-deriving a fact v5 already fixed permanently.
- **Symbol / type / limit / shared price scale**: as shown, each compared on both the OEC side and
  the v5 side where both carry the fact (`symbol`, `price_scale`), or against whichever one side owns
  it (`protective_order_type` on both; `limit_price`/`protective_limit_price_scaled` only on v6/v5,
  since OEC predates this design and has no limit-price column at all).
- **Side / quantity / stop-price / time-in-force — the remaining OEC fields this design has an
  authoritative v5 fact for**: `oec.side = 'sell'` restates OEC's own column `CHECK` explicitly in this
  row's own relationship proof (never assumed merely because OEC's schema happens to enforce it
  elsewhere); `oec.max_quantity = xep.entry_quantity_scaled` and `oec.quantity_scale =
  xep.quantity_scale` bind the child's authorized sell size to the exact entry size v5 already fixed;
  `oec.stop_price = xep.protective_stop_price_scaled` binds OEC's own stop trigger price to the one v5
  already fixed (the same fact this row's own economics inequality below reads off `oec.stop_price`);
  `oec.time_in_force = xep.entry_time_in_force` binds OEC's time-in-force to the entry's, never a
  hardcoded `'day'` (mirroring Section 3's own already-corrected `orders` predicate). These five
  predicates are exactly the fields Finding 1 (this revision) named as missing from v3's trigger, which
  bound only identity/CPA/symbol/type/limit/price_scale.
- **Economics**: for a `stop_limit` row, `NEW.limit_price < oec.stop_price` — the same inequality
  Section 5's Python-side pre-mutation check below also proves, restated here as the structural
  backstop every other Phase 8 relationship-shape trigger in this file already provides for its own
  Python-side check.

**The shared, SELECT-only, full-graph Python verifier — no hash/JSON built or returned (Finding F1 and
this revision's Finding 1 fix).** `oto_expected_children` (sealed Phase 7A) carries no
`BEFORE UPDATE`/`BEFORE DELETE` immutability trigger at all — confirmed by direct inspection of
`schema.py`: unlike every Phase-8-owned table in this file, which each gets an explicit
`trg_..._immutable_update`/`_delete` pair, OEC has none. So the relationship-shape trigger above proving
OEC binds to v5 **once, at the companion row's own INSERT time**, is not enough on its own: a hostile or
buggy caller could `UPDATE oto_expected_children SET ...` on any of its columns at any later point, and
nothing at the SQLite level would reject it. The fix is one shared, SELECT-only, zero-DML Python verifier
— not four separate ad hoc checks — called at every point this module reads OEC evidence back out, not
only the one point it was first written:

```python
@staticmethod
def _verify_oec_binds_to_v5(
    conn: sqlite3.Connection, *, parent_client_order_id: str,
) -> sqlite3.Row:
    """SELECT-only, zero-DML, full relationship-graph verifier. Re-reads oto_expected_children (oec)
    joined to executable_entry_protective_specs (xep) on parent_client_order_id, plus a LEFT JOIN to
    oto_expected_child_protective_limits (ocpl, present only once T2a's companion INSERT has already
    happened), and requires oec.contingent_authorization_id == xep.contingent_authorization_id,
    oec.symbol == xep.symbol, oec.order_type == xep.protective_order_type, oec.price_scale ==
    xep.price_scale, oec.side == 'sell', oec.max_quantity == xep.entry_quantity_scaled,
    oec.quantity_scale == xep.quantity_scale, oec.stop_price == xep.protective_stop_price_scaled, and
    oec.time_in_force == xep.entry_time_in_force -- the same field set the relationship-shape trigger
    above binds at INSERT time, re-proven here independently of that trigger because OEC itself is
    mutable after the fact. Raises AdmissionRowMissingError if no v5 row exists yet for this
    parent_client_order_id (v5 must be persisted before T2a). Raises T2aBindingViolationError,
    fail-closed, SELECT-only, on any of the above disagreeing, or (when a companion row already exists)
    on ocpl.protective_order_type != xep.protective_order_type or ocpl.limit_price IS NOT
    xep.protective_limit_price_scaled. Returns the joined sqlite3.Row unchanged so a caller with an
    in-hand ExpectedChildSpec (the fresh-T2a, pre-companion-insert caller below) can additionally compare
    it against that row's own oec.order_type/oec.stop_price/companion columns; callers with no separate
    in-hand spec (T2a replay, T2b, recovery) trust this return value directly. Builds and returns no
    hash/JSON -- there is no derived content left to build (Finding F1)."""
    row = conn.execute(
        "SELECT oec.expected_child_spec_id, oec.parent_client_order_id, "
        "       oec.contingent_authorization_id, oec.symbol, oec.side, oec.max_quantity, "
        "       oec.quantity_scale, oec.stop_price, oec.price_scale, oec.order_type, "
        "       oec.time_in_force, "
        "       xep.contingent_authorization_id AS v5_contingent_authorization_id, "
        "       xep.symbol AS v5_symbol, xep.entry_quantity_scaled, "
        "       xep.quantity_scale AS v5_quantity_scale, xep.protective_stop_price_scaled, "
        "       xep.price_scale AS v5_price_scale, xep.protective_order_type, "
        "       xep.entry_time_in_force, xep.protective_limit_price_scaled, "
        "       ocpl.protective_order_type AS companion_protective_order_type, "
        "       ocpl.limit_price AS companion_limit_price "
        "FROM oto_expected_children oec "
        "JOIN executable_entry_protective_specs xep "
        "  ON xep.parent_client_order_id = oec.parent_client_order_id "
        "LEFT JOIN oto_expected_child_protective_limits ocpl "
        "  ON ocpl.expected_child_spec_id = oec.expected_child_spec_id "
        "WHERE oec.parent_client_order_id = ?",
        (parent_client_order_id,),
    ).fetchone()
    if row is None:
        raise AdmissionRowMissingError(
            f"no executable_entry_protective_specs (v5) row for {parent_client_order_id!r} -- v5 "
            "must be persisted before T2a"
        )
    mismatches: dict[str, tuple[object, object]] = {}
    if row["contingent_authorization_id"] != row["v5_contingent_authorization_id"]:
        mismatches["contingent_authorization_id"] = (
            row["contingent_authorization_id"], row["v5_contingent_authorization_id"]
        )
    if row["symbol"] != row["v5_symbol"]:
        mismatches["symbol"] = (row["symbol"], row["v5_symbol"])
    if row["order_type"] != row["protective_order_type"]:
        mismatches["order_type"] = (row["order_type"], row["protective_order_type"])
    if row["price_scale"] != row["v5_price_scale"]:
        mismatches["price_scale"] = (row["price_scale"], row["v5_price_scale"])
    if row["side"] != "sell":
        mismatches["side"] = (row["side"], "sell")
    if row["max_quantity"] != row["entry_quantity_scaled"]:
        mismatches["max_quantity"] = (row["max_quantity"], row["entry_quantity_scaled"])
    if row["quantity_scale"] != row["v5_quantity_scale"]:
        mismatches["quantity_scale"] = (row["quantity_scale"], row["v5_quantity_scale"])
    if row["stop_price"] != row["protective_stop_price_scaled"]:
        mismatches["stop_price"] = (row["stop_price"], row["protective_stop_price_scaled"])
    if row["time_in_force"] != row["entry_time_in_force"]:
        mismatches["time_in_force"] = (row["time_in_force"], row["entry_time_in_force"])
    if row["companion_protective_order_type"] is not None:
        if row["companion_protective_order_type"] != row["protective_order_type"]:
            mismatches["companion_protective_order_type"] = (
                row["companion_protective_order_type"], row["protective_order_type"]
            )
        if row["companion_limit_price"] != row["protective_limit_price_scaled"]:
            mismatches["companion_limit_price"] = (
                row["companion_limit_price"], row["protective_limit_price_scaled"]
            )
    if mismatches:
        raise T2aBindingViolationError(
            f"oto_expected_children for {parent_client_order_id!r} disagrees with its own "
            f"already-persisted v5 protective spec: {mismatches!r}"
        )
    return row
```

**Invoked at every point this module reads OEC evidence back out (Finding 1 fix, this revision):**

1. **Fresh T2a, before the companion INSERT (pre-mutation).** `t2a_presubmit_admission`'s
   `_unit_of_work`, after the unchanged `oto_expected_children` INSERT and before the four-column
   companion INSERT, calls `_verify_oec_binds_to_v5(conn, parent_client_order_id=...)` and additionally
   compares the returned row's `order_type`/`stop_price`/`price_scale` against the in-hand
   `expected_child.order_type`/`expected_child.stop_price`/`expected_child.price_scale`, and
   independently compares `protective_limit_price_scaled` against `expected_child.limit_price`,
   raising `T2aBindingViolationError` on disagreement before the companion INSERT runs. The earlier
   OEC INSERT remains inside the same transaction and therefore rolls back with this failure
   (Section 5).
2. **T2a replay.** `_require_t2a_replay_matches_persisted` calls `_verify_oec_binds_to_v5` first, before
   its own existing field-by-field comparison against the retrying caller's `expected_child` — so a
   replay against an OEC row hostilely mutated since the original T2a rejects here, even if the retrying
   caller's own `expected_child` would otherwise have compared clean against the (already-tampered)
   `oto_expected_children` row alone.
3. **T2b.** `t2b_response_ingestion` calls `_verify_oec_binds_to_v5` once, at its own top, before its
   first joined `SELECT` proceeds any further.
4. **Recovery.** `OtoSubmitter.recover` calls the same `t2b_response_ingestion` method, so recovery is
   covered by the same call site as (3), not a separate code path.

The T2a replay, T2b, and recovery paths are SELECT-only until verification succeeds. Fresh T2a has
already inserted the OEC in the same transaction before verification; if verification raises, that
earlier insert rolls back with the transaction, and no companion row is inserted. `tests/test_admission_store.py` gains
`test_t2a_replay_rejects_hostile_oec_mutation_before_any_select_completes`,
`test_t2b_rejects_hostile_oec_mutation_before_any_select_completes`, and
`test_recover_rejects_hostile_oec_mutation_before_any_select_completes`, each running a successful T2a,
then issuing one direct `UPDATE oto_expected_children SET <one field> = <a differing but
schema-valid value> WHERE parent_client_order_id = ?` per parametrized field (`side` is exercised via
raw SQL only, since the column's own `CHECK (side = 'sell')` already forbids any other value through
ordinary DML — this test targets the verifier's own `side` predicate as defense-in-depth against a
`CHECK`-bypassing raw-file/PRAGMA-level tamper, not a value `CHECK` already rejects), `max_quantity`,
`quantity_scale`, `stop_price`, `time_in_force`, `symbol`, `contingent_authorization_id`, `order_type` —
then calling T2a replay / T2b / `OtoSubmitter.recover` respectively and asserting
`T2aBindingViolationError` is raised and that no further DML (`orders`, `oto_children`) resulted. Each of
the three tests is parametrized to run under both plain `python -m pytest` and `python -O -m pytest`
(mirroring every other slice's dual-mode gate in this document), and a fourth,
`test_verify_oec_binds_to_v5_rejects_raw_sqlite3_hostile_mutation`, constructs its connection with raw
`sqlite3.connect(...)` only (no pytest fixture layer in between), issues the same raw `UPDATE`, and calls
`_verify_oec_binds_to_v5` directly — proving the rejection is a property of the verifier's own SQL, not
of any test-harness wrapping.

**A typed, SELECT-only, zero-DML v6 schema preflight — exact authority, never a raw
`sqlite3.OperationalError` boundary, never merely presence-by-name (Finding F2 fix, and this revision's
Finding 2 authority-design correction).** v3 let a missing v6 table surface only when the companion
`INSERT` itself hit an unhandled `sqlite3.OperationalError: no such table` — an untyped, driver-level
exception no caller of `t2a_presubmit_admission`/`t2b_response_ingestion` could catch and handle without
either catching the same broad exception real data-corruption bugs also raise, or re-deriving "no such
table" string matching. v4 fixed the untyped-exception problem but only as far as presence-by-name — a
same-named forged table or trigger with a different body, or a coordinated tamper of both the live schema
and its own ledger row, would satisfy a presence check while still not being the schema this design
actually source-pins. This revision replaces presence-by-name with the same three-way (live == ledger ==
source-pinned) exact fingerprint authority every other Phase 8 schema version in this document already
requires.

**Ownership: one shared, lower-layer module, no duplicate constants, no import cycle.** v3/v4 rejected
importing `phase8_execution_schema.py`'s `MIGRATION_VERSION_V6`/`OWNED_SCHEMA_FINGERPRINT_V6` constants
into `store.py` because `phase8_execution_schema.py` already imports `resolve_entry_execution_terms` from
`store.py`, and importing back the other way would create a cycle — but that reasoning only ruled out
defining these constants *in* `phase8_execution_schema.py` and importing them down into `store.py`. It
never considered the direction Section 1 already established for exactly this situation: `store.py` is
already "the lowest of the three layers" (Section 1), already owns cross-layer authorities
`phase8_execution_schema.py` imports *from* it, without inverting anything. The v6 owned-object name
constants, `OWNED_SCHEMA_FINGERPRINT_V6`, and the pure fingerprint function that hashes them
(`compute_owned_schema_fingerprint_v6`) are therefore owned by `store.py`, exactly like
`MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS`/`resolve_entry_execution_terms` already are.
`phase8_execution_schema.py`'s own `migrate_phase8_execution_schema_v6`/`verify_v6_schema_authority`
import `MIGRATION_VERSION_V6`, the v6 owned table/trigger name constants, `OWNED_SCHEMA_FINGERPRINT_V6`,
and `compute_owned_schema_fingerprint_v6` from `store.py` — the same existing edge direction
(`phase8_execution_schema.py` → `store.py`), never inverted, and there is exactly one definition of each
constant and of the fingerprint function, never two independently-hardcoded literals that a cross-module
regression test must pin together (the prior "hardcoded literal pinned by a dedicated regression test"
design is superseded — there is nothing left to drift apart, since there is only one copy). `store.py`
gains two typed exceptions and one exact preflight function, both used at every one of T2a/T2a-replay/
T2b/recovery (Section 4/5's own `_verify_oec_binds_to_v5` invocation points, listed above):

```python
MIGRATION_VERSION_V6 = "phase_8_execution_v6"
_V6_OWNED_TABLE_NAME = "oto_expected_child_protective_limits"
_V6_OWNED_TRIGGER_NAMES = (
    "trg_oto_expected_child_protective_limits_immutable_update",
    "trg_oto_expected_child_protective_limits_immutable_delete",
    "trg_oto_expected_child_protective_limits_relationship_shape",
)
OWNED_SCHEMA_FINGERPRINT_V6 = "<literal hex constant, computed once by the implementing slice's own
test harness from the exact final v6 DDL text, exactly like every other OWNED_SCHEMA_FINGERPRINT_V*
constant in phase8_execution_schema.py>"


def compute_owned_schema_fingerprint_v6(conn: sqlite3.Connection) -> str:
    """sha256 hex over the live sqlite_master `sql` text of exactly the v6-owned table and its three
    triggers (_V6_OWNED_TABLE_NAME, _V6_OWNED_TRIGGER_NAMES), ordered deterministically -- mirrors
    every compute_owned_schema_fingerprint_v*'s existing shape in phase8_execution_schema.py, scoped to
    v6's own four object names only, and defined here (not phase8_execution_schema.py) so both
    store.py's own T2a/T2b preflight and phase8_execution_schema.py's migration/verifier read the
    identical function -- no duplicate literal, no import cycle."""


class V6CompanionSchemaAuthorityMissingError(T2aBindingViolationError):
    """Raised by _require_v6_companion_schema_authority, fail-closed, before any DML/SELECT this
    connection's T2a or T2b call would otherwise attempt against oto_expected_child_protective_limits,
    when schema_migrations itself, the v6 ledger row, the v6 table, or any v6 trigger is absent --
    never lets sqlite3.OperationalError: no such table/trigger be the boundary a caller must catch."""


class V6CompanionSchemaAuthorityDriftError(T2aBindingViolationError):
    """Raised by _require_v6_companion_schema_authority, fail-closed, when schema_migrations, the v6
    table/triggers, and OWNED_SCHEMA_FINGERPRINT_V6 are all present by name but do not three-way agree
    -- covers both a same-named forged table/trigger (a different body than what was migrated, so its
    live fingerprint disagrees with the ledger and/or the source-pinned constant) and a coordinated
    tamper of the live schema together with its own ledger row (live and ledger could then agree with
    each other while both disagree with the immutable source-pinned constant)."""


def _require_v6_companion_schema_authority(conn: sqlite3.Connection) -> None:
    """Typed, SELECT-only, zero-DML exact authority preflight. First confirms schema_migrations itself
    exists via sqlite_master -- never issuing a SELECT against schema_migrations before confirming it
    exists, so a connection that has not even run migrate_phase8_execution_schema (v1) yet fails typed,
    not with sqlite3.OperationalError. Then confirms the v6 ledger row, the v6 table, and each of its
    three triggers are all present by name. Then requires compute_owned_schema_fingerprint_v6(conn)
    (live) == the v6 ledger row's own schema_fingerprint column (ledger) == OWNED_SCHEMA_FINGERPRINT_V6
    (source-pinned) -- never merely live == ledger, since a coordinated schema+ledger tamper could
    otherwise forge both together, and never merely presence-by-name."""
    schema_migrations_table_row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations'"
    ).fetchone()
    if schema_migrations_table_row is None:
        raise V6CompanionSchemaAuthorityMissingError(
            "v6 companion schema authority missing before T2a/T2b: schema_migrations itself does not "
            "exist on this db_path -- migrate_phase8_execution_schema (v1) must run first"
        )
    ledger_row = conn.execute(
        "SELECT schema_fingerprint FROM schema_migrations WHERE migration_version = ?",
        (MIGRATION_VERSION_V6,),
    ).fetchone()
    table_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
        (_V6_OWNED_TABLE_NAME,),
    ).fetchone()
    trigger_rows = {
        name: conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?", (name,)
        ).fetchone()
        for name in _V6_OWNED_TRIGGER_NAMES
    }
    missing = [
        label
        for label, row in (
            ("ledger", ledger_row),
            ("table", table_row),
            *((f"trigger:{name}", row) for name, row in trigger_rows.items()),
        )
        if row is None
    ]
    if missing:
        raise V6CompanionSchemaAuthorityMissingError(
            f"v6 companion schema authority missing before T2a/T2b: {missing!r} -- "
            "migrate_phase8_execution_schema_v6 must run on this db_path first"
        )
    live_fingerprint = compute_owned_schema_fingerprint_v6(conn)
    ledger_fingerprint = ledger_row["schema_fingerprint"]
    if not (live_fingerprint == ledger_fingerprint == OWNED_SCHEMA_FINGERPRINT_V6):
        raise V6CompanionSchemaAuthorityDriftError(
            f"v6 companion schema authority has drifted before T2a/T2b: live={live_fingerprint!r} "
            f"ledger={ledger_fingerprint!r} source-pinned={OWNED_SCHEMA_FINGERPRINT_V6!r}"
        )
```

`t2a_presubmit_admission` calls `_require_v6_companion_schema_authority(conn)` once, at the very top of
its own `_unit_of_work`, before either the replay-detection branch or the fresh-insert branch runs —
so a missing/drifted v6 schema rejects identically whichever branch a given call would otherwise have
taken, always before any DML. `t2b_response_ingestion` (and, transitively, `OtoSubmitter.recover`, since
it calls the same method) calls it once at its own top too, before its first joined `SELECT` — so a
missing v6 table never surfaces as `sqlite3.OperationalError` there either, "missing or drifted authority
rejects before mutation" now holding for every one of T2a/T2a-replay/T2b/recovery, not only the
fresh-insert path. `tests/test_admission_store.py` gains
`test_t2a_rejects_when_schema_migrations_table_absent` (a bare connection that has never run any Phase 8
migration, asserting `V6CompanionSchemaAuthorityMissingError` and never a raw `sqlite3.OperationalError`),
`test_t2a_rejects_typed_on_forged_same_name_v6_table_or_trigger` (drops and recreates
`oto_expected_child_protective_limits`, or one of its triggers, with a schema-compatible but differently
shaped body via raw `DROP`/`CREATE`, then asserts `V6CompanionSchemaAuthorityDriftError`), and
`test_t2a_rejects_typed_on_coordinated_ledger_live_v6_drift` (raw-`UPDATE`s the v6 ledger row's own
`schema_fingerprint` to match a hostilely-altered live schema's new fingerprint, so live == ledger but
both disagree with `OWNED_SCHEMA_FINGERPRINT_V6`, asserting `V6CompanionSchemaAuthorityDriftError`) —
each run under both plain `python -m pytest` and `python -O -m pytest`.

**Migration ownership, layering, and the v5 dependency.** `migrate_phase8_execution_schema_v6(conn, *,
config_dir: Path = DEFAULT_CONFIG_DIR, fail_at=None, now=None)` now requires, in order: `MIGRATION_VERSION`
(v1) plus the sealed prerequisite tables `oto_expected_children` and `contingent_protective_authorizations`
existing, **and `verify_v5_schema_authority(conn)`** (wrapped into a new
`Phase8ExecutionSchemaV6PrerequisiteError` on failure, mirroring v4/v5's own wrapping pattern) — since
v6's own rows now FK-reference v5's table, it must never be installable on a connection where v5 itself
is absent or drifted. It gains the same `config_dir` keyword v5 gained (Finding F3/F5), threaded to
`register_phase8_execution_sql_functions(conn, config_dir=config_dir)` even though v6's own DDL/trigger
needs no UDF itself — v6 still runs on the same connection v5 and every earlier migration already
registered functions on, and every migration in this file registers unconditionally on every call
(Section 3, step 1) for exactly this reason: a later migration's connection must never depend on
whichever earlier migration happened to run last. Its first-APPLY/NOOP contract, source-pinning, and
fail-closed drift behavior otherwise mirror Section 3's v5 contract exactly (own `NEW_TABLE_DDL_V6`,
`TRIGGER_DDL_V6`, `OWNED_SCHEMA_FINGERPRINT_V6` — the last imported from `store.py`, not redefined here;
see the exact-authority ownership design above). `verify_v6_schema_authority(conn)` (called on the NOOP
branch, mirroring `verify_v5_schema_authority`'s own shape) calls `verify_v5_schema_authority(conn)`
first (the ancestor chain, which stays owned here since it is specific to this module's own migration
sequence), then reuses the identical `store.py`-owned `compute_owned_schema_fingerprint_v6`/
`OWNED_SCHEMA_FINGERPRINT_V6` this section's `_require_v6_companion_schema_authority` also uses for its
own three-way live/ledger/source-pinned comparison — one fingerprint function, one constant, two callers
(the ancestor-chained migration-time verifier here, and the ancestor-free T2a/T2b preflight in
`store.py`), never two independently-computed fingerprints that could silently disagree.

`store.py` (Phase 7A) still never imports `phase8_execution_schema.py`. `AdmissionStore._unit_of_work`
is unchanged, still calling only `init_schema(conn)`. Per the corrected call-site inventory above, the
actual production caller that must run `migrate_phase8_execution_schema_v1` through `_v6`, in order, on
the same `db_path` before any `t2a_presubmit_admission`/`OtoSubmitter.submit` call, is
**`RiskContextService._ensure_schema`** (Section 3) — whichever future orchestration component wires
`RiskContextService` and `AdmissionStore`/`OtoSubmitter` together on a shared `db_path` must call
`RiskContextService._ensure_schema` (or run the equivalent six-call sequence itself) strictly first;
this document names that precondition explicitly rather than asserting a gateway already enforces it.
Tests that construct `AdmissionStore`/`OtoSubmitter` in isolation
(`tests/test_admission_store.py`, `tests/test_oto_submitter.py`) call the full
`migrate_phase8_execution_schema` → `_v2` → `_v3` → `_v4` → `_v5` → `_v6` sequence explicitly in their
own fixture setup, on the same connection, before invoking `t2a_presubmit_admission`/`submit` —
documented inline as "mirrors `RiskContextService._ensure_schema`'s required ordering (Section 3)."
This precondition — v1 through v6 already migrated before any `t2a_presubmit_admission`/
`t2b_response_ingestion` call — is what makes `_verify_oec_binds_to_v5`'s own `SELECT`
schema-safe: it assumes v5's *table* already exists (a precondition, not something it re-verifies
itself) and only ever raises `AdmissionRowMissingError` for the narrower, expected runtime case of
this specific `parent_client_order_id`'s v5 *row* not yet being written (the caller ordering v5's own
write, inside `RiskContextService.evaluate_and_admit_entry`'s transaction, strictly before T2a — Section
8 — was skipped or raced). `_require_v6_companion_schema_authority` is the one check in this design that
*does* verify its own schema's presence and exact authority rather than assume it, precisely because
Finding F2's scope was "a missing v6 schema must never surface as a raw driver exception" — v5's
table-level absence remains a
documented precondition violation (Section 8), covered by `RiskContextService._ensure_schema`'s own
ordering guarantee and by every isolated test fixture reproducing that same six-call sequence, not by a
second runtime preflight in `store.py`. `AdmissionRowMissingError`,
`V6CompanionSchemaAuthorityMissingError`, and `V6CompanionSchemaAuthorityDriftError` are all typed, all
fail closed inside the still-open T2a transaction (which then rolls back), and none ever surfaces a raw
`sqlite3.OperationalError` to a caller of `t2a_presubmit_admission`/`t2b_response_ingestion` for the
failure modes each is actually responsible for.
`tests/test_admission_store.py` gains `test_t2a_rejects_before_any_dml_when_v6_schema_missing` and
`test_t2b_rejects_before_any_select_when_v6_schema_missing`, each constructing a connection that runs
only `migrate_phase8_execution_schema` → `_v2` → `_v3` → `_v4` → `_v5` (never `_v6`), asserting
`V6CompanionSchemaAuthorityMissingError` is raised and that neither `oto_expected_children` nor
`orders` gained any new row.

### 5. `AdmissionStore` T2a/T2b: shape resolution, limit-price economics, companion insert, replay (Finding F2 fix)

`t2a_presubmit_admission`, `_require_parent_order_terms_agree`, and
`_require_expected_child_binds_to_cpa` resolve `(expected_order_type, expected_time_in_force,
expected_protective_order_type)` once via `resolve_entry_execution_terms` (Section 1), keyed by the
reservation's own `symbol` and `self._config_dir`. The parent-TIF check and the expected-child-TIF
check both compare against `expected_time_in_force`. `expected_child["order_type"] != "stop"` (line
1686) becomes `!= expected_protective_order_type`. A new limit-price economics check, gated on
`expected_protective_order_type == "stop_limit"`, mirrors the existing stop-vs-parent-limit check:

```python
if expected_protective_order_type == "stop_limit":
    if expected_child["limit_price"] is None:
        raise T2aBindingViolationError(
            "expected_child limit_price is required when protective_order_type is 'stop_limit'"
        )
    real_limit_price = float(
        from_scaled_int(expected_child["limit_price"], expected_child["price_scale"])
    )
    AdmissionStore._require_finite_positive_at_scale(
        "expected_child limit_price", real_limit_price, expected_child["price_scale"]
    )
    if real_limit_price >= real_stop_price:
        raise T2aBindingViolationError(
            "expected_child limit_price must be strictly below its own stop_price"
        )
elif expected_child["limit_price"] is not None:
    raise T2aBindingViolationError(
        "expected_child limit_price must be None for protective_order_type 'stop'"
    )
```

`t2a_presubmit_admission`'s `_unit_of_work` calls `_require_v6_companion_schema_authority(conn)`
(Section 4) once, at its very top, before either the replay-detection branch or the fresh-insert branch
runs. `_insert_oto_expected_children_row` (`store.py:869`) is unchanged. Immediately after it, in the
*same already-open* T2a transaction, `_verify_oec_binds_to_v5` (Section 4) runs first — reading the
just-inserted OEC row back joined against v5 and, when present, the companion row — raising
`T2aBindingViolationError`/`AdmissionRowMissingError` before the companion INSERT on any
v5-disagreement (the earlier OEC INSERT is transaction-rollback-safe), including an additional
in-hand comparison of the returned row's `order_type`/`stop_price`/`price_scale` against
`expected_child.order_type`/`expected_child.stop_price`/`expected_child.price_scale` and an
independent comparison of `protective_limit_price_scaled` against `expected_child.limit_price` —
and only then is the companion row inserted with exactly its four columns:
`(expected_child_spec_id, parent_client_order_id, expected_child.order_type, expected_child.limit_price)`
— no `canonical_json`/`content_hash`/`created_at` to compute or persist (Finding F1).

**T2a replay: shared full-graph verifier first, then joined recompute/compare, SELECT-only rejection, no
adoption (Finding F2 fix, and this revision's Finding 1 fix).**
`_require_t2a_replay_matches_persisted` (`store.py:905`) is the existing method both a genuine retry
and a conflicting replay pass through — its own docstring already states this is a "reloaded... and
compared, field by field" check that runs *before* any further mutation. Its first line is now a call to
`_verify_oec_binds_to_v5(conn, parent_client_order_id=...)` (Section 4) — because OEC carries no
immutability trigger, a replay must independently re-confirm the OEC row itself has not drifted from v5
since the original T2a, not merely trust that the INSERT-time relationship-shape trigger passed once. It
is then extended, not duplicated: its `existing_expected` argument comes from the joined query below
(replacing the bare `SELECT * FROM oto_expected_children WHERE parent_client_order_id = ?` at
`store.py:623` with the same join Section 4's T2b query uses), and its comparison loop gains
`limit_price` alongside the existing `order_type`/`time_in_force`/etc. fields:

```sql
SELECT oec.*, ocpl.protective_order_type AS expected_protective_order_type,
       ocpl.limit_price AS expected_limit_price
FROM oto_expected_children oec
LEFT JOIN oto_expected_child_protective_limits ocpl
  ON ocpl.expected_child_spec_id = oec.expected_child_spec_id
WHERE oec.parent_client_order_id = ?
```

The `LEFT JOIN` (not `INNER JOIN`) is deliberate: it lets `_require_t2a_replay_matches_persisted`
distinguish "OEC row exists, companion row also exists" (the only state the atomic T2a insert should
ever produce) from "OEC row exists, companion row missing" (a state that should be structurally
impossible given the atomic insert, but must still be handled explicitly rather than assumed away). If
`expected_protective_order_type IS NULL` (companion row missing) on what is otherwise a replay path,
`_require_t2a_replay_matches_persisted` raises `AdmissionRowMissingError` immediately — **this method
never inserts, backfills, or "adopts" a companion row for a pre-existing OEC row; a T2a replay is
exclusively a SELECT-and-compare operation, never a write path.** If the companion row is present, its
`expected_protective_order_type`/`expected_limit_price` are compared against `expected_child.order_type`/
`expected_child.limit_price` exactly like every other field in the existing comparison loop, raising
`T2aBindingViolationError` on any mismatch, never re-deriving or overwriting the persisted values.
`tests/test_admission_store.py` gains `test_t2a_replay_detects_conflicting_limit_price`,
`test_t2a_replay_accepts_identical_limit_price_retry`, and
`test_t2a_replay_raises_on_oec_present_without_companion_row` (constructed via direct SQL insert of an
OEC row with no companion row, simulating the otherwise-impossible drift state, asserting
`AdmissionRowMissingError` and that no companion row is silently created).

`t2b_response_ingestion` (`store.py:1724`) calls `_require_v6_companion_schema_authority(conn)` once,
at its own top, before its first `SELECT` — so a v6-absent `db_path` reaches `OtoSubmitter.recover`
(which calls this same method) as `V6CompanionSchemaAuthorityMissingError`, never
`sqlite3.OperationalError`. Immediately after, it calls `_verify_oec_binds_to_v5(conn,
parent_client_order_id=...)` (Section 4) — so both a fresh T2b ingestion and, transitively,
`OtoSubmitter.recover` (which calls this same method) independently re-confirm OEC still binds to v5
before either proceeds, rather than trusting T2a's own now-possibly-stale INSERT-time proof. Its initial
expected-row query then changes from
`SELECT * FROM oto_expected_children WHERE parent_client_order_id = ?` to the same join shown above
(as an `INNER JOIN` here, since a missing companion row at T2b time — after T2a already succeeded — is
an unambiguous integrity fault, not a replay-vs-fresh ambiguity): a missing companion row raises
`AdmissionRowMissingError` fail-closed, matching the existing "no oto_expected_children row — T2a must
run first" branch immediately above it. `_spec_mismatch` (`store.py:2276`) gains
`("limit_price", expected_row["expected_limit_price"], child.limit_price)`. `_materialized_child_mismatch`
(`store.py:2292`) extends its existing `orders` join's `SELECT` list with the already-generic
`o.limit_price` column and adds the matching comparison. Because both T2b's fresh-ingestion and its
already-resolved-replay path share this one `t2b_response_ingestion` method, and `OtoSubmitter.recover`
(`oto_submitter.py:165`) calls the same method, the companion row is authenticated identically on first
ingestion, on an identical replay, and on crash recovery.

### 6. OTO port/model extension: explicit child shape, required-but-nullable, no default (Finding 6 fix, models half)

`ExpectedChildSpec` and `ResolvedChildEvidence` (`src/tradebot/execution/admission/models.py`) both
gain `limit_price: int | None` (scaled at the model's existing `price_scale` field) — **no `= None`
default.** Both are pydantic `BaseModel`s with `model_config = ConfigDict(frozen=True)`; a field with
no default is required by pydantic's own validation regardless of its declared type's nullability, so
`limit_price` is required-but-nullable: every constructor call must state `limit_price=None` or
`limit_price=<int>` explicitly, and a call site that forgets the argument entirely raises
`pydantic.ValidationError` at construction time rather than silently defaulting to `None` (which, for
an equity/`"stop"` row, would coincidentally look correct and mask a caller that genuinely forgot to
thread the value for a future `"stop_limit"` caller).

`OtoOrderPort.submit_oto` (`oto_submitter.py:66`) gains two required keyword parameters, no default:

```python
def submit_oto(
    self, *, client_order_id: str, symbol: str, quantity: float, limit_price: float,
    time_in_force: str, stop_price: float, child_order_type: str, child_limit_price: float | None,
) -> OtoParentSubmissionResult: ...
```

`OtoSubmitter.submit` (`oto_submitter.py:90`) gains matching required parameters
(`protective_order_type: str, protective_limit_price: int | None`), threads
`real_protective_limit_price = float(from_scaled_int(protective_limit_price, price_scale))` when not
`None`, builds `ExpectedChildSpec(..., order_type=protective_order_type,
limit_price=protective_limit_price)` instead of the hardcoded `order_type="stop"`, and forwards both
new fields to `self._port.submit_oto(..., child_order_type=protective_order_type,
child_limit_price=real_protective_limit_price)`. The eventual production caller of
`OtoSubmitter.submit` (whichever component wires `RiskContextService` and `OtoSubmitter` together —
Section "No production orchestration gateway exists yet") supplies `protective_order_type`/
`protective_limit_price` straight from the v5 evidence `RiskContextService` just persisted (Section 3)
— never recomputed independently a second time.

**Every existing caller enumerated and updated, none left on an implicit default (Finding F4 fix —
`grep -rln "ExpectedChildSpec(\|ResolvedChildEvidence(" tests` at the time this correction was written
returns exactly seven files, all listed below; v3 named only two of them and deferred the rest to an
unenumerated "at implementation time" grep):**

- `tests/test_oto_submitter.py`'s fake `OtoOrderPort` implementation gains the two new keyword
  parameters on its own `submit_oto`, and every existing equity-path test call is updated to pass
  `child_order_type="stop", child_limit_price=None` explicitly; every `ExpectedChildSpec(...)`/
  `ResolvedChildEvidence(...)` construction in this file gains `limit_price=None`.
- `tests/test_admission_store.py`: every existing `ExpectedChildSpec(...)`/`ResolvedChildEvidence(...)`
  construction gains `limit_price=None`.
- `tests/phase7b_admission_testkit.py` (a shared fixture module, not itself collected by pytest —
  imported only by `tests/test_admission_store.py` and `tests/test_oto_submitter.py`, so it needs no
  gate command of its own): its two `ExpectedChildSpec(...)` constructions gain `limit_price=None`.
- `tests/test_oto_protection_store.py`: its `ExpectedChildSpec(...)`/`ResolvedChildEvidence(...)`
  constructions gain `limit_price=None` — this file is otherwise Slice 3's own territory (OTO
  protective-order lifecycle/writer contracts), not a cross-slice touch.
- `tests/test_phase7b_entry_reservation_admission.py`, `tests/test_phase8_execution_schema.py`, and
  `tests/backtest/test_execution.py` each construct `ExpectedChildSpec`/`ResolvedChildEvidence`
  directly for their own (Slice 2/1/4-owned, respectively) purposes unrelated to this field addition;
  each gains a narrow, constructor-argument-only `limit_price=None` on every existing call (TDD slice
  decomposition, Slice 3, states which slice actually lands this one-line-per-call edit and why its own
  gate must re-run all three files).
- `SimulatedExecutionHandler.submit_oto` (`backtest/execution.py:1040`, Section 7) gains the same two
  required keyword parameters.
- `SimulatedExecutionHandler.submit`'s parent-linked-child guard (`backtest/execution.py:475`) changes
  from `instruction.order_type is not OrderType.STOP` to `instruction.order_type not in
  (OrderType.STOP, OrderType.STOP_LIMIT)`, and — when `OrderType.STOP_LIMIT` — additionally requires
  `instruction.limit_price is not None`.

This is the **one** shared boundary: backtest (`SimulatedExecutionHandler`), and any future paper/live
handler, both implement the same extended `OtoOrderPort`/`replace_protection` contract. No
broker-endpoint or Alpaca type appears in `oto_submitter.py`.

### 7. Simulator: persistent STOP_LIMIT activation, conservative OHLC sequencing, post-cost limit enforcement, pre-mutation side rejection (Findings 8 and 3-of-the-original-nine "post-cost" fix)

`_SUPPORTED_ORDER_TYPES` (`backtest/execution.py:80`) gains `OrderType.STOP_LIMIT`. `submit`'s
fail-closed per-type shape block (lines 410-424) gains a third `elif`, **rejecting a BUY STOP_LIMIT
pre-mutation** (Finding 8 fix — v2's draft only raised for `side is not SELL` deep inside
`_reference_price`, which runs during `on_bar`, strictly *after* `submit`/`submit_oto` had already
written `self._orders[...]` and every other per-order dict; that is a post-mutation rejection):

```python
elif instruction.order_type is OrderType.STOP_LIMIT:
    if instruction.stop_price is None or instruction.limit_price is None:
        raise ValueError(
            "submit: a STOP_LIMIT order requires exactly stop_price and limit_price"
        )
    if instruction.side is not OrderSide.SELL:
        raise ValueError("submit: STOP_LIMIT is only implemented for SELL")
```

`_reference_price`'s own `if order.side is not OrderSide.SELL: raise` (v2's draft) is removed as
now-unreachable defense-in-depth *duplication* — the guard above is what actually prevents a BUY
STOP_LIMIT from ever reaching `self._orders`; `_reference_price` may keep a narrower `assert`-style
invariant comment instead of a raise, since by the time any order reaches `_reference_price` the
`submit`-time guard has already run.

**Persistent per-order activation state, staged atomically with the rest of the bar (Finding 8 fix,
"atomically stage activation").** This handler's existing `on_bar` already runs a strict two-phase
"plan against local pending copies, then `PortfolioLedger.preflight_bar` the whole batch, then commit"
discipline (`backtest/execution.py:1266-1332`) specifically so no order's state is written to `self`
before the entire bar is proven fillable. v2's draft described `_stop_limit_activated` as a `self`
dict "written only after `PortfolioLedger.preflight_bar` has proven the whole bar" but never actually
threaded it through the existing `pending_orders`/`pending_filled_quantity`/... local-copy machinery —
so in practice it would have been mutated during Phase 1 planning, before `preflight_bar` runs, exactly
the atomicity violation Finding 2 (of the *original* nine-finding remediation this document already
incorporates) prohibits. The corrected design adds one more local pending copy, exactly like the four
that already exist:

```python
self._stop_limit_activated: dict[str, bool] = {}
"""client_order_id -> whether a STOP_LIMIT order has already triggered as of a prior committed bar.
Absence (via .get(..., False)) means not yet activated. Never reset."""
```

`on_bar`'s Phase 1 gains `pending_stop_limit_activated = dict(self._stop_limit_activated)`, threaded
into `_plan_fill_one` as a new keyword parameter (alongside `pending_orders`, `pending_filled_quantity`,
etc.); `_plan_fill_one`'s return type widens from `tuple[_FillPlan | None, Decimal]` to
`tuple[_FillPlan | None, Decimal, bool | None]`, where the third element is the STOP_LIMIT order's
newly-computed `activated` value (`None` for every non-STOP_LIMIT order, unchanged behavior). Phase 1's
loop writes `pending_stop_limit_activated[client_order_id] = activated` whenever the third element is
not `None`, **whether or not a fill resulted** (an activation-only, no-fill bar still updates the
pending copy). Phase 2, after `preflight_bar` succeeds, gains one line alongside the existing commit
loop: `self._stop_limit_activated.update(pending_stop_limit_activated)` — the entire bar, fills and
activation-only transitions alike, commits atomically together, or (on a `preflight_bar` failure)
neither commits at all, exactly matching every other piece of this bar's state.

**Conservative OHLC sequencing** (`_reference_price`'s new `OrderType.STOP_LIMIT` branch, signature
widened to `(order, bar, activated) -> tuple[Decimal | None, bool]` for this one branch only):

```python
if order.order_type is OrderType.STOP_LIMIT:
    stop = Decimal(str(order.stop_price))
    limit = Decimal(str(order.limit_price))
    if already_activated:
        return (max(limit, open_) if high >= limit else None), True
    if open_ <= stop:
        return (max(limit, open_) if high >= limit else None), True
    if low <= stop:
        close_ = Decimal(str(bar.close))
        return (max(limit, close_) if close_ >= limit else None), True
    return None, False
```

`open_ <= stop`: the stop already held at this bar's first tradable instant, so the whole bar's `high`
is known to occur at-or-after activation. `low <= stop` but `open_ > stop`: activates *during* this
bar, but OHLC carries no intrabar ordering between `low` and `high`, so `high` cannot be trusted; only
`close` (guaranteed to occur after every intrabar print, including the trigger) is a legitimate
same-bar fill reference. `already_activated`: every instant of this bar occurs after a strictly earlier
bar's activation, so the full `high`/`open` reference is trustworthy, exactly like an ordinary resting
LIMIT sell.

**Post-cost limit enforcement — the missing piece (Finding 8 fix, "post-cost fills can violate
limits").** v2's draft proved only that the *pre-cost* `reference_price` returned by `_reference_price`
never falls below `limit` (`max(limit, ...)` in every branch above). But `_plan_fill_one`
(`backtest/execution.py:1364-1378`) applies `execution_price = self._cost_model.execution_price(order.side,
reference_price)` **after** `_reference_price` returns — and `CompositeCostModel`'s constituents
(`BasisPointSpread`, `BasisPointSlippage`, `backtest/costs.py:258-284`) both *subtract* their bps
adjustment from `reference_price` for a SELL. A `reference_price` sitting exactly at `limit` (the
`max(limit, ...)` floor) minus any positive spread/slippage is strictly below `limit` — the simulator's
own cost model can push a SELL STOP_LIMIT fill below the price the child order guarantees it will never
fill below, which a real broker's exchange-enforced limit would never allow. This is fixed in
`_plan_fill_one`, immediately after computing `execution_price` and only for
`order.order_type is OrderType.STOP_LIMIT`:

```python
if order.order_type is OrderType.STOP_LIMIT and execution_price < Decimal(str(order.limit_price)):
    # Real broker semantics: a STOP_LIMIT child never fills below its own limit price, even after
    # spread/slippage. This bar produced a pre-cost reference price at-or-above the limit (the
    # _reference_price guarantee above), but cost-adjustment alone would push the realized fill
    # below it -- so this bar produces no fill for this order at all, not a floored/clamped fill
    # (clamping would silently absorb the cost model's adverse adjustment into the counterparty's
    # loss instead of modeling the order failing to execute, which is what a real exchange does).
    # `activated` (already computed above) is still returned/staged -- the order remains open,
    # already-triggered, for the next bar, exactly like the gap-below-limit case below.
    return None, Decimal(0), activated
```

This is checked strictly before any `Fill`/`_FillPlan`/commission computation for this order this bar,
so a rejected-by-cost bar mutates nothing beyond the already-atomic `pending_stop_limit_activated`
update described above.

**Cross-bar activation, gap-below-limit recovery, and replay/snapshot behavior** are unchanged from the
mechanism above: once `already_activated` is `True`, evaluation uses the same `high >= limit` reference
an ordinary STOP-turned-limit fill would use; if a bar activates with no fill (either because `close`
never reached `limit`, or because of the new post-cost rejection above) and no later bar's `high`
reaches back up to `limit`, the order remains open and unfilled indefinitely — the concrete
manifestation of Section 2's stated invariant that a STOP_LIMIT order bounds fill price, never maximum
loss. `_stop_limit_activated` needs no explicit serialize/deserialize step for the same reason every
other `self._...: dict[str, ...]` field doesn't (this handler is constructed fresh once per backtest
run).

**`submit_oto`** (`backtest/execution.py:1040`) gains **required** `child_order_type: str` and
`child_limit_price: float | None` keyword parameters. Any `TimeInForce` value is accepted for `tif`
(both `DAY` and `GTC` are already legal per `core.models.TimeInForce`), but `child_order_type` must be
exactly `"stop"` or `"stop_limit"`:

- `"stop"`: `child_limit_price` must be `None`; child constructed as today (`OrderType.STOP`, no
  `limit_price`).
- `"stop_limit"`: `child_limit_price` must be a positive, exact-at-`price_scale` float strictly below
  `stop_price`; child constructed as `OrderType.STOP_LIMIT` with both `stop_price` and `limit_price`
  set, and `self._stop_limit_activated[child_client_order_id] = False` initialized at submission.

`ResolvedChildEvidence`'s `order_type`/`limit_price` mirror the real values in both cases. The existing
replay-match comparison gains `existing.child.order_type == child_order_type` and (when applicable) a
`limit_price` equality check.

**`replace_protection`** (`backtest/execution.py:651`) authenticates whichever shape the OTO record
actually holds:

- `child_evidence.order_type != "stop"` / `target.order_type is not OrderType.STOP` become membership
  checks against `{"stop", "stop_limit"}`, both sides required to be the same one, still exactly
  authenticated against the immutable OTO record.
- When the target is `stop_limit`, a new check parallels the existing stop-price parity check:
  `to_scaled_int(Decimal(str(target.limit_price)), child_evidence.price_scale,
  RoundingDirection.FLOOR) != child_evidence.limit_price` fails closed exactly like the stop-price
  mismatch does.
- The replacement is always a standalone MARKET SELL matching the target's own `time_in_force`,
  regardless of `order_type`. If the target is currently `activated=True`, `replace_protection` still
  cancels/replaces it exactly as it would a live, unfilled plain STOP; `self._stop_limit_activated` is
  left stale-but-inert for the now-canceled `target_client_order_id`.

**Hostile/ambiguous/wrong-shape/zero-DML rules, all-five implications:**

- A `submit_oto` call naming `child_order_type="stop_limit"` with `child_limit_price=None`, or vice
  versa, raises `ValueError` before any order/state mutation.
- A `submit` (not `submit_oto`) carrying `OrderType.STOP_LIMIT` with only one of
  `stop_price`/`limit_price` set, or a `side` other than `SELL`, is rejected by the new `elif` block
  above, pre-mutation.
- `replace_protection` against a target whose `order_type` is neither `"stop"` nor `"stop_limit"`, or
  whose `child_evidence.order_type` disagrees with `target.order_type`, continues to fail via the
  existing "stored target disagrees with its OTO authority" `ValueError`.
- Exact replay: a `submit_oto`/`replace_protection` retry with identical shape fields is idempotent;
  any field disagreeing raises the existing "conflicting retry" `ValueError`.
- Zero-DML/zero-mutation: every new validation above runs before `self._orders[...]`/
  `self._oto_by_parent[...]`/`pending_stop_limit_activated[...]`/any other internal or pending dict is
  written.

### 8. Transaction ownership, crash ordering, predecessor pins

- **Risk admission transaction (v5-only).** `RiskContextService.evaluate_and_admit_entry`'s existing
  `BEGIN IMMEDIATE` (`risk_context_service.py:1697`) writes the `executable_entry_protective_specs`
  (v5) row and nothing else new — no `executable_entry_specs` (v2) row is ever written by this or any
  other call site from this design onward.
- **T2a (old OEC + new companion, atomically, bound to v5).** `AdmissionStore.t2a_presubmit_admission`'s
  existing `_unit_of_work` (`store.py:229`) first calls `_require_v6_companion_schema_authority`
  (Section 4, Finding F2), then writes the unchanged `oto_expected_children` row, then
  `_verify_oec_binds_to_v5` (Section 4) reads OEC-joined-to-v5 and raises pre-mutation on disagreement,
  then the four-column companion row is written — all inside that one already-open transaction. The same
  `_verify_oec_binds_to_v5` call is repeated, standalone, at the top of T2a replay, T2b, and (via
  `t2b_response_ingestion`) recovery, since OEC carries no immutability trigger and so cannot be trusted
  to still agree with v5 merely because it once did at INSERT time (Finding 1, this revision).
- **No transaction spans a broker RPC.** `OtoSubmitter.submit` still calls `self._port.submit_oto(...)`
  strictly *after* `t2a_presubmit_admission` returns and its transaction has already committed.
  `t2b_response_ingestion` opens its own, separate `_unit_of_work` after the RPC returns.
- **Crash ordering.** If the risk-admission transaction commits, v5's row is durable evidence a
  crash-recovery caller can re-read to reconstruct the exact `protective_order_type`/
  `protective_limit_price`/`policy_buffer_bps` it used the first time. If T2a's transaction commits,
  both the OEC and companion rows are durable together, already cross-verified against v5 at insert
  time; if the subsequent broker RPC is lost, `OtoSubmitter.recover` resolves T2b from `recover_oto`'s
  explicit-nested lookup exactly as it does today, additionally authenticated against the companion
  row's `limit_price`.
- **Predecessor pins, restated exactly (Finding 2 fix).** `verify_v5_schema_authority` requires, in
  order: `verify_v4_schema_authority` (v1→v2→v3→v4, plus v4's own Phase 7B/7D/7E requirements), then
  v5's own ledger checksum, then the three-way live/ledger/source-pinned fingerprint match.
  `migrate_phase8_execution_schema_v6` requires v1, the sealed Phase 7A OEC/CPA tables, **and
  `verify_v5_schema_authority`** (Section 4) — no longer a disjoint chain. `_ensure_schema`
  (Section 3) is the one call site responsible for running all six migrations, in order, before any
  T2a/T2b/OTO-submission call on the same `db_path`; isolated test fixtures reproduce that same
  six-call order explicitly.

## Rejected alternatives

- **Simulator-only translation** (teaching `SimulatedExecutionHandler` to infer `stop_limit`/`gtc` from
  `symbol` itself) is rejected: it would create a second, paper/live-divergent authority for exactly
  the mapping Section 1 already owns once.
- **A separate crypto path** (a second `OtoSubmitter`/`AdmissionStore`/`SimulatedExecutionHandler`, or
  an `if symbol == "BTC/USD"` branch anywhere in the engine/strategy layer) is rejected. **Dual-writing
  v2 and v5** is rejected per the brief's explicit instruction.
- **Reusing `resolve_expected_target_time_in_force`/`phase8_expected_time_in_force_for_symbol` (v4's
  exit-side authority, and its already-registered SQL function name) for the entry side** is rejected
  twice over: it conflates two independently-versioned policy authorities, and (Finding 7) repointing
  the already-registered function name would silently break v4's own sealed trigger the moment
  `register_phase8_execution_sql_functions` runs, since that one function-registration call is shared
  by every schema version.
- **A per-bar-optimistic STOP_LIMIT fill rule** (a same-bar `high >= limit` check with no activation
  state, and no post-cost re-check) is rejected as temporally optimistic and, independently, as capable
  of realizing a fill below the child's own limit price once cost-adjustment is applied (Finding 8).
- **`ALTER TABLE oto_expected_children ADD COLUMN limit_price`** is rejected per the brief's explicit
  instruction.
- **A SQL-trigger-side cryptographic re-proof (via a registered `sha256_hex` UDF)** is rejected:
  `AdmissionStore`'s own connections never register any Phase-8 UDF, and registering one there would
  require `store.py` to import `phase8_execution_schema.py`, inverting the dependency direction
  Section 1 exists to avoid. Section 4's UDF-free relationship-shape trigger (join existence,
  membership/inequality predicates) plus the shared Python SELECT-only full-graph authority check
  (`_verify_oec_binds_to_v5`) achieve the same fail-closed guarantee without any new UDF
  registration surface.
- **Keeping v6's `canonical_json`/`content_hash`/`created_at` audit columns from v3's draft** is
  rejected (Finding F1): a self-hash of a four-column row proves only that those columns still equal
  themselves, adding no authority beyond what the relationship-shape trigger already enforces
  structurally at INSERT time, and unlike v5 (whose row is genuine historical evidence a later reader
  authenticates independent of live config), v6 carries no independently-authenticatable content — every
  fact on it is already re-derivable by joining the immutable `oto_expected_children` and
  `executable_entry_protective_specs` rows it FK-references.
- **Letting a missing v6 table surface only as `sqlite3.OperationalError: no such table` from the
  companion `INSERT`/`SELECT` itself** is rejected (Finding F2): that is an untyped, driver-level
  exception no typed caller can distinguish from a genuine data-corruption bug without string-matching
  its message. `_require_v6_companion_schema_authority` makes "v6 schema missing or drifted" a typed,
  SELECT-only, pre-mutation rejection instead.
- **Leaving `_require_v6_companion_schema_authority` a presence-by-name-only check, with
  `MIGRATION_VERSION_V6`/`OWNED_SCHEMA_FINGERPRINT_V6` defined in `phase8_execution_schema.py` and
  pinned to `store.py`'s independently-hardcoded name literals by a dedicated cross-module regression
  test** is rejected (this revision's Finding 2 authority-design correction): presence-by-name accepts a
  same-named forged table/trigger with a different body, and a coordinated tamper of the live schema
  together with its own ledger row, neither of which a name-only check can detect. **Defining the v6
  owned-object constants and `compute_owned_schema_fingerprint_v6` inside `phase8_execution_schema.py`
  and importing them into `store.py`** is separately rejected: `phase8_execution_schema.py` already
  imports `resolve_entry_execution_terms` from `store.py`, so importing anything back would create a
  cycle. The corrected design instead moves ownership of these constants and the fingerprint function
  down into `store.py` itself — already established (Section 1) as the lowest of the three layers, and
  already the *source* of an import `phase8_execution_schema.py` takes, never the other way — so
  `phase8_execution_schema.py`'s own migration/verifier import them from `store.py` (the same existing
  edge direction, not inverted), and `_require_v6_companion_schema_authority` performs the same exact
  live/ledger/source-pinned three-way comparison every other Phase 8 schema version's own verifier
  already performs, with exactly one definition of each constant, never two.
- **Clamping a cost-adjusted STOP_LIMIT fill up to the limit price instead of rejecting the fill** is
  rejected (Finding 8): clamping would silently absorb the cost model's adverse adjustment rather than
  modeling the order failing to execute at all, which is what happens against a real exchange when the
  post-cost price would breach the limit.
- **Claiming or depending on `AdmissionExecutionGateway`** is rejected (Finding 9): it does not exist in
  `src/` and this task may not create it; every ordering claim in this design is instead stated as an
  explicit precondition on whichever component wires the layers together, proven by that component's
  own tests, and Slice 5's E2E test wires the existing layers directly.

## TDD slice decomposition

Each slice is strict-TDD, touches only its own listed paths, and closes with the listed focused gate
(all commands are plain `python -m pytest` invocations, Windows-valid). No slice may leave
`executable_entry_specs` (v2), any sealed Phase 7 DDL/`schema.py` table body,
`phase8_expected_time_in_force_for_symbol`'s registration or closure, or
`docs/superpowers/specs/2026-08-08-phase-8-backtesting-design.md` edited. **Ownership rule (Finding F6
fix): a slice's gate command must include every test file its own Tests bullet names, and every test
file any change in its own Paths bullet could break — even a file another slice otherwise owns — so
every slice's own commit is provably green on its own, never relying on a later slice to first make an
earlier one's gate pass.** The slice order below is schema/config/pure-v5-fields first, RiskContext/
Phase 7B second, model+AdmissionStore+OTO third, simulator fourth, component-integration fifth.

1. **Schema/config/pure v5 fields (Sections 1-4, schema/config only — no model or existing-caller
   change).**
   `src/tradebot/core/config.py` (`ExecutionConfig`, `Settings.execution`), `config/settings.yaml`
   (`execution:` section), `src/tradebot/execution/admission/phase8_execution_schema.py` (v5 table/
   triggers/six UDFs including `phase8_compute_protective_stop_limit_price_scaled`, v6's minimal
   four-column companion table/immutable-update-delete/relationship-shape triggers with its
   `parent_client_order_id` FK to v5, `compute_protective_stop_limit_price_scaled`,
   `build_execution_policy_canonical_content`/`_from_persisted`, `resolve_expected_entry_execution_terms`,
   `migrate_phase8_execution_schema_v5`/`_v6`'s new `config_dir` keyword), `src/tradebot/execution/
   admission/store.py` — **additively only**: `MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS`,
   `UnsupportedMarketTypeForEntryExecutionError`, `resolve_entry_execution_terms`, and (Section 4's
   authority-design correction, this revision) the v6 owned-object constants/fingerprint function
   `phase8_execution_schema.py`'s own `migrate_phase8_execution_schema_v6`/`verify_v6_schema_authority`
   import from here: `MIGRATION_VERSION_V6`, the v6 owned table/trigger name constants,
   `OWNED_SCHEMA_FINGERPRINT_V6`, `compute_owned_schema_fingerprint_v6`. **Explicitly excluded
   from this slice:** `models.py` (moves to Slice 3, since its required-field change ripples into
   caller test files several other slices own — Finding F6), and `store.py`'s
   `_verify_oec_binds_to_v5`/`_require_v6_companion_schema_authority`/
   `V6CompanionSchemaAuthorityMissingError`/`V6CompanionSchemaAuthorityDriftError`/
   `AdmissionStore.__init__`'s `config_dir` keyword (moves to
   Slice 3, since they are only ever called from `t2a_presubmit_admission`/`t2b_response_ingestion`,
   which this slice does not touch). This slice's own synthetic-settings-writer fixups (Finding F4,
   Section 2) also land here, since they are a direct, same-commit consequence of `Settings.execution`
   becoming required: `tests/test_strategy_base.py` (`_write_config_dir`), `tests/test_phase5_integration.py`
   (its own `tmp_path` settings.yaml writer).
   Tests: `tests/test_config.py`, `tests/test_phase8_execution_schema.py` (including the 2^52-boundary,
   function-name-preservation, and ten-scalar-functions-registered tests), `tests/test_admission_store.py`
   (resolver-only tests: `test_resolve_entry_execution_terms_*`), `tests/test_strategy_base.py`,
   `tests/test_phase5_integration.py`.
   Gate: `python -m pytest tests/test_config.py tests/test_phase8_execution_schema.py tests/test_admission_store.py tests/test_strategy_base.py tests/test_phase5_integration.py -q`
   and the `-O` counterpart — every file this slice's Tests bullet names, none deferred (Finding F6).
2. **`phase7b_entry_reservation_store` + `RiskContextService` persistence/resolver/migration ordering,
   `config_dir` threading (Sections 1, 3).** `_resolve_execution_terms`'s corrected pass-through and its
   new `config_dir` keyword; `Phase7BEntryReservationStore.__init__`'s new `config_dir` keyword;
   `evaluate_and_admit_entry`'s v5 persist call replacing the v2 call; `_ensure_schema`'s new v3/v4/v5/v6
   migration calls in order, each threading `self._config_dir`; `Phase7BEntryReservationStore(conn,
   config_dir=self._config_dir)`'s corrected construction call site; `ExecutableEntrySubmissionSpec`'s
   new/changed fields and persisted-field-only resolver verification.
   Paths: `src/tradebot/execution/admission/phase7b_entry_reservation_store.py`,
   `src/tradebot/execution/admission/risk_context_service.py`,
   `tests/test_risk_context_service.py` (including `test_ensure_schema_applies_v1_through_v6_in_order`),
   `tests/test_phase7b_entry_reservation_admission.py` (including
   `test_admit_reserved_accepts_btc_usd_limit_gtc_entry` and
   `test_admit_reserved_resolves_execution_terms_from_non_default_config_dir`).
   Gate: `python -m pytest tests/test_risk_context_service.py tests/test_phase7b_entry_reservation_admission.py -q`
   and the `-O` counterpart.
3. **Model + `AdmissionStore` + `OtoSubmitter`/`OtoOrderPort` T2a-T2b (Sections 4-6).** `models.py`'s
   required `limit_price` field; port/model threading in `oto_submitter.py`; `store.py`'s
   `resolve_entry_execution_terms` call sites, limit-price economics checks,
   `AdmissionStore.__init__`'s new `config_dir` keyword, the exact-fingerprint
   `_require_v6_companion_schema_authority`/`V6CompanionSchemaAuthorityMissingError`/
   `V6CompanionSchemaAuthorityDriftError`, the shared full-graph `_verify_oec_binds_to_v5`, the v5-bound
   four-column companion insert, and the extended `_require_t2a_replay_matches_persisted`/
   `t2b_response_ingestion` joins, each now also calling `_verify_oec_binds_to_v5` first (Finding 1, this
   revision).
   Paths: `src/tradebot/execution/admission/models.py`, `src/tradebot/execution/oto_submitter.py`,
   `src/tradebot/execution/admission/store.py`, `tests/test_oto_submitter.py`,
   `tests/test_admission_store.py` (including the three new T2a-replay tests,
   `test_t2a_rejects_before_any_dml_when_v6_schema_missing`/
   `test_t2b_rejects_before_any_select_when_v6_schema_missing`, the hostile-OEC-mutation tests
   `test_t2a_replay_rejects_hostile_oec_mutation_before_any_select_completes`/
   `test_t2b_rejects_hostile_oec_mutation_before_any_select_completes`/
   `test_recover_rejects_hostile_oec_mutation_before_any_select_completes`/
   `test_verify_oec_binds_to_v5_rejects_raw_sqlite3_hostile_mutation`, and the v6 exact-fingerprint tests
   `test_t2a_rejects_when_schema_migrations_table_absent`/
   `test_t2a_rejects_typed_on_forged_same_name_v6_table_or_trigger`/
   `test_t2a_rejects_typed_on_coordinated_ledger_live_v6_drift`), `tests/test_oto_protection_store.py`
   (this file's own OTO protective-order lifecycle/writer content). **Constructor-argument-only touch
   (Finding F4/F6): every existing `ExpectedChildSpec(...)`/`ResolvedChildEvidence(...)` call across the
   repository gains `limit_price=None` in this same slice, including in files another slice otherwise
   owns —** `tests/phase7b_admission_testkit.py` (a shared fixture module, not itself pytest-collected;
   transitively exercised by `tests/test_admission_store.py`/`tests/test_oto_submitter.py`, already in
   this slice's own gate below), `tests/test_phase8_execution_schema.py` (Slice 1's file),
   `tests/test_phase7b_entry_reservation_admission.py` (Slice 2's file), and
   `tests/backtest/test_execution.py` (Slice 4's file) — a `grep -rn "ExpectedChildSpec(\|
   ResolvedChildEvidence(" tests` at implementation time is this slice's own exhaustive-caller-update
   gate. Each of those three cross-owned files' *further*, Section-specific content remains that other
   slice's own responsibility; only the one-line-per-call `limit_price=None` argument addition lands
   here, in the same commit as `models.py`'s required field, so no slice is ever red because a sibling
   slice's field addition broke a file it does not otherwise touch.
   Gate: `python -m pytest tests/test_oto_submitter.py tests/test_admission_store.py tests/test_oto_protection_store.py tests/test_phase8_execution_schema.py tests/test_phase7b_entry_reservation_admission.py tests/backtest/test_execution.py -q`
   and the `-O` counterpart — every file this slice's models.py change can break, proven green in this
   slice's own gate rather than assumed forward onto Slice 1/2/4's gates (Finding F6).
4. **Simulator OTO + replacement (Sections 6-7).** `_SUPPORTED_ORDER_TYPES`, `submit`'s pre-mutation
   BUY-STOP_LIMIT rejection, `_reference_price`, `_plan_fill_one`'s post-cost limit check and
   three-tuple return, `on_bar`'s `pending_stop_limit_activated` staging, `submit_oto`'s two new required
   keyword parameters, `replace_protection`.
   Paths: `src/tradebot/backtest/execution.py`, `tests/backtest/test_execution.py`,
   `tests/test_architecture_boundaries.py` (read-only assertion updates only if it enumerates
   supported order types).
   Gate: `python -O -m pytest tests/backtest/test_execution.py tests/test_architecture_boundaries.py -q`,
   plus the non-`-O` counterpart, plus a dedicated new test,
   `test_stop_limit_sell_fill_never_realizes_below_limit_price_after_cost_model`, constructing a
   `CompositeCostModel` with nonzero slippage/spread and asserting no committed `Fill` for a STOP_LIMIT
   child ever has `price < limit_price` across a synthetic multi-bar sequence that would have produced
   a sub-limit fill under the pre-Finding-8 formula.
5. **Combined component-level all-five synthetic integration test.** One new test directly
   constructing and wiring `RiskContextService`, `AdmissionStore`, `OtoSubmitter` (against
   `SimulatedExecutionHandler` through the real `OtoOrderPort` protocol), and `SimulatedExecutionHandler`
   on one shared SQLite `db_path` and one shared `PortfolioLedger` — running `_ensure_schema`'s full
   v1-v6 sequence once, then admitting, filling, and (for at least one strategy) replacing protection
   for all five symbols including BTC/USD, asserting byte-identical artifacts for the four already-passing
   equity symbols (no behavior change for equity). This is an explicit component-level integration test,
   not an engine/gateway test (Section "No production orchestration gateway exists yet") — it is built
   directly against the same fixtures `tests/backtest/test_execution.py` and
   `tests/test_risk_context_service.py` already construct, wired together in this one new module rather
   than through any not-yet-existing orchestrator.
   Paths: `tests/backtest/test_all_five_entry_protection_e2e.py` (new).
   Gate: `python -m pytest tests/backtest/test_all_five_entry_protection_e2e.py -q` and
   `python -O -m pytest tests/backtest/test_all_five_entry_protection_e2e.py -q`, plus a targeted
   capital-sensitive assertion within that same test that BTC/USD's admitted quantity/limit/stop/
   protective-limit economics match Section 2's `compute_protective_stop_limit_price_scaled` formula
   exactly (integer equality, never float), and that the persisted v5 row's `config_policy_hash`
   round-trips through `build_execution_policy_canonical_content_from_persisted`.

## Self-review against all eleven v2 findings (closed by v3, unchanged here)

1. **Phase7B still rejects GTC (fixed).** `_resolve_execution_terms` is now a genuine pass-through with
   no TIF/order-type gate; `test_admit_reserved_accepts_btc_usd_limit_gtc_entry` is the regression test
   that fails against v2's kept guard.
2. **Schema installation skips v3/v4 (fixed).** Traced `_ensure_schema`'s actual call list (only v1+v2
   today); `_ensure_schema` now calls v1→v2→v3→v4→v5→v6 explicitly, in order, with a dedicated ordering
   test.
3. **v6 neither depends on nor binds to v5; its UDFs are absent on `AdmissionStore` connections
   (fixed).** `migrate_phase8_execution_schema_v6` now requires `verify_v5_schema_authority`; the
   companion table gains a `parent_client_order_id` FK into v5; `oto_expected_child_protective_limits`
   carries exactly four columns and no `content_hash`/`canonical_json`/`created_at` at all (Finding F1
   removed them outright — there is nothing left to compute in Python or anywhere else); the
   relationship-shape trigger binds the full OEC/v5 graph using only native SQL (no `sha256_hex` or any
   other custom function, confirmed by direct inspection that `schema.py` registers zero SQL functions);
   the Python-side binding is enforced by the shared, SELECT-only `_verify_oec_binds_to_v5` (Section 4),
   which since this revision also re-runs at T2a replay, T2b, and recovery — not only at the companion
   row's original INSERT — because `oto_expected_children` carries no immutable-update/immutable-delete
   trigger and so cannot be trusted to still agree with v5 merely because it once did.
4. **Replay/adoption undefined (fixed).** `_require_t2a_replay_matches_persisted`'s query is now the
   same joined query as T2b, with an explicit `LEFT JOIN`-based missing-companion branch that raises
   `AdmissionRowMissingError` and never inserts/adopts; `limit_price` is added to its field-by-field
   comparison.
5. **SQL arithmetic overflows to REAL (fixed).** Confirmed the overflow numerically (2^52-scale stop
   price times a 4-digit bps factor exceeds SQLite's signed-64-bit `INTEGER` range) and replaced the
   inline `(a * b) / c` trigger check with `phase8_compute_protective_stop_limit_price_scaled`, a UDF
   that literally calls the Python economics function (arbitrary-precision `int`, no overflow possible),
   with a dedicated `sqlite3`-level regression test proving the naive formula's `typeof(...)` becomes
   `'real'` at the boundary.
6. **Equity policy hashes are unrecoverable (fixed).** `policy_buffer_bps` is now `NOT NULL` for every
   row; the canonical hash content is tagged with `domain`/`schema_version` and a
   `build_..._from_persisted` reconstructor authenticates historical rows from their own persisted
   columns alone, never from live config; `config_dir` is threaded from `RiskContextService._config_dir`
   / a new `AdmissionStore.__init__(config_dir=...)` through every resolver call rather than each
   independently defaulting.
7. **The sealed v4 TIF UDF is repointed (fixed).** Confirmed `register_phase8_execution_sql_functions`
   is the one registration call site v4's sealed trigger also depends on; left
   `phase8_expected_time_in_force_for_symbol` entirely untouched and added two new, distinctly-named
   functions instead, with a regression test asserting the old name still resolves to v4's own values.
8. **Post-cost fills can violate limits; BUY STOP_LIMIT not rejected pre-mutation; activation not staged
   atomically (fixed).** Traced `_plan_fill_one`'s actual `execution_price = cost_model.execution_price(...)`
   call and `BasisPointSpread`/`BasisPointSlippage`'s subtraction-for-SELL behavior; added an explicit
   post-cost `execution_price < limit` no-fill branch (never a clamp); moved the SELL-only requirement
   into `submit`'s pre-mutation shape-validation `elif`; threaded `pending_stop_limit_activated` through
   the existing plan/preflight/commit local-copy machinery so activation state commits exactly when the
   rest of the bar does, never before `preflight_bar` succeeds.
9. **The named gateway/call site does not exist (fixed).** Confirmed via direct `grep` that
   `AdmissionExecutionGateway` and `EventDrivenEngine` exist nowhere in `src/`, and that
   `evaluate_and_admit_entry` has no caller in `src/` today; removed every claim that a gateway already
   orders these calls, restated each ordering requirement as an explicit precondition on whichever
   future component wires the layers together, and redefined Slice 5 as a component-level integration
   test built directly against the existing layers.
10. **Child limit price not required-but-nullable; Settings fixture/caller updates unenumerated
    (fixed as of v3; the fixture/caller enumeration itself was later found incomplete — see Finding F4
    below).** `limit_price` fields on `ExpectedChildSpec`/`ResolvedChildEvidence` dropped their
    `= None` default (pydantic then requires the argument, still accepting `None` as its value); a
    repository grep confirmed no test constructs `Settings` directly with a synthetic payload missing
    the new `execution:` section — but v3's grep covered only direct `Settings(...)` construction, not
    the separate synthetic-`settings.yaml`-file-writer pattern Finding F4 (Section 2) found three
    instances of.
11. **General.** No new abstraction beyond the one consolidated shape-mapping resolver (Section 1) and
    the one new, now-v5-bound companion table (Section 4); no speculative support for a `market_type`
    beyond `{"equity", "crypto"}`; every path named above was confirmed against this working tree by
    direct inspection (`grep`/`sed`) during this remediation pass, not assumed from v2's draft.

## Self-review against the seven final (v3 → v4) findings

1. **F1, security-theater v6 audit columns (fixed).** `oto_expected_child_protective_limits` dropped
   `canonical_json`/`content_hash`/`created_at`, leaving exactly the four columns Finding F1 named
   (`expected_child_spec_id`, `parent_client_order_id`, `protective_order_type`, `limit_price`); its
   relationship-shape trigger now explicitly binds OEC identity, v5 identity/parent, the CPA
   relationship (via `oec.contingent_authorization_id = xep.contingent_authorization_id`, argued to
   transitively re-prove the trigger relationship because v5's own insert-time trigger already fixed
   it, and v5 rows are immutable), symbol, type, limit, shared price scale, side, quantity, stop price,
   time-in-force, and economics, all in one UDF-free `WHEN NOT EXISTS (...)` predicate (the last five of
   those bindings added by this revision's own Finding 1, since OEC carries no immutability trigger and
   so must be re-proven against v5, not merely trusted once); `store.py`'s shared Python-side binding
   check (`_verify_oec_binds_to_v5`) returns the joined row rather than any derived hash/JSON, since
   there is no derived content left to build, and now re-runs at every point OEC evidence is read back
   out (T2a, T2a replay, T2b, recovery), not only at the companion row's original INSERT.
2. **F2, raw `sqlite3.OperationalError` as the T2a/T2b API boundary (fixed; strengthened from
   presence-by-name to exact fingerprint authority in this revision, Finding 2).** Added
   `_require_v6_companion_schema_authority`, a typed, SELECT-only, zero-DML preflight that first confirms
   `schema_migrations` itself exists via `sqlite_master` (never querying it before confirming it exists),
   then requires the v6 ledger row/table/triggers all present, then requires
   `compute_owned_schema_fingerprint_v6(conn)` (live) == the ledger row's own `schema_fingerprint`
   (ledger) == `OWNED_SCHEMA_FINGERPRINT_V6` (source-pinned) — raising `V6CompanionSchemaAuthorityMissingError`
   on absence or `V6CompanionSchemaAuthorityDriftError` on a three-way disagreement (both
   `T2aBindingViolationError` subclasses); called once at the top of `t2a_presubmit_admission`'s
   `_unit_of_work` (covering both the replay and fresh-insert branches identically) and once at the top
   of `t2b_response_ingestion` (covering both fresh ingestion and `OtoSubmitter.recover`, which shares
   the same method) — before any DML/SELECT either method would otherwise attempt against the v6 table.
   The v6 owned-object name constants, `OWNED_SCHEMA_FINGERPRINT_V6`, and `compute_owned_schema_fingerprint_v6`
   are now defined exactly once, in `store.py` (already, per Section 1, the lowest of the three layers,
   and already the module `phase8_execution_schema.py` imports *from*, never the reverse) — corrected
   from v3/v4's presence-by-name-only design, whose stated reason for not fingerprinting ("`store.py`
   cannot import `phase8_execution_schema.py`'s constants without inverting the dependency direction")
   only ruled out the one direction it considered; moving ownership down to `store.py` needs no import in
   `store.py` at all and requires no cross-module literal-pinning regression test, since there is exactly
   one copy of each constant.
3. **F3, `config_dir` not threaded through `Phase7BEntryReservationStore` (fixed).** Confirmed by direct
   inspection that `Phase7BEntryReservationStore.__init__` took no `config_dir` today and that
   `RiskContextService`'s own construction call site (`risk_context_service.py:2170`) passed none
   through, meaning a `RiskContextService` built against a non-default `config_dir` would still silently
   resolve entry execution terms from `DEFAULT_CONFIG_DIR`. Added the keyword through
   `Phase7BEntryReservationStore.__init__` → `_resolve_execution_terms` → `resolve_entry_execution_terms`,
   and corrected the construction call site to `Phase7BEntryReservationStore(conn,
   config_dir=self._config_dir)`; added `test_admit_reserved_resolves_execution_terms_from_non_default_config_dir`,
   which can only pass if the threading is genuine, not merely accepted and ignored.
4. **F4, Settings fixture and `ExpectedChildSpec`/`ResolvedChildEvidence` caller inventories both
   undercounted (fixed).** Re-ran the audit with a second grep shape (`settings.yaml.*write_text\|
   yaml.safe_dump`, not just direct `Settings(...)` construction) and found three synthetic
   settings-writers v3 missed (`tests/test_strategy_base.py`, `tests/test_phase5_integration.py`,
   `tests/test_phase8_execution_schema.py`), each now gaining an `execution:` fragment in the same
   slice the field lands in; re-ran `grep -rln "ExpectedChildSpec(\|ResolvedChildEvidence("` and found
   seven files, not the two v3's Section 6 caller list named, with the five previously-unnamed files
   (`tests/phase7b_admission_testkit.py`, `tests/test_oto_protection_store.py`,
   `tests/test_phase7b_entry_reservation_admission.py`, `tests/test_phase8_execution_schema.py`,
   `tests/backtest/test_execution.py`) now explicitly enumerated in Section 6 and the TDD slice
   decomposition.
5. **F5, v5 migration signature missing `config_dir`; UDF count miscounted (fixed).**
   `migrate_phase8_execution_schema_v5`/`_v6` both gained an explicit `config_dir: Path =
   DEFAULT_CONFIG_DIR` keyword, threaded to `register_phase8_execution_sql_functions(conn,
   config_dir=config_dir)`, resolving the contradiction where v3's prose described threading a
   parameter its own signature never declared; Section 3 now enumerates all six new functions by name
   (entry TIF, protective type, three Section 2 functions, and the overflow-safe compute function) and
   states the correct post-change total (ten scalar UDFs, not "four").
6. **F6, TDD slice ownership/gates inconsistent (fixed).** Traced that Slice 1's original Tests bullet
   named `tests/test_admission_store.py` while its Gate command omitted it, and that `models.py`'s
   required-field addition (originally in Slice 1) would break caller test files several other slices
   own, none of which Slice 1's gate ran. Re-ordered to schema/config/pure-v5-fields (Slice 1),
   RiskContext/Phase 7B (Slice 2), model+AdmissionStore+OTO (Slice 3), simulator (Slice 4), integration
   (Slice 5); moved `models.py` and the v6 binding/preflight functions to Slice 3; made every slice's
   gate command include every file its own Tests bullet names and every file its own Paths change could
   break, so each slice's own commit is provably green without depending on a later slice.
7. **F7, honest component-level integration wording (retained, not re-litigated).** v3's wording
   already correctly declines to call Slice 5 an engine/gateway/shared-production-path E2E test, and
   already states this explicitly in "No production orchestration gateway exists yet." Nothing in this
   revision weakens that wording; the later engine/gateway slice (out of this task's scope) is what
   will actually prove the shared-production-path claim.

## Self-review against the three final (v4 → v5) authority-design corrections

1. **v6 trigger/verifier not fully bound to v5; OEC's own mutability unaddressed (fixed).** Confirmed by
   direct inspection that `oto_expected_children` (`schema.py`) has no `BEFORE UPDATE`/`BEFORE DELETE`
   immutability trigger, unlike every Phase-8-owned table in this file. The relationship-shape trigger
   (Section 4) now additionally binds `side`/`max_quantity`/`quantity_scale`/`stop_price`/`time_in_force`
   against v5's `entry_quantity_scaled`/`quantity_scale`/`protective_stop_price_scaled`/
   `entry_time_in_force`, alongside the fields it already bound. The former one-shot, INSERT-time-only
   `_require_v5_binds_expected_child` is replaced by a single shared, SELECT-only, zero-DML full-graph
   verifier, `_verify_oec_binds_to_v5`, invoked at fresh T2a (pre-companion-mutation), T2a replay, T2b,
   and recovery (via `t2b_response_ingestion`) — every point this module reads OEC evidence back out —
   so a hostile post-insert `UPDATE` on any bound OEC field is caught the next time any of those four
   paths runs, not only assumed to still hold because the trigger passed once. Dedicated hostile-mutation
   tests are enumerated per field, run under both plain and `-O` pytest, plus one raw-`sqlite3`-only probe
   test bypassing the pytest fixture layer entirely.
2. **`_require_v6_companion_schema_authority` presence-only, not exact authority (fixed).** The function
   now first confirms `schema_migrations` itself exists via `sqlite_master` before ever issuing a
   `SELECT` against it (never a raw `sqlite3.OperationalError` on a connection that has not even run v1),
   then requires the v6 ledger row/table/triggers present, then requires a three-way
   live-fingerprint/ledger-fingerprint/source-pinned-constant match via a new
   `V6CompanionSchemaAuthorityDriftError`, catching both a same-named forged table/trigger and a
   coordinated live+ledger tamper — neither of which the prior presence-by-name check could detect. The
   v6 owned-object constants (`MIGRATION_VERSION_V6`, the owned table/trigger names,
   `OWNED_SCHEMA_FINGERPRINT_V6`) and `compute_owned_schema_fingerprint_v6` are now defined exactly once,
   in `store.py` — already, per Section 1, the lowest of the three layers and already the module
   `phase8_execution_schema.py` imports *from* — so `phase8_execution_schema.py`'s own
   `migrate_phase8_execution_schema_v6`/`verify_v6_schema_authority` import them from `store.py` (the
   same existing edge direction, not inverted) rather than each module independently hardcoding its own
   copy pinned together by a regression test. This closes the false dichotomy v3/v4's rejected-alternative
   reasoning stated ("cannot import without inverting the dependency") by choosing the one direction that
   was never inverted.
3. **Stale companion canonical-JSON/content-hash prose; resolver field count (fixed).** The "Self-review
   against all eleven v2 findings" item 3 previously still described `content_hash`/`canonical_json` as
   "computed in Python via stdlib `hashlib`/`json`" and referenced a helper name,
   `_require_and_build_oto_expected_child_protective_limit_row`, that Finding F1's own column removal had
   already made fictional — both corrected to state plainly that these columns do not exist at all.
   Section 3's resolver paragraph said `ExecutableEntrySubmissionSpec` "gains five fields" while listing
   six; corrected to six. The full document was re-scanned for every other `_require_v5_binds_expected_child`
   reference (renamed to `_verify_oec_binds_to_v5` everywhere, including the TDD slice decomposition's
   per-slice path/test enumeration) and every reference to the prior presence-only v6 authority design
   (updated to the exact three-way fingerprint design); no other contradictory old section was found.
