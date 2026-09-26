# Phase 9B SPY Redesign and Development Revalidation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a fail-closed, deterministic Phase 9B research pipeline that evaluates the two approved SPY redesign families on isolated development data without changing shared execution, risk, production enablement, or trading authority.

**Architecture:** Keep the existing event-driven backtest engine, `Strategy.on_bar()` to `Signal` boundary, risk admission, simulated execution, artifact reader, and deployed strategy files unchanged except for additive registry construction support. Add a versioned `phase9b-spy-redesign-v1` research layer around those owners: an authenticated typed development-data capability checked at every public library boundary, strict custody and raw-byte validation, two separate registered SPY strategy classes, deterministic nested-fold orchestration, entry-to-flat episode reduction beside unchanged FIFO records, sealed run identities, and immutable reports. Synthetic implementation completes first; a separate human custody-preparation authority then permits only literal raw-input inspection and manifest sealing; implementation gates/review follow at the manifest-seal commit designated `I`; a later separate human development-execution authority is required before any strategy run. Future holdout, Gate A, paper, and live decisions remain outside this plan.

**Tech Stack:** Python 3.11+, Pydantic v2 frozen models, PyYAML, pytest, stdlib `hashlib`/`json`/`pathlib`/`subprocess`, existing `tradebot` backtest artifacts and event-driven engine, Ruff, Black, Git, Windows PowerShell.

**Spec:** `docs/superpowers/specs/2026-09-26-phase-9b-spy-redesign-validation-design.md`

## Task-number and title map

Every `Task N` reference resolves through this map. Renumbering requires updating this map and every reference in the same commit.

| Task | Exact title |
|---:|---|
| 1 | Define the Phase 9B policy and strict model boundary |
| 2 | Authenticate development-data authority and validate every raw byte |
| 3 | Add semantic run identity, cache verification, and append-only trial ledger |
| 4 | Freeze B0 and expose one registry-backed constructor |
| 5 | Implement H1 as its own strategy family |
| 6 | Implement H2 as its own strategy family |
| 7 | Build the exact nested folds and reset contract |
| 8 | Add entry-to-flat episode accounting beside unchanged FIFO records |
| 9 | Adapt A-5 and risk observability without ranking on it |
| 10 | Execute semantic slots through the existing local backtest engine |
| 11 | Select inner candidates with deterministic ranking and no leakage |
| 12 | Classify outer evidence, thresholds, neighbors, and stop/park outcomes |
| 13 | Orchestrate registry, inner seal, outer quarantine, and family independence |
| 14 | Publish the fixed deterministic evidence set |
| 15 | Add the local CLI and CW-A5-F1 single-writer serialization |
| 16 | Prove the integrated synthetic pipeline and frozen capital controls |
| 17 | Bind the supervisor packet and implementation governance |
| 18 | Request and record custody-preparation authority |
| 19 | Seal the custody-authorized development dataset manifest |
| 20 | Define the cumulative implementation candidate and produce its gate audit |
| 21 | Request and record exact human development-execution authority |
| 22 | Execute the authorized development protocol exactly once |
| 23 | Independently review development evidence and classifications |
| 24 | Create predecessor-bound evidence and audit-ready commits |
| 25 | Request the consolidated Cowork audit and stop |
| 26 | Integrate the actual Cowork verdict and stop at disposition |

## Global Constraints

- Use namespace `phase9b-spy-redesign-v1` and Phase 9B schema version `1`; never reinterpret Phase 9 artifact/run-ID schema `4/4` or predecessor `3/3`.
- Deterministic research dataset prohibition/exclusion enforcement is authority-first: validate custody, provenance, aliases, physical paths, and all time bounds before opening any input bytes.
- Every public custody, preflight, manifest-metadata validator, typed raw-byte loader/validator, trial-ledger append, receipt read, bound-file verifier, cache lookup, runner, coordinator entry, reporter, evidence reviewer, and audit/state verifier receives the applicable typed capability plus `Phase9BAuthorityContext` and authenticates its exact operation before any non-authority open, stat, hash, parse, lock, cache, subprocess, runner, review, or report operation. Missing, forged, byte-tampered, expired, path-mismatched, implementation-candidate-mismatched, policy-mismatched, dataset-mismatched, or operation-mismatched authority fails with `BLOCKED_AUTHORITY`. Every boundary owns a parameterized negative test with boundary-local spies for each downstream operation and a valid positive control; authority verification may read only the supplied in-memory authority bytes, and no project file may be opened before it succeeds.
- Development observations are exactly half-open `[2021-01-04T00:00:00Z, 2025-08-01T00:00:00Z)` and SPY-only.
- Permanently refuse `[2025-08-01T00:00:00Z, 2026-08-01T00:00:00Z)` for training, warm-up, scoring, reconstruction, calibration, debugging, features, or alternate-provider substitution.
- Reserve every observation at or after `2026-08-01T00:00:00Z`; Phase 9B must not open, inspect, prepare, or derive from it.
- QQQ is frozen for separately authorized replication; GLD and BTC/USD are parked; USO remains an unchanged disabled control; every deployed strategy YAML remains `enabled: false`.
- B0 is the committed 20-bar prior-close population-standard-deviation strategy with inclusive 1.5-sigma entry and mean-touch exit; it is a control, not a third redesign family.
- H1 is exactly the Cartesian grid `L in {8,16,32}` by `R in {1,2,3}` with IDs `H1-L{L:03d}-R{R}`.
- H2 is exactly the Cartesian grid `N in {20,40,80}` by `K in {1.0,1.5,2.0}` with IDs `H2-N{N:03d}-K{100*K:03d}`.
- Register exactly 19 definitions before data access: B0, nine H1 candidates, and nine H2 candidates; never add candidates after results exist.
- Use the five outer intervals and deterministic inner boundaries from the approved spec without shifting dates or bar counts.
- Keep completed entry-to-flat episodes separate from existing completed FIFO round-trip records; never pool partial fills, costs, folds, candidates, families, instruments, or historical Task 8 records.
- At both 1x and 2x cost, require at least 20 completed episodes in every outer fold and 100 across all five folds, positive episode net and equity change in every fold and summary, PF `>= 1.2`, drawdown `< 10%`, and every immediate neighbor positive with at least one episode.
- Treat 3x as diagnostic only; economic failure at 3x is never a selection, ranking, or acceptance input, while a 3x safety/integrity failure still invalidates evidence.
- A-5 activity counters are diagnostic only. Risk evidence is zero-inclusive, and activation behavior is proven by synthetic gates rather than parameter manipulation.
- Preserve one event-driven code path, Signals-only strategies, mandatory RiskManager admission, BrokerInterface-only broker access, UTC/session rules, sizing, protection, partial-fill handling, reconciliation, idempotency, and all risk ceilings.
- Use local files only. Reject URLs, UNC/network paths, symlinks, reparse points, traversal, broad discovery, provider fallback, inherited caches, `.env`, credentials, and broker/account/order access.
- Use canonical UTF-8 JSON without BOM, sorted keys, deterministic arrays, finite decimal strings, SHA-256 plus byte lengths, recursive duplicate-key rejection, and no JSON NaN or Infinity.
- Use one canonical parameter vocabulary end to end: H1 `lifetime_bars` and `neutral_rearm_bars`; H2 `window` and `entry_threshold`. YAML, typed models, candidate tuples, constructors, serialized evidence, trial ledger, run/cache identities, and tests reject old aliases rather than translating them.
- Use one canonical predecessor-only Git chain: implementation candidate `I`; authority-record commit `H` with `H^ == I` and zero implementation drift; evidence commit `E` with `E^ == H` and zero implementation drift; audit-ready commit `A` with `A^ == E`, zero implementation drift from `I`, and zero evidence drift from `E`. No file claims its own containing commit. Cowork receives `A`, `I`, `H`, and `E` externally and verifies the literal chain `I -> H -> E -> A` plus the blob comparisons; `H` must never be omitted from the chain.
- Name the preceding governance/custody identities unambiguously: committed approved-plan package `P`; governance-bootstrap commit `G` with `G^ == P`; Task 1 through Task 16 green commits `T01` through `T16` in numeric parent order; `S == T16`; custody-preparation authority commit `C` with `C^ == S`; manifest-seal commit `M` with `M^ == C`; Task 20 designates that already committed tree as candidate `I`, so `I == M`; then `H^ == I`, `E^ == H`, and `A^ == E`. No unnamed governance or data milestone may appear between those identities.
- Serialize evidence assembly and exact-candidate auditing under CW-A5-F1: one declared writer, frozen allowlisted inputs, separate declared audit outputs, no overlapping writer, and fail-closed path/hash drift.
- Raw development input may be inspected only after a separate typed human custody-preparation authority exists, and only to validate physical isolation/provenance and seal the literal dataset manifest; that authority withholds backtests and all execution. No run may start until the later implementation candidate/gates/review and a distinct typed human development-execution authority bind the sealed manifest.
- Do not access any future holdout under this plan. Future confirmation requires a new protocol, seal, explicit Mark authorization, Cowork execution adjudication, and genuinely untouched warm-up and score data.
- Gate A, Gate B, Phase 10, paper trading, live trading, strategy enablement, credentials, network, and broker endpoints remain unauthorized. Live trading additionally requires Mark's explicit confirmation in that session.

## Review Focus

1. **Missing or tampered authority reaches I/O or execution:** Task 2 owns `test_each_data_boundary_authenticates_before_its_own_downstream_operations`; Task 3 owns `test_each_identity_boundary_denies_before_its_own_operations`; Task 10 owns `test_runner_denies_every_authority_failure_before_its_own_operations`; Task 13 owns `test_every_coordinator_entry_rejects_each_authority_failure_before_own_downstream_calls`; Task 14 owns `test_reporter_denies_every_authority_failure_before_its_own_operations`, `test_every_evidence_review_entry_denies_before_its_own_operations`, and `test_implementation_review_verifier_denies_before_its_own_operations`; Task 15 owns `test_cli_dispatch_denies_every_authority_failure_before_lock_or_dispatch`. Every named test is parameterized by the shared nine-case `AUTHORITY_FAILURE_CASES` matrix at each applicable public boundary, instantiates boundary-local open/stat/hash/parse/lock/cache/subprocess/runner/report spies, proves all downstream counters remain zero, and has its adjacent named valid-authority positive control.
2. **Outer-score evidence influences selection or candidate creation:** Task 11 owns `test_outer_results_and_activity_counters_cannot_enter_inner_ranking`, which pins the ranker signature to inner metrics only and proves outer payloads and A-5 counters are rejected as unknown fields.
3. **Partial fills inflate sample size or split one position lifecycle:** Task 8 owns `test_partial_entry_and_two_partial_exits_form_one_episode_and_multiple_fifo_records`, which reconciles all fill quantities/costs into one episode while retaining multiple FIFO records.
4. **A cache hit crosses a semantic boundary:** Task 3 owns `test_cache_rejects_same_artifact_under_different_cost_fold_code_or_dataset_identity`, which changes one identity component at a time and requires a hard miss or collision error.
5. **An evidence writer overlaps the audit or changes a frozen input:** Task 15 owns `test_audit_lock_refuses_second_writer_and_hash_drift`; Task 14 owns `test_audit_boundary_rejects_head_tree_index_and_worktree_drift`, and Tasks 20, 24, and 25 consume that tested boundary contract without redefining it. Together the tests hold the exclusive lock, attempt a second writer, mutate a declared input, change HEAD/tree, stage index-only drift, create working-tree-only drift, and require fail-closed audit invalidation.

---

## File structure and ownership map

| Path | Responsibility |
|---|---|
| `config/phase9b_spy_redesign.yaml` | Fixed namespace, intervals, folds, grids, costs, thresholds, output names, and disabled instrument dispositions; no secrets or raw paths. |
| `src/tradebot/backtest/phase9b_models.py` | Frozen Pydantic models and enums for policy, custody, candidates, folds, run keys, attempts, episodes, metrics, selections, classifications, and report manifests. |
| `src/tradebot/backtest/phase9b_policy.py` | Strict YAML loading, exact fixed-policy validation, candidate registry, neighbor enumeration, and B0 binding. |
| `src/tradebot/backtest/phase9b_authority.py` | Strict authority-artifact parser, typed in-memory capability, context binding, and mandatory re-verification at every library entry. |
| `src/tradebot/backtest/phase9b_custody.py` | Canonical local-path checks, physical isolation, exact file allowlist, provenance metadata, and authority-first no-data-open eligibility decision. |
| `src/tradebot/backtest/phase9b_dataset.py` | Authority-first raw-byte opening, digest verification, strict JSONL parsing, bar/session/partial/missing validation, and typed parsed dataset. |
| `src/tradebot/backtest/phase9b_identity.py` | Canonical JSON, semantic run/cache IDs, append-only trial ledger, receipt verification, and collision refusal. |
| `src/tradebot/strategies/base.py` | Add one registry-backed single-strategy constructor; preserve current bulk config builder behavior. |
| `src/tradebot/strategies/registry_bootstrap.py` | Add deterministic imports for the two new registered research strategy classes. |
| `src/tradebot/strategies/spy_mean_reversion_h1.py` | H1 parameters and ARMED/ACTIVE/WAIT_NEUTRAL signal state machine only. |
| `src/tradebot/strategies/spy_mean_reversion_h2.py` | H2 parameters and causal log-trend/residual-volatility signal logic only. |
| `src/tradebot/backtest/phase9b_protocol.py` | Exact outer/inner folds, reset/warm-up contracts, trial ceilings, and selection quarantine state. |
| `src/tradebot/backtest/phase9b_episodes.py` | Entry-to-flat lifecycle reconstruction, costs, censoring, PF tags, FIFO mapping, and conservation checks. |
| `src/tradebot/backtest/phase9b_observability.py` | Read-only A-5 diagnostic reducer and zero-inclusive risk-visibility summary; no ranking API. |
| `src/tradebot/backtest/phase9b_runner.py` | Local subprocess requests, scrubbed environment, immutable attempts, verified receipts, and semantic cache. |
| `src/tradebot/backtest/phase9b_selection.py` | Inner admissibility/ranking, exact neighbors, fold selections, outer acceptance, classification priority, and park/stop outcome. |
| `src/tradebot/backtest/phase9b_coordinator.py` | Authority-first protocol state machine: registry and seal, inner runs, all-selection seal, outer/neighbor runs, then reduction. |
| `src/tradebot/backtest/phase9b_report.py` | Fixed report set, canonical bytes, exact hash manifest, integrity/reproduction summaries, and atomic publication. |
| `scripts/run_phase9b.py` | Thin local-only CLI, exclusive ownership lock, explicit subcommands, and no trading/network surface. |
| `.gitignore` | Enumerate only the fixed Phase 9B structured report files that must be tracked; keep run stores/data ignored. |
| `automation/manifests/phase-9b-implementation.json` | Hash-bound allowed/forbidden paths, synthetic gates, review routing, human boundaries, and terminal status. |
| `automation/claude/phase9-state.json` | Record implementation/review milestones without reopening Phase 9 or authorizing Gate A/trading. |
| `PROJECT.md`, `README.md` | Synchronize only reviewed milestone status and exact boundaries. |
| `tests/backtest/test_phase9b_*.py`, `tests/strategies/test_spy_mean_reversion_h*.py`, `tests/agent_loop/test_phase9b_protocol_assets.py` | Task-local TDD gates and final integration proof. |

## Execution rules for every implementation task

- Work in an isolated worktree prepared with `superpowers:using-git-worktrees`; set `CONTEXT_PACKET_MODE=1` for each hash-bound Claude packet.
- Claude Sonnet High implements and self-reviews one task; Codex reviews the exact candidate diff before integration. Tasks with disjoint files may be prepared in parallel, but only one writer integrates or assembles evidence.
- Run the task's focused normal and `python -O` tests, scoped Ruff, scoped Black, and `git diff --check` before its commit.
- A RED result must fail for the named missing behavior, not from import setup, malformed fixtures, or a different existing failure.
- A GREEN result must include every test introduced by that task plus listed neighboring regressions; retain exact counts in structured gate evidence.
- Commit only the task's allowlisted paths at a green checkpoint. Push each meaningful green commit according to PROJECT.md policy.
- Any shared-engine, risk, execution, protection, sizing, calendar, or artifact-schema defect is a stop-and-adjudicate result, not permission to widen scope.

### Task 1: Define the Phase 9B policy and strict model boundary

**Files:**
- Create: `config/phase9b_spy_redesign.yaml`
- Create: `src/tradebot/backtest/phase9b_models.py`
- Create: `src/tradebot/backtest/phase9b_policy.py`
- Create: `tests/backtest/test_phase9b_models.py`
- Create: `tests/backtest/test_phase9b_policy.py`

**Interfaces:**
- Produces `Phase9BOperation` with the exact authority-scoped values `CUSTODY_PREFLIGHT`, `CUSTODY_MANIFEST_VALIDATE`, `CUSTODY_OPEN_RAW`, `CUSTODY_SEAL_MANIFEST`, `REVIEW_IMPLEMENTATION`, `PREFLIGHT`, `SEAL`, `RUN_INNER`, `SEAL_SELECTIONS`, `RUN_OUTER`, `REPORT`, `LEDGER_APPEND`, `RECEIPT_READ`, `RECEIPT_BOUND_FILES`, `CACHE_READ`, `RUN`, and `REVIEW_EVIDENCE`; unknown values fail strict model validation.
- Produces: `load_phase9b_policy(path: Path) -> Phase9BPolicy`.
- Produces: `build_candidate_registry(policy: Phase9BPolicy) -> tuple[Phase9BCandidate, ...]`.
- Produces: `immediate_neighbor_ids(candidate: Phase9BCandidate, registry: tuple[Phase9BCandidate, ...]) -> tuple[str, ...]`.
- `Phase9BPolicy` accepts only baseline ID `B0`, ordered hypothesis IDs `(H1,H2)`, complete ordered H1 grids `(8,16,32)` and `(1,2,3)`, complete ordered H2 grids `(20,40,80)` and `(1.0,1.5,2.0)`, and ordered dispositions `SPY, QQQ, GLD, BTC/USD, USO`; missing, extra, duplicate, reordered, or changed values fail before registry construction.
- Produces frozen models `Phase9BPolicy`, `Phase9BCandidate`, `Phase9BInterval`, `Phase9BOuterFold`, `Phase9BInnerFold`, `Phase9BDatasetFile`, `Phase9BDatasetManifest`, `Phase9BRunKey`, `Phase9BTrialRecord`, `Phase9BRunReceipt`, `Phase9BProfitFactor`, `Phase9BEpisode`, `Phase9BFoldMetrics`, `Phase9BSelection`, and `Phase9BDisposition` with `extra="forbid"` and `revalidate_instances="always"`.
- Produces enums `Phase9BFamily(B0,H1,H2)`, `Phase9BRunRole(inner,outer,neighbor,baseline,diagnostic)`, and `Phase9BPrimaryClassification` with the exact 14 spec classifications.

- [ ] **Step 1: Write strict-policy RED tests**

```python
def test_committed_policy_is_exact_and_production_strategies_remain_disabled() -> None:
    policy = load_phase9b_policy(Path("config/phase9b_spy_redesign.yaml"))
    assert policy.namespace == "phase9b-spy-redesign-v1"
    assert policy.schema_version == 1
    assert policy.development == Phase9BInterval(start=utc("2021-01-04"), end=utc("2025-08-01"))
    assert policy.permanently_forbidden == Phase9BInterval(
        start=utc("2025-08-01"), end=utc("2026-08-01")
    )
    assert policy.reserved_from == utc("2026-08-01")
    assert policy.required_cost_multipliers == (1, 2)
    assert policy.diagnostic_cost_multipliers == (3,)
    assert policy.minimum_total_episodes == 100
    assert policy.minimum_fold_episodes == 20
    assert policy.minimum_profit_factor == Decimal("1.2")
    assert policy.maximum_drawdown_pct == Decimal("10")
    assert all(not item.enabled for item in load_strategy_configs(Path("config")))


@pytest.mark.parametrize("bad", ((1, 1), (2, 2), (2, 1), (1, 2, 3)))
def test_required_cost_multipliers_must_equal_exact_tuple(
    tmp_path: Path, bad: tuple[int, ...],
) -> None:
    path = write_phase9b_policy(tmp_path, required_cost_multipliers=list(bad))
    with pytest.raises(ValidationError, match="required_cost_multipliers must equal exactly \\(1, 2\\)"):
        load_phase9b_policy(path)


APPROVED_SEQUENCE_DIMENSIONS = {
    "h1.lifetime_bars": (8, 16, 32),
    "h1.neutral_rearm_bars": (1, 2, 3),
    "h2.windows": (20, 40, 80),
    "h2.entry_thresholds": ("1.0", "1.5", "2.0"),
    "hypothesis_ids": ("H1", "H2"),
}
UNAPPROVED_VALUE = {
    "h1.lifetime_bars": 64,
    "h1.neutral_rearm_bars": 4,
    "h2.windows": 160,
    "h2.entry_thresholds": "2.5",
    "hypothesis_ids": "H3",
}


@pytest.mark.parametrize(("dimension", "approved"), APPROVED_SEQUENCE_DIMENSIONS.items())
@pytest.mark.parametrize("mutation", ("missing", "extra", "duplicate", "reordered", "changed"))
def test_policy_rejects_every_candidate_grid_sequence_drift(
    dimension: str, approved: tuple[object, ...], mutation: str,
) -> None:
    replacement = {
        "missing": approved[:-1],
        "extra": (*approved, UNAPPROVED_VALUE[dimension]),
        "duplicate": (*approved, approved[-1]),
        "reordered": tuple(reversed(approved)),
        "changed": (*approved[:-1], UNAPPROVED_VALUE[dimension]),
    }[mutation]
    payload = committed_policy_payload()
    set_nested(payload, dimension, replacement)
    with pytest.raises(ValueError, match="approved exact ordered"):
        Phase9BPolicy.model_validate(payload)


APPROVED_DISPOSITIONS = (
    ("SPY", "redesign"),
    ("QQQ", "frozen"),
    ("GLD", "parked"),
    ("BTC/USD", "parked"),
    ("USO", "unchanged_disabled_control"),
)


@pytest.mark.parametrize("mutation", ("missing", "extra", "duplicate", "reordered", "changed"))
def test_policy_rejects_every_ordered_instrument_disposition_drift(mutation: str) -> None:
    entries = {
        "missing": APPROVED_DISPOSITIONS[:-1],
        "extra": (*APPROVED_DISPOSITIONS, ("IWM", "parked")),
        "duplicate": (*APPROVED_DISPOSITIONS, ("SPY", "redesign")),
        "reordered": tuple(reversed(APPROVED_DISPOSITIONS)),
        "changed": (*APPROVED_DISPOSITIONS[:-1], ("USO", "parked")),
    }[mutation]
    raw_yaml = policy_yaml_with_literal_instrument_entries(entries)
    with pytest.raises((DuplicateKeyError, ValueError), match="duplicate|approved exact ordered"):
        load_phase9b_policy_bytes(raw_yaml)


def test_policy_rejects_changed_baseline_and_registry_is_exact_order() -> None:
    payload = committed_policy_payload()
    payload["baseline_candidate_id"] = "B1"
    with pytest.raises(ValueError, match="baseline_candidate_id"):
        Phase9BPolicy.model_validate(payload)
    registry = build_candidate_registry(committed_policy())
    assert tuple(item.candidate_id for item in registry) == (
        "B0",
        *(f"H1-L{lifetime:03d}-R{rearm}" for lifetime in (8, 16, 32) for rearm in (1, 2, 3)),
        *(f"H2-N{window:03d}-K{code}" for window in (20, 40, 80) for code in (100, 150, 200)),
    )


def test_policy_rejects_unknown_keys() -> None:
    with pytest.raises(ValidationError):
        Phase9BPolicy.model_validate(committed_policy_payload() | {"unreviewed": True})


@pytest.mark.parametrize("unsafe", [(2, 1), (1, 1), (1,), (1, 2, 3)])
def test_required_cost_tuple_must_equal_one_two_at_runtime(unsafe: tuple[int, ...]) -> None:
    payload = committed_policy_payload()
    payload["required_cost_multipliers"] = unsafe
    with pytest.raises(ValueError, match="exactly \(1, 2\)"):
        Phase9BPolicy.model_validate(payload)
```

- [ ] **Step 2: Run the tests and verify RED**

Run: `python -m pytest tests/backtest/test_phase9b_models.py tests/backtest/test_phase9b_policy.py -q`

Expected: FAIL during collection with `ModuleNotFoundError: tradebot.backtest.phase9b_models`.

- [ ] **Step 3: Add the exact policy and minimal strict models**

```yaml
namespace: phase9b-spy-redesign-v1
schema_version: 1
instrument: SPY
timeframe: 15min
development: {start: '2021-01-04T00:00:00Z', end: '2025-08-01T00:00:00Z'}
permanently_forbidden: {start: '2025-08-01T00:00:00Z', end: '2026-08-01T00:00:00Z'}
reserved_from: '2026-08-01T00:00:00Z'
h1: {lifetime_bars: [8, 16, 32], neutral_rearm_bars: [1, 2, 3]}
h2: {windows: [20, 40, 80], entry_thresholds: ['1.0', '1.5', '2.0']}
baseline_candidate_id: B0
hypothesis_ids: [H1, H2]
required_cost_multipliers: [1, 2]
diagnostic_cost_multipliers: [3]
minimum_total_episodes: 100
minimum_fold_episodes: 20
minimum_profit_factor: '1.2'
maximum_drawdown_pct: '10'
seed: 0
instrument_dispositions:
  SPY: redesign
  QQQ: frozen
  GLD: parked
  BTC/USD: parked
  USO: unchanged_disabled_control
```

```python
class DuplicateKeyError(ValueError):
    """Raised before model validation when YAML repeats any mapping key."""


class UniqueKeySafeLoader(yaml.SafeLoader):
    pass


def _construct_unique_mapping(
    loader: UniqueKeySafeLoader, node: yaml.MappingNode, deep: bool = False,
) -> dict[object, object]:
    result: dict[object, object] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in result:
            raise DuplicateKeyError(f"duplicate YAML key: {key!r}")
        result[key] = loader.construct_object(value_node, deep=deep)
    return result


UniqueKeySafeLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_unique_mapping,
)


def load_phase9b_policy_bytes(raw: bytes) -> Phase9BPolicy:
    decoded = yaml.load(raw.decode("utf-8"), Loader=UniqueKeySafeLoader)
    return Phase9BPolicy.model_validate(decoded)


def load_phase9b_policy(path: Path) -> Phase9BPolicy:
    return load_phase9b_policy_bytes(path.read_bytes())


class Phase9BPolicy(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", revalidate_instances="always")
    namespace: Literal["phase9b-spy-redesign-v1"]
    schema_version: Literal[1]
    instrument: Literal["SPY"]
    timeframe: Literal["15min"]
    development: Phase9BInterval
    permanently_forbidden: Phase9BInterval
    reserved_from: datetime
    h1: H1Grid
    h2: H2Grid
    baseline_candidate_id: Literal["B0"]
    hypothesis_ids: tuple[Literal["H1"], Literal["H2"]]
    required_cost_multipliers: tuple[Literal[1, 2], Literal[1, 2]]
    diagnostic_cost_multipliers: tuple[Literal[3]]
    minimum_total_episodes: Literal[100]
    minimum_fold_episodes: Literal[20]
    minimum_profit_factor: Decimal
    maximum_drawdown_pct: Decimal
    seed: Literal[0]
    instrument_dispositions: dict[str, str]

    @model_validator(mode="before")
    @classmethod
    def _exact_ordered_raw_map(cls, raw: object) -> object:
        if not isinstance(raw, dict):
            raise ValueError("Phase 9B policy must be a mapping")
        dispositions = raw.get("instrument_dispositions")
        if not isinstance(dispositions, dict) or tuple(dispositions.items()) != APPROVED_DISPOSITIONS:
            raise ValueError("instrument_dispositions must equal the approved exact ordered map")
        return raw

    @model_validator(mode="after")
    def _exact_fixed_values(self) -> Phase9BPolicy:
        if self.required_cost_multipliers != (1, 2):
            raise ValueError("required_cost_multipliers must equal exactly (1, 2)")
        if self.diagnostic_cost_multipliers != (3,):
            raise ValueError("diagnostic_cost_multipliers must equal exactly (3,)")
        exact_sequences = (
            ("H1 lifetime_bars", self.h1.lifetime_bars, (8, 16, 32)),
            ("H1 neutral_rearm_bars", self.h1.neutral_rearm_bars, (1, 2, 3)),
            ("H2 windows", self.h2.windows, (20, 40, 80)),
            ("H2 entry_thresholds", self.h2.entry_thresholds, (Decimal("1.0"), Decimal("1.5"), Decimal("2.0"))),
            ("hypothesis_ids", self.hypothesis_ids, ("H1", "H2")),
        )
        for name, actual, approved in exact_sequences:
            if actual != approved:
                raise ValueError(f"{name} must equal the approved exact ordered sequence")
        if self.baseline_candidate_id != "B0":
            raise ValueError("baseline_candidate_id must equal B0")
        if tuple(self.instrument_dispositions.items()) != APPROVED_DISPOSITIONS:
            raise ValueError("instrument_dispositions must equal the approved exact ordered map")
        return self
```

- [ ] **Step 4: Implement the exact 19-definition registry and neighbors**

```python
def build_candidate_registry(policy: Phase9BPolicy) -> tuple[Phase9BCandidate, ...]:
    candidates = [Phase9BCandidate(candidate_id="B0", family=Phase9BFamily.B0, parameters=())]
    candidates.extend(
        Phase9BCandidate(
            candidate_id=f"H1-L{lifetime:03d}-R{rearm}",
            family=Phase9BFamily.H1,
            parameters=(("lifetime_bars", str(lifetime)), ("neutral_rearm_bars", str(rearm))),
        )
        for lifetime in policy.h1.lifetime_bars
        for rearm in policy.h1.neutral_rearm_bars
    )
    candidates.extend(
        Phase9BCandidate(
            candidate_id=f"H2-N{window:03d}-K{int(threshold * 100):03d}",
            family=Phase9BFamily.H2,
            parameters=(("entry_threshold", format(threshold, "f")), ("window", str(window))),
        )
        for window in policy.h2.windows
        for threshold in policy.h2.entry_thresholds
    )
    result = tuple(candidates)
    if len(result) != 19 or len({item.candidate_id for item in result}) != 19:
        raise ValueError("Phase 9B registry must contain exactly 19 unique definitions")
    return result
```

```python
def test_candidate_parameter_vocabulary_is_canonical_and_aliases_fail() -> None:
    registry = build_candidate_registry(committed_policy())
    assert all(tuple(dict(item.parameters)) == ("lifetime_bars", "neutral_rearm_bars")
               for item in registry if item.family is Phase9BFamily.H1)
    assert all(tuple(dict(item.parameters)) == ("entry_threshold", "window")
               for item in registry if item.family is Phase9BFamily.H2)
    serialized = canonical_phase9b_json({"registry": registry})
    assert b'"lifetime"' not in serialized and b'"threshold"' not in serialized
    with pytest.raises(ValidationError):
        Phase9BCandidate(candidate_id="bad", family="H1", parameters=(("lifetime", "8"),))
```

- [ ] **Step 5: Run GREEN and quality gates**

Run: `python -m pytest tests/backtest/test_phase9b_models.py tests/backtest/test_phase9b_policy.py -q`

Expected: PASS with 19 unique candidates, exact corners/edges/interior neighbors, strict unknown-field rejection, and unchanged disabled YAML.

Run: `python -O -m pytest tests/backtest/test_phase9b_models.py tests/backtest/test_phase9b_policy.py -q`

Expected: identical PASS count.

- [ ] **Step 6: Commit the policy boundary**

```bash
git add config/phase9b_spy_redesign.yaml src/tradebot/backtest/phase9b_models.py src/tradebot/backtest/phase9b_policy.py tests/backtest/test_phase9b_models.py tests/backtest/test_phase9b_policy.py
git commit -m "feat: define phase 9b research policy"
```

### Task 2: Authenticate development-data authority and validate every raw byte

**Files:**
- Create: `src/tradebot/backtest/phase9b_authority.py`
- Create: `src/tradebot/backtest/phase9b_custody.py`
- Create: `src/tradebot/backtest/phase9b_dataset.py`
- Create: `tests/backtest/test_phase9b_authority.py`
- Create: `tests/backtest/test_phase9b_custody.py`
- Create: `tests/backtest/test_phase9b_dataset.py`
- Modify: `tests/test_architecture_boundaries.py`

**Interfaces:**
- Consumes: `Phase9BPolicy`, `Phase9BDatasetManifest`, `Phase9BDatasetFile`, and a calendar implementing `expected_intervals(symbol: str, timeframe: Timeframe, start: datetime, end: datetime) -> tuple[tuple[datetime, datetime], ...]`.
- Produces: `Phase9BAuthorityContext(implementation_candidate_commit, implementation_tree_sha256, plan_sha256, policy_sha256, dataset_manifest_sha256, input_root, output_root, allowed_operations)`.
- Produces: `Phase9BDevelopmentDataCapability(raw_authority_bytes: bytes, expected_artifact_sha256: str)`; callers may construct it, but no operation trusts it until full re-verification.
- Produces: `require_development_data_authority(capability: Phase9BDevelopmentDataCapability, expected: Phase9BAuthorityContext, operation: Phase9BOperation) -> Phase9BDevelopmentDataAuthority`, which strict-parses `raw_authority_bytes`, checks SHA-256, exact context/operation/path bindings, authority status and canonical bytes, and returns a freshly reconstructed frozen model.
- Produces: `validate_phase9b_custody(*, authority, authority_context, manifest_path, input_root, output_root, policy, read_manifest_bytes, path_ops) -> Phase9BValidatedDataset`; the separately and fully typed `preflight_phase9b_dataset` public boundary authenticates first and only then delegates to custody with the same capability/context.
- Produces: `preflight_phase9b_dataset(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, manifest_path: Path, input_root: Path, output_root: Path, policy: Phase9BPolicy, read_manifest_bytes: Callable[[Path], bytes]) -> Phase9BValidatedDataset`.
- Produces: `open_and_validate_phase9b_bars(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, dataset: Phase9BValidatedDataset, policy: Phase9BPolicy, calendar: Phase9BSessionCalendar, read_data_bytes: Callable[[Path], bytes]) -> Phase9BParsedDataset`.
- Produces: `seal_phase9b_dataset_manifest(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, policy: Phase9BPolicy, calendar: Phase9BSessionCalendar, read_data_bytes: Callable[[Path], bytes], path_ops: PathOperations) -> Phase9BDatasetManifest`; it authenticates `CUSTODY_SEAL_MANIFEST`, uses only the custody authority's literal declared input files/provenance, opens and validates each raw file once, and returns the canonical sealed manifest without executing a strategy/backtest.
- Produces: `Phase9BDatasetManifest(..., excluded_partial_bars: tuple[Phase9BPartialBarEvidence, ...], coverage: Phase9BCoverageEvidence)` and `Phase9BParsedDataset(bars: tuple[Bar, ...], excluded_partial_bars: tuple[Phase9BPartialBarEvidence, ...], coverage: Phase9BCoverageEvidence)`. `build_partial_bar_evidence(*, bar, source_repo_relative_path, source_sha256, line_number)` is the only constructor for this evidence. Sealing and loading call it with the same normalized repository-relative path, exact opened-source SHA-256 and one-based line number; both exclude partial rows, bind the exact same immutable representation, and compute coverage only from complete eligible bars.
- Produces: `Phase9BDataError(code: str, message: str)` with `BLOCKED_AUTHORITY`, `BLOCKED_DATA_ISOLATION`, and `INVALID_PROVENANCE`.
- Produces: `PathOperations.require_local_plain_file`, `require_local_plain_directory`, and `require_absent_local_output`; each rejects relative/URL/UNC paths, traversal, reparse points/symlinks, root overlap, and undeclared files without broad discovery.
- Produces: `validate_manifest_metadata_and_paths(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, manifest: Phase9BDatasetManifest, input_root: Path, policy: Phase9BPolicy, path_ops: PathOperations) -> tuple[Phase9BPlannedDatasetFile, ...]`; it calls `require_development_data_authority(authority, authority_context, Phase9BOperation.CUSTODY_MANIFEST_VALIDATE)` before path inspection/model revalidation and then requires the manifest hash/context match, exact allowlisted relative paths, SPY/15min, development-only bounds, complete provenance, and one nonconflicting adjustment lineage.

- [ ] **Step 1: Write authority-before-everything RED tests**

```python
AUTHORITY_FAILURE_CASES = (
    "missing", "forged", "byte_tampered", "expired", "path_mismatched",
    "implementation_candidate_mismatched", "policy_mismatched",
    "dataset_mismatched", "operation_mismatched",
)

@pytest.mark.parametrize("boundary", ("custody", "preflight", "manifest_metadata", "custody_manifest_seal", "raw_loader"))
@pytest.mark.parametrize("capability_case", AUTHORITY_FAILURE_CASES)
def test_each_data_boundary_authenticates_before_its_own_downstream_operations(
    tmp_path: Path, boundary: str, capability_case: str,
) -> None:
    spies = BoundarySpies()  # separate counters for open/stat/hash/parse/lock/cache/subprocess/runner/report
    capability, context = authority_fixture(tmp_path, capability_case)
    with pytest.raises(Phase9BDataError) as caught:
        invoke_data_boundary(
            boundary,
            authority=capability,
            authority_context=context,
            read_manifest_bytes=spies.open,
            read_data_bytes=spies.open,
            path_ops=spies.path_ops,
            hash_bytes=spies.hash,
            parse_bytes=spies.parse,
        )
    assert caught.value.code == "BLOCKED_AUTHORITY"
    assert spies.calls == {
        "open": 0, "stat": 0, "hash": 0, "parse": 0, "lock": 0,
        "cache": 0, "subprocess": 0, "runner": 0, "report": 0,
    }

@pytest.mark.parametrize("boundary", ("custody", "preflight", "manifest_metadata", "custody_manifest_seal", "raw_loader"))
def test_each_data_boundary_valid_authority_positive_control(boundary: str, tmp_path: Path) -> None:
    spies = BoundarySpies()
    result = invoke_data_boundary(
        boundary, authority=valid_capability(tmp_path), authority_context=valid_context(tmp_path),
        read_manifest_bytes=spies.open, read_data_bytes=spies.open,
        path_ops=spies.path_ops, hash_bytes=spies.hash, parse_bytes=spies.parse,
    )
    assert result.authority_verified is True
    assert spies.first_call == expected_first_downstream_call(boundary)
```

`invoke_data_boundary()` is a test-only dispatcher with literal branches to `validate_phase9b_custody`, `preflight_phase9b_dataset`, `validate_manifest_metadata_and_paths`, `seal_phase9b_dataset_manifest`, and `open_and_validate_phase9b_bars`; it asserts `BLOCKED_AUTHORITY` for negative cases. `BoundarySpies` is instantiated per invocation, so no assertion can pass because a different boundary happened not to run.

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_phase9b_authority.py tests/backtest/test_phase9b_custody.py tests/backtest/test_phase9b_dataset.py -q`

Expected: FAIL during collection with `ModuleNotFoundError: tradebot.backtest.phase9b_authority`.

- [ ] **Step 3: Implement the authenticated typed capability**

```python
def require_development_data_authority(
    capability: Phase9BDevelopmentDataCapability,
    expected: Phase9BAuthorityContext,
    operation: Phase9BOperation,
) -> Phase9BDevelopmentDataAuthority:
    if type(capability) is not Phase9BDevelopmentDataCapability:
        raise Phase9BDataError("BLOCKED_AUTHORITY", "typed capability is required")
    raw = bytes(capability.raw_authority_bytes)  # the only bytes verification may read
    if hashlib.sha256(raw).hexdigest() != capability.expected_artifact_sha256:
        raise Phase9BDataError("BLOCKED_AUTHORITY", "authority byte hash mismatch")
    authority = Phase9BDevelopmentDataAuthority.model_validate(
        strict_json_loads(raw, reject_duplicate_keys=True, reject_nonfinite=True)
    )
    canonical = canonical_phase9b_json(authority)
    if raw != canonical or authority.context != expected or operation not in authority.allowed_operations:
        raise Phase9BDataError("BLOCKED_AUTHORITY", "authority context or operation mismatch")
    if authority.expires_at_utc <= datetime.now(timezone.utc):
        raise Phase9BDataError("BLOCKED_AUTHORITY", "authority expired")
    if authority.status != "AUTHORIZED" or authority.gate_a or authority.paper or authority.live:
        raise Phase9BDataError("BLOCKED_AUTHORITY", "authority status is not usable")
    return authority
```

- [ ] **Step 4: Implement authority-first custody with no raw data open**

```python
def preflight_phase9b_dataset(
    *, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext,
    manifest_path: Path, input_root: Path, output_root: Path, policy: Phase9BPolicy,
    read_manifest_bytes: Callable[[Path], bytes],
) -> Phase9BValidatedDataset:
    require_development_data_authority(authority, authority_context, Phase9BOperation.PREFLIGHT)
    return validate_phase9b_custody(
        authority=authority, authority_context=authority_context, manifest_path=manifest_path,
        input_root=input_root, output_root=output_root, policy=policy,
        read_manifest_bytes=read_manifest_bytes, path_ops=PathOperations.system(),
    )

def validate_phase9b_custody(
    *, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext,
    manifest_path: Path, input_root: Path, output_root: Path, policy: Phase9BPolicy,
    read_manifest_bytes: Callable[[Path], bytes], path_ops: PathOperations,
) -> Phase9BValidatedDataset:
    require_development_data_authority(authority, authority_context, Phase9BOperation.CUSTODY_PREFLIGHT)
    checked_manifest = path_ops.require_local_plain_file(manifest_path)
    checked_input = path_ops.require_local_plain_directory(input_root)
    checked_output = path_ops.require_absent_local_output(output_root, disjoint_from=checked_input)
    manifest_bytes = read_manifest_bytes(checked_manifest)
    manifest = parse_dataset_manifest_strict(manifest_bytes)
    planned = validate_manifest_metadata_and_paths(
        authority=authority, authority_context=authority_context, manifest=manifest,
        input_root=checked_input, policy=policy, path_ops=path_ops,
    )
    return Phase9BValidatedDataset.from_metadata(manifest, checked_input, checked_output, planned)

def validate_manifest_metadata_and_paths(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    manifest: Phase9BDatasetManifest,
    input_root: Path,
    policy: Phase9BPolicy,
    path_ops: PathOperations,
) -> tuple[Phase9BPlannedDatasetFile, ...]:
    require_development_data_authority(
        authority, authority_context, Phase9BOperation.CUSTODY_MANIFEST_VALIDATE
    )
    canonical = Phase9BDatasetManifest.model_validate(manifest.model_dump(mode="python"))
    if canonical.symbol != "SPY" or canonical.timeframe != "15min":
        raise Phase9BDataError("INVALID_PROVENANCE", "manifest identity mismatch")
    if canonical.start != policy.development.start or canonical.end != policy.development.end:
        raise Phase9BDataError("INVALID_PROVENANCE", "manifest bounds mismatch")
    if canonical.adjustment_lineage.status != "known_nonconflicting":
        raise Phase9BDataError("INVALID_PROVENANCE", "adjustment lineage is not sealed")
    planned = tuple(
        Phase9BPlannedDatasetFile.from_declared(
            item, path_ops.require_allowlisted_child(input_root, item.relative_path)
        )
        for item in canonical.files
    )
    if tuple(item.relative_path for item in planned) != canonical.allowed_relative_paths:
        raise Phase9BDataError("BLOCKED_DATA_ISOLATION", "file allowlist mismatch")
    return planned
```

Exact path-component checks must not follow attacker-controlled links. The preflight opens only the authority bytes already held in memory and then the named manifest; it never opens a raw bar file.

- [ ] **Step 5: Implement the typed raw-byte parser and every normative check**

```python
class Phase9BPartialBarEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", revalidate_instances="always")
    source_repo_relative_path: str
    source_sha256: str
    line_number: int
    timestamp: datetime
    end_timestamp: datetime
    symbol: Literal["SPY"]
    timeframe: Literal["15min"]
    row_identity_sha256: str


def build_partial_bar_evidence(
    *, bar: Bar, source_repo_relative_path: str | PurePosixPath,
    source_sha256: str, line_number: int,
) -> Phase9BPartialBarEvidence:
    candidate = PurePosixPath(str(source_repo_relative_path).replace("\\", "/"))
    if candidate.is_absolute() or candidate.as_posix() in ("", ".") or ".." in candidate.parts:
        raise Phase9BDataError("INVALID_PROVENANCE", "partial evidence source path is not repository-relative")
    normalized_path = candidate.as_posix()
    normalized_sha256 = source_sha256.lower()
    if not re.fullmatch(r"[0-9a-f]{64}", normalized_sha256):
        raise Phase9BDataError("INVALID_PROVENANCE", "partial evidence source hash is not SHA-256")
    if line_number < 1:
        raise Phase9BDataError("INVALID_PROVENANCE", "partial evidence line number is not one-based")
    return Phase9BPartialBarEvidence(
        source_repo_relative_path=normalized_path,
        source_sha256=normalized_sha256,
        line_number=line_number,
        timestamp=bar.timestamp,
        end_timestamp=bar.end_timestamp,
        symbol=bar.symbol,
        timeframe=bar.timeframe.value,
        row_identity_sha256=hashlib.sha256(canonical_phase9b_json(bar)).hexdigest(),
    )


def open_and_validate_phase9b_bars(
    *, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext,
    dataset: Phase9BValidatedDataset, policy: Phase9BPolicy,
    calendar: Phase9BSessionCalendar, read_data_bytes: Callable[[Path], bytes],
) -> Phase9BParsedDataset:
    require_development_data_authority(authority, authority_context, Phase9BOperation.SEAL)
    full_bars: list[Bar] = []
    excluded_partial: list[Phase9BPartialBarEvidence] = []
    for declared in dataset.files:
        raw = read_data_bytes(declared.path)
        source_sha256 = hashlib.sha256(raw).hexdigest()
        if source_sha256 != declared.content_sha256 or len(raw) != declared.byte_length:
            raise Phase9BDataError("INVALID_PROVENANCE", "raw bytes disagree with manifest")
        for line_number, payload in strict_jsonl_records(raw):
            bar = parse_phase9b_bar(payload, line_number=line_number)
            validate_bar_identity_ohlcv_and_bounds(bar, policy=policy, declared=declared)
            if bar.is_partial:
                excluded_partial.append(build_partial_bar_evidence(
                    bar=bar,
                    source_repo_relative_path=declared.relative_path,
                    source_sha256=source_sha256,
                    line_number=line_number,
                ))
            else:
                full_bars.append(bar)
    ordered = require_unique_monotonic_bar_identities(tuple(full_bars))
    coverage = validate_expected_session_coverage(ordered, calendar, dataset.manifest)
    if coverage.unexpected_missing_count:
        raise Phase9BDataError("INVALID_PROVENANCE", "complete eligible bars do not cover every expected slot")
    if tuple(excluded_partial) != dataset.manifest.excluded_partial_bars:
        raise Phase9BDataError("INVALID_PROVENANCE", "partial-bar evidence differs from sealed manifest")
    validate_adjustment_lineage(dataset.manifest.adjustment_lineage, authority_context)
    return Phase9BParsedDataset(bars=ordered, excluded_partial_bars=tuple(excluded_partial), coverage=coverage)

def seal_phase9b_dataset_manifest(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    policy: Phase9BPolicy,
    calendar: Phase9BSessionCalendar,
    read_data_bytes: Callable[[Path], bytes],
    path_ops: PathOperations,
) -> Phase9BDatasetManifest:
    verified = require_development_data_authority(
        authority, authority_context, Phase9BOperation.CUSTODY_SEAL_MANIFEST
    )
    if verified.authority_kind != "CUSTODY_PREPARATION":
        raise Phase9BDataError("BLOCKED_AUTHORITY", "custody authority required")
    files: list[Phase9BDatasetFile] = []
    complete_bars: list[Bar] = []
    excluded_partial: list[Phase9BPartialBarEvidence] = []
    for declared in verified.declared_inputs:
        path = path_ops.require_allowlisted_child(Path(verified.input_root), declared.relative_path)
        raw = read_data_bytes(path)
        source_sha256 = hashlib.sha256(raw).hexdigest()
        records = tuple(
            (line_number, parse_phase9b_bar(payload, line_number=line_number))
            for line_number, payload in strict_jsonl_records(raw)
        )
        for line_number, bar in records:
            validate_bar_identity_ohlcv_and_bounds(bar, policy=policy, declared=declared)
            if bar.is_partial:
                excluded_partial.append(build_partial_bar_evidence(
                    bar=bar, source_repo_relative_path=declared.relative_path, source_sha256=source_sha256,
                    line_number=line_number,
                ))
            else:
                complete_bars.append(bar)
        files.append(Phase9BDatasetFile(
            relative_path=declared.relative_path, byte_length=len(raw),
            content_sha256=source_sha256, row_count=len(records),
            complete_row_count=sum(not bar.is_partial for _, bar in records),
            partial_row_count=sum(bar.is_partial for _, bar in records),
            first_timestamp=records[0][1].timestamp, last_timestamp=records[-1][1].timestamp,
            symbol="SPY", timeframe="15min", provenance=declared.provenance,
        ))
    ordered = require_unique_monotonic_bar_identities(tuple(complete_bars))
    coverage = validate_expected_session_coverage(ordered, calendar, policy.development)
    if coverage.unexpected_missing_count:
        raise Phase9BDataError("INVALID_PROVENANCE", "complete eligible bars do not cover every expected slot")
    return Phase9BDatasetManifest(
        schema_version=1, symbol="SPY", timeframe="15min",
        start=policy.development.start, end=policy.development.end,
        files=tuple(files), allowed_relative_paths=tuple(item.relative_path for item in files),
        adjustment_lineage=verified.adjustment_lineage,
        calendar_identity=verified.calendar_identity, coverage=coverage,
        excluded_partial_bars=tuple(excluded_partial),
        custody_authority_sha256=hashlib.sha256(authority.raw_authority_bytes).hexdigest(),
    )
```

`strict_jsonl_records()` rejects duplicate keys recursively at every object depth. `parse_phase9b_bar()` requires canonical `YYYY-MM-DDTHH:MM:SSZ` UTC text, exact SPY/15min identity, a 15-minute-aligned interval, and no undeclared fields. `validate_bar_identity_ohlcv_and_bounds()` enforces `low <= min(open, close) <= max(open, close) <= high`, finite positive OHLC, finite nonnegative volume, eligible regular-session/calendar identity, and exact half-open bounds. `validate_expected_session_coverage()` permits only bound-calendar closures, rejects every absent eligible slot, never fills/interpolates, and records excluded partial bars without counting them. Adjustment lineage must carry one nonconflicting provider/export identity, convention, as-of semantics, and digest; unknown, conflicting, or future-dependent lineage is `INVALID_PROVENANCE`.

- [ ] **Step 6: Add adversarial parser regressions**

```python
@pytest.mark.parametrize(("case", "code"), (
    ("malformed_timestamp", "INVALID_PROVENANCE"),
    ("noncanonical_utc_timestamp", "INVALID_PROVENANCE"),
    ("non_15_minute_identity", "INVALID_PROVENANCE"),
    ("non_15_minute_alignment", "INVALID_PROVENANCE"),
    ("recursive_duplicate_json_key", "INVALID_PROVENANCE"),
    ("wrong_symbol", "INVALID_PROVENANCE"),
    ("wrong_timeframe", "INVALID_PROVENANCE"),
    ("undeclared_field", "INVALID_PROVENANCE"),
    ("out_of_order", "INVALID_PROVENANCE"),
    ("duplicate_identity_same_bytes", "INVALID_PROVENANCE"),
    ("duplicate_identity_conflicting_bytes", "INVALID_PROVENANCE"),
    ("low_above_open", "INVALID_PROVENANCE"),
    ("low_above_close", "INVALID_PROVENANCE"),
    ("high_below_open", "INVALID_PROVENANCE"),
    ("high_below_close", "INVALID_PROVENANCE"),
    ("low_above_high", "INVALID_PROVENANCE"),
    ("nan_price", "INVALID_PROVENANCE"),
    ("infinite_price", "INVALID_PROVENANCE"),
    ("zero_price", "INVALID_PROVENANCE"),
    ("negative_price", "INVALID_PROVENANCE"),
    ("nan_volume", "INVALID_PROVENANCE"),
    ("infinite_volume", "INVALID_PROVENANCE"),
    ("negative_volume", "INVALID_PROVENANCE"),
    ("out_of_session", "INVALID_PROVENANCE"),
    ("session_calendar_mismatch", "INVALID_PROVENANCE"),
    ("missing_eligible_bar", "INVALID_PROVENANCE"),
    ("before_lower_bound", "INVALID_PROVENANCE"),
    ("at_upper_bound", "INVALID_PROVENANCE"),
    ("after_upper_bound", "INVALID_PROVENANCE"),
    ("unknown_adjustment_lineage", "INVALID_PROVENANCE"),
    ("conflicting_adjustment_lineage", "INVALID_PROVENANCE"),
))
def test_opened_raw_bytes_fail_with_exact_code(case: str, code: str) -> None:
    fixture = dataset_case(case, authority="valid")
    with pytest.raises(Phase9BDataError) as caught:
        open_and_validate_phase9b_bars(**fixture.arguments)
    assert caught.value.code == code
    assert fixture.read_spy.open_count == 1

def test_exact_development_bounds_are_half_open_positive_controls() -> None:
    parsed = open_and_validate_phase9b_bars(**dataset_case(
        "exact_lower_and_last_valid_before_upper", authority="valid"
    ).arguments)
    assert parsed.coverage.start_bound == utc("2021-01-04T00:00:00Z")
    assert parsed.bars[0].timestamp == calendar().first_eligible_at_or_after(parsed.coverage.start_bound)
    assert parsed.bars[-1].end_timestamp < utc("2025-08-01T00:00:00Z")


def test_seal_through_load_accepts_partial_plus_complete_for_same_expected_slot() -> None:
    fixture = custody_case("partial_and_complete_same_slot_plus_calendar_closure")
    manifest = seal_phase9b_dataset_manifest(**fixture.seal_arguments)
    assert len(manifest.excluded_partial_bars) == 1
    assert manifest.coverage.unexpected_missing_count == 0
    validated = preflight_phase9b_dataset(
        **fixture.preflight_arguments(manifest_bytes=canonical_phase9b_json(manifest))
    )
    parsed = open_and_validate_phase9b_bars(
        **fixture.load_arguments(validated_dataset=validated)
    )
    sealed = manifest.excluded_partial_bars[0]
    loaded = parsed.excluded_partial_bars[0]
    expected = {
        "source_repo_relative_path": "data/phase9b/development/spy-15min.jsonl",
        "source_sha256": hashlib.sha256(fixture.raw_bytes).hexdigest(),
        "line_number": 2,
        "timestamp": fixture.partial_bar.timestamp,
        "end_timestamp": fixture.partial_bar.end_timestamp,
        "symbol": "SPY",
        "timeframe": "15min",
        "row_identity_sha256": hashlib.sha256(
            canonical_phase9b_json(fixture.partial_bar)
        ).hexdigest(),
    }
    assert sealed.model_dump(mode="python") == expected
    assert loaded.model_dump(mode="python") == expected
    assert loaded == sealed
    assert all(not bar.is_partial for bar in parsed.bars)
    assert parsed.coverage.calendar_closure_count == 1
    assert parsed.coverage.unexpected_missing_count == 0


def test_seal_rejects_expected_slot_covered_only_by_partial_row() -> None:
    fixture = custody_case("partial_only_expected_slot")
    with pytest.raises(Phase9BDataError, match="complete eligible bars do not cover every expected slot") as caught:
        seal_phase9b_dataset_manifest(**fixture.seal_arguments)
    assert caught.value.code == "INVALID_PROVENANCE"
    assert fixture.manifest_write_count == 0
```

All parser cases above use valid authority and assert the guarded reader opened the exact declared file once, proving the check examined actual opened bytes after authentication. Partial semantics are tested only through the real custody seal, canonical manifest, preflight, and load path: the one shared constructor normalizes and binds repository-relative source path, exact opened-source SHA-256, one-based line number, timestamps, symbol, timeframe and canonical row identity into one immutable representation used byte-for-byte by seal and load. A partial row is immutable exclusion evidence and never coverage; a separate complete row for the same expected slot permits sealing/loading; a partial-only expected slot fails sealing with no manifest write. There is no reject-on-any-partial rule and no direct ad-hoc partial-evidence construction. Zero volume is a valid positive control. Exact lower-bound start and the last complete aligned bar ending before the upper bound pass; a bar beginning exactly at the upper bound fails.

- [ ] **Step 7: Add the import-surface guard**

```python
def test_phase9b_data_modules_have_no_network_broker_credential_or_environment_surface() -> None:
    imports = set().union(*(imported_modules(SRC_ROOT / "backtest" / name) for name in (
        "phase9b_authority.py", "phase9b_custody.py", "phase9b_dataset.py"
    )))
    forbidden = {"alpaca", "httpx", "requests", "socket", "urllib", "os.environ", "dotenv"}
    assert not {name for name in imports if any(name.startswith(root) for root in forbidden)}
```

- [ ] **Step 8: Run GREEN and optimized gates**

Run: `python -m pytest tests/backtest/test_phase9b_authority.py tests/backtest/test_phase9b_custody.py tests/backtest/test_phase9b_dataset.py tests/test_architecture_boundaries.py -q`

Expected: PASS; the Review Focus no-open test proves zero calls on every denial.

Run: `python -O -m pytest tests/backtest/test_phase9b_authority.py tests/backtest/test_phase9b_custody.py tests/backtest/test_phase9b_dataset.py -q`

Expected: identical PASS count.

- [ ] **Step 9: Commit authority, custody, and parser enforcement**

```bash
git add src/tradebot/backtest/phase9b_authority.py src/tradebot/backtest/phase9b_custody.py src/tradebot/backtest/phase9b_dataset.py tests/backtest/test_phase9b_authority.py tests/backtest/test_phase9b_custody.py tests/backtest/test_phase9b_dataset.py tests/test_architecture_boundaries.py
git commit -m "feat: authenticate phase 9b development data"
```

### Task 3: Add semantic run identity, cache verification, and append-only trial ledger

**Files:**
- Create: `src/tradebot/backtest/phase9b_identity.py`
- Create: `tests/backtest/test_phase9b_identity.py`

**Interfaces:**
- Consumes: strict models from Task 1, authenticated capability/context from Task 2, and the validated dataset identity from Task 2.
- Produces: `canonical_phase9b_json(value: BaseModel | Mapping[str, object]) -> bytes`.
- Produces: `build_phase9b_run_key(*, policy_sha256: str, plan_sha256: str, candidate: Phase9BCandidate, code_closure_sha256: str, engine_sha256: str, risk_sha256: str, config_sha256: str, cost_sha256: str, dataset_sha256: str, transform_sha256: str, calendar_sha256: str, fold: Phase9BInnerFold | Phase9BOuterFold, role: Phase9BRunRole, cost_multiplier: int, environment_sha256: str, seed: Literal[0]) -> Phase9BRunKey`.
- Produces: `append_trial_record(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, path: Path, record: Phase9BTrialRecord) -> None` with authority checked before locking/stat/read/write, exact replay as no-op, and differing duplicate attempt/run identities rejected.
- Produces: `read_verified_phase9b_receipt(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, run_dir: Path, expected: Phase9BRunKey) -> Phase9BRunReceipt` with authority checked before path inspection.
- Produces: `lookup_phase9b_cache(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, cache_root: Path, expected: Phase9BRunKey) -> Phase9BRunReceipt | None`; authority re-verification precedes `exists()`, `stat()`, hashing, or reading.
- Produces: `verify_every_bound_file(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, receipt: Phase9BRunReceipt, run_dir: Path, path_ops: PathOperations) -> None`; it authenticates `Phase9BOperation.RECEIPT_BOUND_FILES` before stat/open/hash and then iterates the receipt's sorted literal relative-path manifest, rejects escape/reparse/non-file targets, and compares each declared byte length and SHA-256.

- [ ] **Step 1: Write identity and collision RED tests**

```python
def test_run_identity_changes_for_every_semantic_component() -> None:
    base = run_key_inputs()
    digest = build_phase9b_run_key(**base).digest
    for field, replacement in semantic_mutations(base).items():
        assert build_phase9b_run_key(**(base | {field: replacement})).digest != digest, field


def test_candidate_identity_uses_only_canonical_parameter_names() -> None:
    h1 = candidate("H1-L008-R1", (("lifetime_bars", "8"), ("neutral_rearm_bars", "1")))
    h2 = candidate("H2-N020-K150", (("entry_threshold", "1.5"), ("window", "20")))
    assert build_phase9b_run_key(**run_key_inputs(candidate=h1)).candidate.parameters == h1.parameters
    assert build_phase9b_run_key(**run_key_inputs(candidate=h2)).candidate.parameters == h2.parameters
    with pytest.raises(ValidationError):
        candidate("bad", (("lifetime", "8"), ("neutral_rearm_bars", "1")))


def test_cache_rejects_same_artifact_under_different_cost_fold_code_or_dataset_identity(
    tmp_path: Path,
) -> None:
    original = build_phase9b_run_key(**run_key_inputs())
    write_verified_fixture(tmp_path, original)
    for field in ("cost_multiplier", "fold", "code_closure_sha256", "dataset_sha256"):
        changed = build_phase9b_run_key(**(run_key_inputs() | one_mutation(field)))
        with pytest.raises(Phase9BIdentityError, match="identity"):
            lookup_phase9b_cache(
                authority=valid_capability(), authority_context=authority_context(),
                cache_root=tmp_path, expected=changed,
            )


def test_trial_ledger_is_append_only_and_exact_replay_is_idempotent(tmp_path: Path) -> None:
    record = trial_record(attempt_id="attempt-0001")
    append_trial_record(authority=valid_capability(), authority_context=authority_context(), path=tmp_path / "trial-ledger.jsonl", record=record)
    append_trial_record(authority=valid_capability(), authority_context=authority_context(), path=tmp_path / "trial-ledger.jsonl", record=record)
    assert (tmp_path / "trial-ledger.jsonl").read_bytes().count(b"\n") == 1
    with pytest.raises(Phase9BIdentityError):
        append_trial_record(authority=valid_capability(), authority_context=authority_context(), path=tmp_path / "trial-ledger.jsonl", record=record.model_copy(update={"result": "changed"}))

@pytest.mark.parametrize("boundary", ("trial_ledger_append", "receipt_read", "bound_file_verifier", "cache_lookup"))
@pytest.mark.parametrize("capability_case", AUTHORITY_FAILURE_CASES)
def test_each_identity_boundary_denies_before_its_own_operations(
    boundary: str, capability_case: str, tmp_path: Path,
) -> None:
    spies = IdentityBoundarySpies()
    with pytest.raises(Phase9BIdentityError, match="BLOCKED_AUTHORITY"):
        invoke_identity_boundary(
            boundary, capability_case=capability_case, root=tmp_path,
            lock=spies.lock, stat=spies.stat, read=spies.open,
            write=spies.open, hash_bytes=spies.hash, parse=spies.parse,
        )
    assert spies.calls == {"lock": 0, "stat": 0, "open": 0, "hash": 0, "parse": 0}

@pytest.mark.parametrize("boundary", ("trial_ledger_append", "receipt_read", "bound_file_verifier", "cache_lookup"))
def test_each_identity_boundary_valid_authority_positive_control(boundary: str, tmp_path: Path) -> None:
    spies = IdentityBoundarySpies()
    invoke_identity_boundary(boundary, capability_case="valid", root=tmp_path, **spies.adapters)
    assert spies.first_call == expected_identity_operation(boundary)
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_phase9b_identity.py -q`

Expected: FAIL with missing identity functions.

- [ ] **Step 3: Implement canonical IDs and immutable records**

```python
def canonical_phase9b_json(value: BaseModel | Mapping[str, object]) -> bytes:
    payload = value.model_dump(mode="json") if isinstance(value, BaseModel) else dict(value)
    return (json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")


def lookup_phase9b_cache(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    cache_root: Path,
    expected: Phase9BRunKey,
) -> Phase9BRunReceipt | None:
    require_development_data_authority(authority, authority_context, Phase9BOperation.CACHE_READ)
    path = cache_root / expected.digest / "receipt.json"
    if not path.exists():
        return None
    receipt = Phase9BRunReceipt.model_validate(strict_json_loads(path.read_bytes()))
    if receipt.run_key != expected:
        raise Phase9BIdentityError("cache identity collision or semantic mismatch")
    verify_every_bound_file(
        authority=authority, authority_context=authority_context,
        receipt=receipt, run_dir=path.parent, path_ops=PathOperations.system(),
    )
    return receipt

def read_verified_phase9b_receipt(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    run_dir: Path,
    expected: Phase9BRunKey,
) -> Phase9BRunReceipt:
    require_development_data_authority(authority, authority_context, Phase9BOperation.RECEIPT_READ)
    raw = run_dir.joinpath("receipt.json").read_bytes()
    receipt = Phase9BRunReceipt.model_validate(strict_json_loads(raw))
    if receipt.run_key != expected or raw != canonical_phase9b_json(receipt):
        raise Phase9BIdentityError("receipt identity or canonical-byte mismatch")
    verify_every_bound_file(
        authority=authority, authority_context=authority_context,
        receipt=receipt, run_dir=run_dir, path_ops=PathOperations.system(),
    )
    return receipt

def verify_every_bound_file(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    receipt: Phase9BRunReceipt,
    run_dir: Path,
    path_ops: PathOperations,
) -> None:
    require_development_data_authority(
        authority, authority_context, Phase9BOperation.RECEIPT_BOUND_FILES
    )
    for declared in sorted(receipt.output_files, key=lambda item: item.relative_path):
        path = path_ops.require_allowlisted_child(run_dir, declared.relative_path)
        raw = path.read_bytes()
        if len(raw) != declared.byte_length or hashlib.sha256(raw).hexdigest() != declared.sha256:
            raise Phase9BIdentityError("bound output bytes changed")

def append_trial_record(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    path: Path,
    record: Phase9BTrialRecord,
) -> None:
    require_development_data_authority(authority, authority_context, Phase9BOperation.LEDGER_APPEND)
    encoded = canonical_phase9b_json(record)
    with exclusive_plain_file_lock(path.with_suffix(".lock")):
        existing = strict_jsonl_records(path.read_bytes()) if path.exists() else ()
        same_attempt = tuple(item for _, item in existing if item["attempt_id"] == record.attempt_id)
        if same_attempt:
            if len(same_attempt) == 1 and canonical_phase9b_json(same_attempt[0]) == encoded:
                return
            raise Phase9BIdentityError("attempt identity already has different bytes")
        atomic_replace_bytes(path, b"".join(canonical_phase9b_json(item) for _, item in existing) + encoded)
```

`strict_json_loads` and `strict_jsonl_records` use recursive duplicate-key rejection and reject NaN/Infinity. Tagged PF values are typed models. Neither semantic identity nor the ledger key contains wall-clock time or path spelling.

- [ ] **Step 4: Run GREEN, optimized, and canonicalization gates**

Run: `python -m pytest tests/backtest/test_phase9b_identity.py tests/backtest/test_artifacts.py -q`

Expected: PASS, including exact-byte canonical output and every semantic mutation.

Run: `python -O -m pytest tests/backtest/test_phase9b_identity.py -q`

Expected: identical PASS count.

- [ ] **Step 5: Commit identity and ledger**

```bash
git add src/tradebot/backtest/phase9b_identity.py tests/backtest/test_phase9b_identity.py
git commit -m "feat: bind phase 9b semantic identities"
```

### Task 4: Freeze B0 and expose one registry-backed constructor

**Files:**
- Modify: `src/tradebot/strategies/base.py`
- Modify: `src/tradebot/backtest/phase9b_policy.py`
- Modify: `tests/strategies/test_registration_bootstrap.py`
- Create: `tests/backtest/test_phase9b_baseline.py`

**Interfaces:**
- Produces: `build_registered_strategy(*, strategy_type: str, strategy_id: str, symbol: str, timeframe: Timeframe, parameters: BaseModel) -> Strategy` in `strategies/base.py`.
- Produces: `verify_b0_binding(config_dir: Path) -> Phase9BBaselineBinding` in `phase9b_policy.py`.
- `Phase9BBaselineBinding` records strategy/config source hashes, `moving_average_period=20`, `entry_threshold_sigma=1.5`, `exit_target="mean"`, and the frozen stop-sizing values without changing them.

- [ ] **Step 1: Write B0 and registry RED tests**

```python
def test_b0_matches_committed_spy_behavior_and_hashes() -> None:
    binding = verify_b0_binding(Path("config"))
    assert binding.strategy_id == "spy_mean_reversion"
    assert binding.parameters == (("entry_threshold_sigma", "1.5"), ("moving_average_period", "20"), ("exit_target", "mean"), ("stop_atr_multiple", "2.0"), ("stop_atr_period", "14"))
    assert len(binding.strategy_source_sha256) == 64
    assert len(binding.config_source_sha256) == 64


def test_single_registry_constructor_preserves_bulk_builder_semantics() -> None:
    config = spy_config(enabled=True)
    one = build_registered_strategy(
        strategy_type=config.strategy_type,
        strategy_id=config.name,
        symbol=config.symbol,
        timeframe=FIFTEEN_MIN,
        parameters=config.parameters,
    )
    assert type(one) is MeanReversionStrategy
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_phase9b_baseline.py tests/strategies/test_registration_bootstrap.py -q`

Expected: FAIL because `build_registered_strategy` and `verify_b0_binding` do not exist.

- [ ] **Step 3: Refactor without changing current config loading**

```python
def build_registered_strategy(
    *, strategy_type: str, strategy_id: str, symbol: str,
    timeframe: Timeframe, parameters: BaseModel,
) -> Strategy:
    bootstrap_strategy_registry()
    strategy_cls = _STRATEGY_REGISTRY.get(strategy_type)
    if strategy_cls is None:
        raise ValueError(f"No strategy class registered for strategy_type {strategy_type!r}")
    return strategy_cls(strategy_id, symbol, timeframe, parameters)
```

Make `build_strategies_from_config()` delegate only its final construction to this function. Do not change enabled filtering, symbol/timeframe lookup, or any deployed YAML.

- [ ] **Step 4: Run GREEN and all existing strategy/config neighbors**

Run: `python -m pytest tests/backtest/test_phase9b_baseline.py tests/strategies tests/test_config.py tests/test_phase6_integration.py -q`

Expected: PASS with unchanged existing strategy behavior and all deployed YAML disabled.

- [ ] **Step 5: Commit B0 and registry seam**

```bash
git add src/tradebot/strategies/base.py src/tradebot/backtest/phase9b_policy.py tests/strategies/test_registration_bootstrap.py tests/backtest/test_phase9b_baseline.py
git commit -m "refactor: expose registered research strategy builder"
```

### Task 5: Implement H1 as its own strategy family

**Files:**
- Create: `src/tradebot/strategies/spy_mean_reversion_h1.py`
- Modify: `src/tradebot/strategies/registry_bootstrap.py`
- Create: `tests/strategies/test_spy_mean_reversion_h1.py`
- Modify: `tests/test_architecture_boundaries.py`

**Interfaces:**
- Produces: `H1Parameters(lifetime_bars: Literal[8,16,32], neutral_rearm_bars: Literal[1,2,3])` with fixed 20/1.5/mean/2.0/14 properties.
- Produces registered type `phase9b_spy_h1` and `SpyMeanReversionH1Strategy(Strategy)`.
- Constructor consumes the frozen `BarEligibility.accepts(bar: Bar) -> bool` gate and `PriorCloseWindow(size=20)` whose `stats() -> tuple[Decimal, Decimal] | None` returns prior-bar mean and population standard deviation; both are existing shared semantics, not new decision owners.
- Produces `observe_warmup_bar(bar: Bar) -> None`, which applies the frozen eligibility gate and appends an eligible close to the 20-close window without evaluating thresholds, emitting a signal, or advancing latch/age/rearm state; and `begin_score() -> None`, which requires exactly 20 retained prior eligible closes and resets only the signal latch to ARMED with age/rearm counters zero.
- State is private enum `H1State.ARMED`, `ACTIVE`, `WAIT_NEUTRAL`; no order, fill, position, risk, or broker input exists.

- [ ] **Step 1: Write exhaustive H1 RED tests**

```python
@pytest.mark.parametrize("lifetime", [8, 16, 32])
@pytest.mark.parametrize("rearm", [1, 2, 3])
def test_h1_exact_lifetime_and_rearm_boundaries(lifetime: int, rearm: int) -> None:
    strategy = h1(lifetime=lifetime, rearm=rearm)
    bars = h1_boundary_sequence(lifetime=lifetime, rearm=rearm)
    emitted = [(i, signal.action, signal.reason) for i, bar in enumerate(bars) for signal in strategy.on_bar(bar)]
    assert emitted == expected_h1_events(lifetime=lifetime, rearm=rearm)


def test_h1_mean_touch_and_lifetime_tie_emits_one_exit_then_waits() -> None:
    signals = drive(h1(lifetime=8, rearm=1), tie_fixture())
    assert [(s.action, s.reason_code) for s in signals] == [
        (SignalAction.ENTER_LONG, "entry_band"),
        (SignalAction.EXIT_LONG, "both"),
    ]


@pytest.mark.parametrize("execution_outcome", ["rejected", "unfilled", "partial_fill"])
def test_h1_state_never_reads_execution_outcome(execution_outcome: str) -> None:
    assert drive(h1(), market_fixture(execution_outcome)) == drive(h1(), market_fixture("none"))

def test_h1_warmup_retains_prior_closes_and_starts_score_armed() -> None:
    strategy = h1()
    for bar in twenty_eligible_training_prefix_bars():
        assert strategy.observe_warmup_bar(bar) is None
    strategy.begin_score()
    assert strategy.state is H1State.ARMED
    assert strategy.prior_close_count == 20
    assert strategy.on_bar(first_score_entry_bar()) == [entry_signal(reason_code="entry_band")]
    assert strategy.warmup_signal_count == 0


@pytest.mark.parametrize("lifetime_bars", (8, 16, 32))
def test_h1_lifetime_bars_counts_only_post_entry_eligible_bars(lifetime_bars: int) -> None:
    strategy = warmed_h1(lifetime_bars=lifetime_bars, neutral_rearm_bars=1)
    assert strategy.on_bar(entry_bar_below_band()) == [entry_signal(reason_code="entry_band")]
    for index in range(lifetime_bars - 1):
        assert strategy.on_bar(active_bar_below_mean(index=index)) == []
        assert strategy.state is H1State.ACTIVE
    assert strategy.on_bar(active_bar_below_mean(index=lifetime_bars - 1)) == [
        exit_signal(reason_code="lifetime")
    ]
    assert strategy.state is H1State.WAIT_NEUTRAL


@pytest.mark.parametrize("neutral_rearm_bars", (1, 2, 3))
def test_h1_neutral_rearm_boundary_arms_on_rth_bar_and_reenters_only_next_bar(
    neutral_rearm_bars: int,
) -> None:
    strategy = h1_after_lifetime_exit(neutral_rearm_bars=neutral_rearm_bars)
    for index in range(neutral_rearm_bars - 1):
        assert strategy.on_bar(neutral_bar(index=index)) == []
        assert strategy.state is H1State.WAIT_NEUTRAL
    assert strategy.on_bar(neutral_bar(index=neutral_rearm_bars - 1)) == []
    assert strategy.state is H1State.ARMED
    assert strategy.on_bar(next_entry_bar_below_band()) == [entry_signal(reason_code="entry_band")]


def test_h1_warmup_never_advances_lifetime_or_rearm_state() -> None:
    strategy = h1(lifetime_bars=8, neutral_rearm_bars=3)
    initial = (strategy.state, strategy.active_age, strategy.neutral_count)
    for bar in twenty_eligible_training_prefix_bars():
        strategy.observe_warmup_bar(bar)
        assert (strategy.state, strategy.active_age, strategy.neutral_count) == initial
    strategy.begin_score()
    assert (strategy.state, strategy.active_age, strategy.neutral_count) == (H1State.ARMED, 0, 0)
```

```python
@pytest.mark.parametrize("case", (
    "lifetime_minus_one_then_lifetime", "rearm_minus_one_then_rearm", "next_bar_only_reentry",
    "zero_dispersion_inclusive_entry", "invalid_bar_no_advance", "partial_bar_no_advance",
    "out_of_session_no_advance", "indicator_updates_after_decision", "duplicate_bar_rejected",
))
def test_h1_boundary_contract(case: str) -> None:
    result = drive_h1_case(case)
    assert result.events == expected_h1_case(case)
    assert all(count <= 1 for count in result.signal_count_by_bar.values())
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/strategies/test_spy_mean_reversion_h1.py -q`

Expected: FAIL with missing H1 module.

- [ ] **Step 3: Implement the separate H1 state machine**

```python
@register_strategy("phase9b_spy_h1")
class SpyMeanReversionH1Strategy(Strategy):
    def observe_warmup_bar(self, bar: Bar) -> None:
        if self._eligibility.accepts(bar):
            self._rolling.update(bar.close)

    def begin_score(self) -> None:
        if self._rolling.count != 20:
            raise ValueError("H1 score requires exactly 20 retained prior eligible closes")
        self._state = H1State.ARMED
        self._age = 0
        self._neutral_count = 0

    def on_bar(self, bar: Bar) -> list[Signal]:
        if not self._eligibility.accepts(bar):
            return []
        prior = self._rolling.stats()
        signal: Signal | None = None
        if prior is not None:
            prior_mean, prior_population_std = prior
            if prior_population_std < 0 or not all(
                value.is_finite() for value in (bar.close, prior_mean, prior_population_std)
            ):
                raise ValueError("H1 requires finite close/mean and nonnegative dispersion")
            entry_band = prior_mean - Decimal("1.5") * prior_population_std
            if self._state is H1State.ARMED:
                if bar.close <= entry_band:
                    signal = Signal(
                        strategy_id=self.strategy_id, symbol=self.symbol,
                        timestamp=bar.timestamp, action=SignalAction.ENTER_LONG,
                        reason_code="entry_band",
                    )
                    self._state = H1State.ACTIVE
                    self._age = 0
                    self._neutral_count = 0
            elif self._state is H1State.ACTIVE:
                self._age += 1
                mean_touch = bar.close >= prior_mean
                lifetime = self._age >= self.parameters.lifetime_bars
                if mean_touch or lifetime:
                    reason = "both" if mean_touch and lifetime else "mean_touch" if mean_touch else "lifetime"
                    signal = Signal(
                        strategy_id=self.strategy_id, symbol=self.symbol,
                        timestamp=bar.timestamp, action=SignalAction.EXIT_LONG,
                        reason_code=reason,
                    )
                    self._state = H1State.WAIT_NEUTRAL
                    self._neutral_count = 0
            else:
                if bar.close > entry_band:
                    self._neutral_count += 1
                    if self._neutral_count == self.parameters.neutral_rearm_bars:
                        self._state = H1State.ARMED
                        self._neutral_count = 0
                else:
                    self._neutral_count = 0
        self._rolling.update(bar.close)
        return [] if signal is None else [signal]
```

The constructor initializes a fresh 20-close window at the permitted training-prefix warm-up start. `observe_warmup_bar` fills it chronologically while signals/orders are suppressed; `begin_score` retains the buffer but resets the market latch to ARMED so no warm-up episode leaks. The implementation above is the complete principal state transition: the entry bar remains age zero, only subsequent eligible bars age ACTIVE, an exit bar does not count toward rearming, the Rth neutral bar only arms, and one signal at most can be returned. The module has no imports from execution, risk, portfolio, brokers, backtest, environment, filesystem, or clock.

- [ ] **Step 4: Run GREEN and strategy architecture gates**

Run: `python -m pytest tests/strategies/test_spy_mean_reversion_h1.py tests/strategies/test_mean_reversion.py tests/test_architecture_boundaries.py -q`

Expected: PASS; B0 tests remain unchanged.

Run: `python -O -m pytest tests/strategies/test_spy_mean_reversion_h1.py -q`

Expected: identical PASS count.

- [ ] **Step 5: Commit H1**

```bash
git add src/tradebot/strategies/spy_mean_reversion_h1.py src/tradebot/strategies/registry_bootstrap.py tests/strategies/test_spy_mean_reversion_h1.py tests/test_architecture_boundaries.py
git commit -m "feat: add bounded spy rearming strategy"
```

### Task 6: Implement H2 as its own strategy family

**Files:**
- Create: `src/tradebot/strategies/spy_mean_reversion_h2.py`
- Modify: `src/tradebot/strategies/registry_bootstrap.py`
- Create: `tests/strategies/test_spy_mean_reversion_h2.py`
- Modify: `tests/test_architecture_boundaries.py`

**Interfaces:**
- Produces: `H2Parameters(window: Literal[20,40,80], entry_threshold: Decimal)` with threshold restricted to 1.0/1.5/2.0 and frozen stop-sizing properties.
- Produces registered type `phase9b_spy_h2` and `SpyMeanReversionH2Strategy(Strategy)`.
- Produces pure `causal_log_trend(prior_positive_closes: tuple[float, ...], window: int) -> CausalTrend | None`, where `CausalTrend(center_log: float, residual_population_std: float)` is finite.

- [ ] **Step 1: Write hand-computable H2 RED tests**

```python
def test_causal_trend_matches_hand_computed_fixture() -> None:
    trend = causal_log_trend((1.0, math.e, math.e**2), window=3)
    assert trend == CausalTrend(center_log=3.0, residual_population_std=0.0)


def test_h2_uses_prior_n_only_and_future_append_cannot_change_history() -> None:
    prefix = geometric_fixture(20) + [entry_bar()]
    original = drive(h2(window=20, threshold="1.5"), prefix)
    extended = drive(h2(window=20, threshold="1.5"), prefix + hostile_future_bars())
    assert extended[: len(original)] == original


def test_zero_dispersion_blocks_entry_but_not_active_trend_center_exit() -> None:
    strategy = active_h2_with_zero_residuals()
    assert strategy.on_bar(center_touch_bar()) == [exit_signal(reason_code="trend_center")]
    assert h2().on_bar(zero_dispersion_entry_bar()) == []
```

```python
@pytest.mark.parametrize("case", (
    "n_not_ready", "n_plus_one_first_decision", "threshold_equality", "k_100",
    "k_150", "k_200", "zero_close", "negative_close", "nonfinite_close",
    "nonfinite_ols", "zero_dispersion_no_epsilon", "append_after_decision", "b0_latch_unchanged",
))
def test_h2_boundary_contract(case: str) -> None:
    assert drive_h2_case(case) == expected_h2_case(case)
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/strategies/test_spy_mean_reversion_h2.py -q`

Expected: FAIL with missing H2 module.

- [ ] **Step 3: Implement causal OLS and H2 signals**

```python
def causal_log_trend(prior_positive_closes: tuple[float, ...], window: int) -> CausalTrend | None:
    if len(prior_positive_closes) < window:
        return None
    y = tuple(math.log(value) for value in prior_positive_closes[-window:])
    x_mean = (window - 1) / 2
    y_mean = math.fsum(y) / window
    denominator = math.fsum((i - x_mean) ** 2 for i in range(window))
    slope = math.fsum((i - x_mean) * (value - y_mean) for i, value in enumerate(y)) / denominator
    intercept = y_mean - slope * x_mean
    residual_std = math.sqrt(math.fsum((value - intercept - slope * i) ** 2 for i, value in enumerate(y)) / window)
    center = intercept + slope * window
    if not math.isfinite(center) or not math.isfinite(residual_std):
        raise ValueError("nonfinite causal trend")
    return CausalTrend(center_log=center, residual_population_std=residual_std)

def on_bar(self, bar: Bar) -> list[Signal]:
    if not self._eligibility.accepts(bar):
        return []
    if not math.isfinite(float(bar.close)) or bar.close <= 0:
        raise ValueError("H2 requires a finite positive close")
    trend = causal_log_trend(tuple(self._prior_closes), self.parameters.window)
    signal: Signal | None = None
    if trend is not None:
        current_log = math.log(float(bar.close))
        if self._active and current_log >= trend.center_log:
            signal = Signal(strategy_id=self.strategy_id, symbol=self.symbol,
                            timestamp=bar.timestamp, action=SignalAction.EXIT_LONG,
                            reason_code="trend_center")
            self._active = False
        elif not self._active and trend.residual_population_std > 0:
            z = (current_log - trend.center_log) / trend.residual_population_std
            if not math.isfinite(z):
                raise ValueError("nonfinite H2 displacement")
            if z <= -float(self.parameters.entry_threshold):
                signal = Signal(strategy_id=self.strategy_id, symbol=self.symbol,
                                timestamp=bar.timestamp, action=SignalAction.ENTER_LONG,
                                reason_code="detrended_displacement")
                self._active = True
    self._prior_closes.append(bar.close)
    return [] if signal is None else [signal]
```

The registered class uses the shown `on_bar` method, initializes `_active=False`, and owns a bounded deque of prior eligible positive closes. It appends only after the decision. Active exit therefore uses the finite trend center even at zero dispersion; inactive entry requires `s > 0` and `z <= -K`.

- [ ] **Step 4: Run GREEN and architecture gates**

Run: `python -m pytest tests/strategies/test_spy_mean_reversion_h2.py tests/strategies/test_mean_reversion.py tests/test_architecture_boundaries.py -q`

Expected: PASS with deterministic outputs under appended future bars.

Run: `python -O -m pytest tests/strategies/test_spy_mean_reversion_h2.py -q`

Expected: identical PASS count.

- [ ] **Step 5: Commit H2**

```bash
git add src/tradebot/strategies/spy_mean_reversion_h2.py src/tradebot/strategies/registry_bootstrap.py tests/strategies/test_spy_mean_reversion_h2.py tests/test_architecture_boundaries.py
git commit -m "feat: add causal detrended spy strategy"
```

### Task 7: Build the exact nested folds and reset contract

**Files:**
- Create: `src/tradebot/backtest/phase9b_protocol.py`
- Create: `tests/backtest/test_phase9b_protocol.py`

**Interfaces:**
- Consumes: `Phase9BPolicy`, candidate registry, and no data capability because these pure date/model functions perform no I/O, hashing, parsing, cache access, or execution.
- Produces: `build_outer_folds(policy: Phase9BPolicy) -> tuple[Phase9BOuterFold, ...]`.
- Produces: `build_inner_folds(outer: Phase9BOuterFold) -> tuple[Phase9BInnerFold, ...]` using `q_j = D + floor(j*T/4)` calendar days.
- Produces: `Phase9BResetContract(starting_equity, flat_positions=True, empty_journal=True, fresh_risk_state=True, signals_disabled_during_warmup=True)`.
- Produces: `warmup_h1_for_score(*, strategy: SpyMeanReversionH1Strategy, training_bars: tuple[Bar, ...], portfolio: SimulatedPortfolio, risk_state: RiskState, journal: SimulatedOrderJournal) -> Phase9BWarmupEvidence`; it replays eligible training-prefix bars chronologically through `observe_warmup_bar`, suppresses all signals/orders, calls `begin_score`, retains the last 20 prior closes, and rejects any nonflat portfolio/nonfresh risk/nonempty journal.
- Produces: `validate_trial_ceiling(registry, folds, costs) -> Phase9BTrialCeiling(inner=855, outer=165, total=1020)`.

- [ ] **Step 1: Write exact-boundary RED tests**

```python
def test_exact_outer_and_inner_boundaries() -> None:
    folds = build_outer_folds(policy())
    assert [(f.fold_id, f.score.start.date(), f.score.end.date()) for f in folds] == [
        ("O1", date(2023, 2, 1), date(2023, 8, 1)),
        ("O2", date(2023, 8, 1), date(2024, 2, 1)),
        ("O3", date(2024, 2, 1), date(2024, 8, 1)),
        ("O4", date(2024, 8, 1), date(2025, 2, 1)),
        ("O5", date(2025, 2, 1), date(2025, 8, 1)),
    ]
    assert [[part.score.start.date() for part in build_inner_folds(f)] for f in folds] == [
        [date(2021, 7, 12), date(2022, 1, 18), date(2022, 7, 26)],
        [date(2021, 8, 26), date(2022, 4, 18), date(2022, 12, 9)],
        [date(2021, 10, 11), date(2022, 7, 19), date(2023, 4, 26)],
        [date(2021, 11, 26), date(2022, 10, 18), date(2023, 9, 9)],
        [date(2022, 1, 11), date(2023, 1, 18), date(2024, 1, 25)],
    ]


def test_trial_ceiling_is_exact_and_candidate_growth_is_refused() -> None:
    assert validate_trial_ceiling(registry(), build_outer_folds(policy()), (1, 2, 3)).total == 1020
    with pytest.raises(ValueError, match="19"):
        validate_trial_ceiling(registry() + (extra_candidate(),), build_outer_folds(policy()), (1, 2, 3))

def test_h1_training_prefix_warmup_is_ready_without_state_or_portfolio_carryover() -> None:
    strategy = h1()
    evidence = warmup_h1_for_score(
        strategy=strategy, training_bars=chronological_training_prefix_bars(),
        portfolio=flat_portfolio(), risk_state=fresh_risk_state(), journal=empty_journal(),
    )
    assert evidence.retained_prior_close_count == 20
    assert evidence.signal_count == 0 and evidence.order_count == 0
    assert strategy.state is H1State.ARMED
    assert strategy.on_bar(first_score_entry_bar()) == [entry_signal(reason_code="entry_band")]
    assert evidence.starting_positions == ()
    assert evidence.starting_journal_count == 0
    assert evidence.risk_state_is_fresh is True
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_phase9b_protocol.py -q`

Expected: FAIL with missing protocol module.

- [ ] **Step 3: Implement exact formulas and reset model**

```python
_OUTER_SCORE_BOUNDS = (
    ("O1", date(2023, 2, 1), date(2023, 8, 1)),
    ("O2", date(2023, 8, 1), date(2024, 2, 1)),
    ("O3", date(2024, 2, 1), date(2024, 8, 1)),
    ("O4", date(2024, 8, 1), date(2025, 2, 1)),
    ("O5", date(2025, 2, 1), date(2025, 8, 1)),
)


def build_outer_folds(policy: Phase9BPolicy) -> tuple[Phase9BOuterFold, ...]:
    start = policy.development.start
    folds = tuple(
        Phase9BOuterFold(
            fold_id=fold_id,
            training=Phase9BInterval(start=start, end=utc(score_start)),
            score=Phase9BInterval(start=utc(score_start), end=utc(score_end)),
        )
        for fold_id, score_start, score_end in _OUTER_SCORE_BOUNDS
    )
    if tuple(f.score.end for f in folds[:-1]) != tuple(f.score.start for f in folds[1:]):
        raise ValueError("outer score intervals must be contiguous and disjoint")
    if folds[-1].score.end != policy.development.end:
        raise ValueError("outer folds must end at the development boundary")
    return folds


def build_inner_folds(outer: Phase9BOuterFold) -> tuple[Phase9BInnerFold, ...]:
    days = (outer.training.end.date() - outer.training.start.date()).days
    q = tuple(outer.training.start + timedelta(days=(index * days) // 4) for index in range(5))
    result = tuple(
        Phase9BInnerFold(
            outer_fold_id=outer.fold_id,
            inner_fold_id=f"I{index}",
            training=Phase9BInterval(start=q[0], end=q[index]),
            score=Phase9BInterval(start=q[index], end=q[index + 1]),
        )
        for index in (1, 2, 3)
    )
    if q[0] != outer.training.start or q[4] != outer.training.end:
        raise ValueError("inner boundaries must cover the exact training prefix")
    return result

def warmup_h1_for_score(
    *, strategy: SpyMeanReversionH1Strategy,
    training_bars: tuple[Bar, ...],
    portfolio: SimulatedPortfolio,
    risk_state: RiskState,
    journal: SimulatedOrderJournal,
) -> Phase9BWarmupEvidence:
    if portfolio.positions or journal.record_count != 0 or not risk_state.is_fresh:
        raise ValueError("warm-up must start flat with fresh risk and empty journal")
    previous: datetime | None = None
    eligible = 0
    for bar in training_bars:
        if previous is not None and bar.timestamp <= previous:
            raise ValueError("warm-up bars must be chronological")
        previous = bar.timestamp
        before = strategy.prior_close_count
        strategy.observe_warmup_bar(bar)
        eligible += int(strategy.prior_close_count != before or strategy.prior_close_count == 20)
    strategy.begin_score()
    return Phase9BWarmupEvidence(
        observed_bar_count=len(training_bars), eligible_bar_count=eligible,
        retained_prior_close_count=strategy.prior_close_count,
        signal_count=0, order_count=0, starting_positions=(),
        starting_journal_count=0, risk_state_is_fresh=True,
    )
```

Use integer UTC date arithmetic only. Do not query an exchange calendar to move boundaries; calendar eligibility applies inside fixed intervals. Reject overlap, gap, ordering drift, non-2021 training start, forbidden/reserved intersection, and any reset contract carrying positions/fills/P&L/state into scoring.

- [ ] **Step 4: Run GREEN and optimized gates**

Run: `python -m pytest tests/backtest/test_phase9b_protocol.py tests/backtest/test_validation_models.py -q`

Expected: PASS with exact dates and 855/165/1020 ceilings.

Run: `python -O -m pytest tests/backtest/test_phase9b_protocol.py -q`

Expected: identical PASS count.

- [ ] **Step 5: Commit protocol construction**

```bash
git add src/tradebot/backtest/phase9b_protocol.py tests/backtest/test_phase9b_protocol.py
git commit -m "feat: seal phase 9b nested protocol"
```

### Task 8: Add entry-to-flat episode accounting beside unchanged FIFO records

**Files:**
- Create: `src/tradebot/backtest/phase9b_episodes.py`
- Create: `tests/backtest/test_phase9b_episodes.py`

**Interfaces:**
- Consumes: exact `BacktestResult`, its `ActivityEvidence`, `ExecutionResult`, and unchanged `RoundTripTrade` records.
- Produces: `build_episode_evidence(*, result: BacktestResult, run_key: Phase9BRunKey, score_start: datetime, score_end: datetime) -> Phase9BEpisodeEvidence`.
- Produces: `episode_profit_factor(episodes: tuple[Phase9BEpisode, ...]) -> Phase9BProfitFactor` tagged `finite`, `positive_infinity`, or `undefined`.
- Produces: `reconcile_episode_fifo(evidence: Phase9BEpisodeEvidence, fifo: tuple[RoundTripTrade, ...]) -> Phase9BFifoReconciliation`.

- [ ] **Step 1: Write lifecycle and conservation RED tests**

```python
def test_partial_entry_and_two_partial_exits_form_one_episode_and_multiple_fifo_records() -> None:
    result = backtest_result(
        fills=[buy("2"), buy("3"), sell("1"), sell("4")],
        fifo=[round_trip("1", entry_fill=0, exit_fill=2), round_trip("1", 0, 3), round_trip("3", 1, 3)],
    )
    evidence = build_episode_evidence(
        result=result, run_key=run_key(), score_start=SCORE_START, score_end=SCORE_END
    )
    assert len(evidence.completed) == 1
    assert evidence.completed[0].entry_quantity == Decimal("5")
    assert evidence.completed[0].exit_quantity == Decimal("5")
    assert evidence.completed[0].fifo_record_ids == tuple(item.trade_id for item in result.round_trip_trades)
    assert evidence.completed[0].net == sum((Decimal(str(item.net_profit)) for item in result.round_trip_trades), Decimal())


@pytest.mark.parametrize("case", ["rejected", "unfilled", "warmup", "entry_before_score", "open_at_end"])
def test_noncompleted_lifecycles_never_inflate_completed_count(case: str) -> None:
    evidence = build_episode_evidence(**episode_case(case))
    assert len(evidence.completed) == 0
    assert len(evidence.censored) == (1 if case in {"entry_before_score", "open_at_end"} else 0)
```

```python
@pytest.mark.parametrize(("case", "expected"), (
    ("protective_exit", "one_completed_episode"),
    ("two_flat_to_positive_cycles", "two_completed_episodes"),
    ("quantity_mismatch", "INVALID_ENGINE_OR_EVIDENCE"),
    ("owner_ambiguity", "INVALID_ENGINE_OR_EVIDENCE"),
    ("costs_once", "exact_cost_conservation"),
    ("zero_net_pf", "undefined"),
    ("positive_without_loss", "positive_infinity"),
    ("episode_fifo_equity_bridge", "balanced"),
))
def test_episode_adversarial_contract(case: str, expected: str) -> None:
    assert reduce_episode_case(case).classification == expected
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_phase9b_episodes.py -q`

Expected: FAIL with missing episode module.

- [ ] **Step 3: Implement deterministic lifecycle reduction**

```python
def episode_profit_factor(episodes: tuple[Phase9BEpisode, ...]) -> Phase9BProfitFactor:
    gains = sum((item.net for item in episodes if item.net > 0), Decimal())
    losses = -sum((item.net for item in episodes if item.net < 0), Decimal())
    if losses == 0 and gains > 0:
        return Phase9BProfitFactor(kind="positive_infinity", value=None)
    if losses == 0:
        return Phase9BProfitFactor(kind="undefined", value=None)
    return Phase9BProfitFactor(kind="finite", value=gains / losses)


def build_episode_evidence(
    *, result: BacktestResult, run_key: Phase9BRunKey,
    score_start: datetime, score_end: datetime,
) -> Phase9BEpisodeEvidence:
    canonical = BacktestResult.model_validate(result.model_dump(mode="python"))
    if canonical.activity is None:
        raise Phase9BEpisodeError("authenticated activity evidence is required")
    fills = authenticated_strategy_fills(canonical.activity, canonical.execution_results)
    state = EpisodeAccumulator.empty(run_key)
    completed: list[Phase9BEpisode] = []
    censored: list[Phase9BCensoredEpisode] = []
    for fill in sorted(fills, key=lambda item: (item.filled_at, item.fill_id)):
        if fill.side is OrderSide.BUY:
            state = state.apply_entry(fill, within=score_start <= fill.filled_at < score_end)
        else:
            state, closed = state.apply_exit(fill, within=score_start <= fill.filled_at < score_end)
            if closed is not None:
                completed.append(closed)
    if state.open_quantity > 0:
        censored.append(state.to_censored(score_end))
    evidence = Phase9BEpisodeEvidence(
        completed=tuple(completed), censored=tuple(censored),
        fifo_records=canonical.round_trip_trades,
    )
    reconcile_episode_fifo(evidence, canonical.round_trip_trades)
    return evidence
```

`EpisodeAccumulator.apply_entry/apply_exit` uses exact scaled quantities, attributes fills only through authenticated route/admission evidence, opens an episode only on zero-to-positive inventory, closes it only on exact positive-to-zero inventory, assigns every commission/cost once, and rejects negative/owner-ambiguous inventory. Never guess a SELL owner, net owners, rename FIFO counts, force close at a boundary, or count a signal episode as a trading episode.

- [ ] **Step 4: Run GREEN and unchanged FIFO regressions**

Run: `python -m pytest tests/backtest/test_phase9b_episodes.py tests/backtest/test_metrics.py tests/backtest/test_models.py tests/backtest/test_a5_observability.py -q`

Expected: PASS; existing FIFO metric tests remain byte/semantic compatible.

Run: `python -O -m pytest tests/backtest/test_phase9b_episodes.py -q`

Expected: identical PASS count.

- [ ] **Step 5: Commit episode accounting**

```bash
git add src/tradebot/backtest/phase9b_episodes.py tests/backtest/test_phase9b_episodes.py
git commit -m "feat: add phase 9b episode accounting"
```

### Task 9: Adapt A-5 and risk observability without ranking on it

**Files:**
- Create: `src/tradebot/backtest/phase9b_observability.py`
- Create: `tests/backtest/test_phase9b_observability.py`

**Interfaces:**
- Consumes: `ActivityEvidence`, `ControlActivationRecord`, Phase 9B episode evidence, fold role, family, candidate, and cost identity.
- Produces: `summarize_phase9b_activity(*, activity: ActivityEvidence, episodes: Phase9BEpisodeEvidence, identity: Phase9BObservationIdentity) -> Phase9BActivitySummary`.
- Produces: `summarize_risk_visibility(*, evaluations: tuple[RiskEvaluationEvent, ...], activations: tuple[ControlActivationRecord, ...]) -> Phase9BRiskVisibility` with every frozen category present even at zero.
- Exposes no score, rank, admissibility, or selection function.

- [ ] **Step 1: Write diagnostic-separation RED tests**

```python
def test_no_signal_rejected_and_unfilled_remain_distinct() -> None:
    assert activity_tuple(summary("no_signal")) == (0, 0, 0, 0, 0, 0)
    assert activity_tuple(summary("rejected")) == (1, 0, 0, 0, 0, 0)
    assert activity_tuple(summary("unfilled")) == (1, 1, 0, 0, 0, 0)
    assert activity_tuple(summary("open_at_end")) == (1, 1, 1, 1, 0, 0)
    assert activity_tuple(summary("completed_episode_multi_fifo")) == (2, 2, 4, 0, 3, 1)


def test_risk_visibility_contains_zero_categories_and_synthetic_activation_fixture() -> None:
    quiet = summarize_risk_visibility(evaluations=(), activations=())
    assert quiet.counts == expected_risk_categories(all_zero=True)
    exercised = summarize_risk_visibility(**every_control_synthetic_fixture())
    assert all(count > 0 for count in exercised.counts.values())
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_phase9b_observability.py -q`

Expected: FAIL with missing observability module.

- [ ] **Step 3: Implement read-only reducers**

```python
def summarize_phase9b_activity(
    *, activity: ActivityEvidence, episodes: Phase9BEpisodeEvidence,
    identity: Phase9BObservationIdentity,
) -> Phase9BActivitySummary:
    canonical = ActivityEvidence.model_validate(activity.model_dump(mode="python"))
    counts = counter_by_kind(canonical.counters)
    return Phase9BActivitySummary(
        identity=identity,
        emitted_signals=counts.get("emitted_signal", 0),
        admitted_entries=counts.get("admitted_entry", 0),
        fill_events=counts.get("fill_event", 0),
        open_positions=canonical.open_positions,
        completed_fifo_round_trips=canonical.completed_round_trips,
        completed_entry_to_flat_episodes=len(episodes.completed),
        censored_entry_to_flat_episodes=len(episodes.censored),
        diagnostics=canonical_diagnostic_reasons(canonical),
    )


def summarize_risk_visibility(
    *, evaluations: tuple[RiskEvaluationEvent, ...],
    activations: tuple[ControlActivationRecord, ...],
) -> Phase9BRiskVisibility:
    evaluation_counts = {code: 0 for code in FROZEN_RISK_EVALUATION_CODES}
    activation_counts = {code: 0 for code in FROZEN_CONTROL_ACTIVATION_CODES}
    for event in canonical_evaluations(evaluations):
        evaluation_counts[event.reason_code] += 1
    for event in canonical_activations(activations):
        activation_counts[event.reason_code] += 1
    return Phase9BRiskVisibility(evaluations=evaluation_counts, activations=activation_counts)
```

Require exact identity dimensions `(strategy,family,candidate,fold,cost,warmup_or_score)`. Preserve threshold/not-ready/rejected/never-filled/partial-fill/expiry/rearm reasons. The module may import models but not optimizer/selection modules, so no activity object can reach ranking by dependency direction.

- [ ] **Step 4: Run GREEN plus A-5 and safety regressions**

Run: `python -m pytest tests/backtest/test_phase9b_observability.py tests/backtest/test_a5_observability.py tests/backtest/test_runner_capital_safety.py -q`

Expected: PASS with historical 1.5/1.8 threshold and score-boundary coverage unchanged.

- [ ] **Step 5: Commit observability adapter**

```bash
git add src/tradebot/backtest/phase9b_observability.py tests/backtest/test_phase9b_observability.py
git commit -m "feat: expose phase 9b research observability"
```

### Task 10: Execute semantic slots through the existing local backtest engine

**Files:**
- Create: `src/tradebot/backtest/phase9b_runner.py`
- Create: `tests/backtest/test_phase9b_runner.py`
- Modify: `tests/test_architecture_boundaries.py`

**Interfaces:**
- Consumes: authenticated capability/context, `Phase9BRunKey`, canonical candidate runtime config, custody-validated input paths, existing `scripts/run_backtest.py`, and `read_verified_backtest_artifacts(run_dir: Path) -> VerifiedBacktestArtifacts`.
- Produces: `Phase9BRunRequest(run_key, config_path, data_paths, runtime_config_dir, score_start, score_end)`.
- Produces: `Phase9BRunner(output_root: Path, *, python_executable: str, repo_root: Path, max_workers: int, executor_factory: Callable[[], Executor] | None = None)`.
- Produces: `Phase9BRunner.run(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, requests: tuple[Phase9BRunRequest, ...]) -> Phase9BRunBatchResult`; authority verification precedes request parsing, cache/output inspection, executor creation, or subprocess construction.
- Produces: `create_immutable_attempt(run_dir, run_key) -> Phase9BAttemptWriter`; it creates one monotonically numbered attempt directory with exclusive creation, records return code and exact stdout/stderr hashes, and exposes `publish_receipt_last(bytes)` as the only success marker after artifact verification.
- Produces: `scrubbed_phase9b_environment() -> dict[str, str]`, built from the literal allowlist `SystemRoot, windir, TEMP, TMP, PATHEXT, COMSPEC, PATH, PYTHONPATH`; missing optional names are omitted and no inherited key outside that set survives.

- [ ] **Step 1: Write runner RED tests**

```python
def test_runner_uses_scrubbed_environment_and_exact_local_cli(tmp_path: Path) -> None:
    captured = capture_subprocess()
    runner = runner_fixture(tmp_path, captured=captured)
    result = runner.run(authority=valid_capability(), authority_context=authority_context(), requests=(request_fixture(),))
    assert result.completed_count == 1
    assert set(captured.env) <= {"SystemRoot", "windir", "TEMP", "TMP", "PATHEXT", "COMSPEC", "PATH", "PYTHONPATH"}
    assert "ALPACA" not in " ".join(captured.env).upper()
    assert "--paper" not in captured.argv and "--live" not in captured.argv


def test_interrupted_attempt_is_preserved_and_never_becomes_successful_cache(tmp_path: Path) -> None:
    runner = runner_fixture(tmp_path, exit_code=137)
    with pytest.raises(Phase9BRunError, match="INCOMPLETE_EXECUTION"):
        runner.run(authority=valid_capability(), authority_context=authority_context(), requests=(request_fixture(),))
    assert immutable_attempts(tmp_path) == ("attempt-0001",)
    assert successful_receipts(tmp_path) == ()


def test_runner_rejects_invalid_authority_before_cache_or_executor(tmp_path: Path) -> None:
    calls = RunnerCallLedger()
    runner = runner_fixture(tmp_path, calls=calls)
    with pytest.raises(Phase9BRunError, match="BLOCKED_AUTHORITY"):
        runner.run(authority=tampered_capability(), authority_context=authority_context(), requests=(request_fixture(),))
    assert (calls.cache_lookups, calls.output_path_checks, calls.executor_creations, calls.subprocesses) == (0, 0, 0, 0)

@pytest.mark.parametrize("capability_case", AUTHORITY_FAILURE_CASES)
def test_runner_denies_every_authority_failure_before_its_own_operations(
    capability_case: str, tmp_path: Path,
) -> None:
    spies = RunnerBoundarySpies()
    runner = runner_fixture(tmp_path, calls=spies)
    with pytest.raises(Phase9BRunError, match="BLOCKED_AUTHORITY"):
        runner.run(
            authority=authority_fixture(tmp_path, capability_case)[0],
            authority_context=valid_context(tmp_path), requests=(request_fixture(),),
        )
    assert spies.calls == {"stat": 0, "cache": 0, "open": 0, "executor": 0, "subprocess": 0}

def test_runner_valid_authority_positive_control_reaches_exact_cache_first(tmp_path: Path) -> None:
    spies = RunnerBoundarySpies()
    runner_fixture(tmp_path, calls=spies).run(
        authority=valid_capability(tmp_path), authority_context=valid_context(tmp_path),
        requests=(request_fixture(),),
    )
    assert spies.first_call == "cache"
```

```python
@pytest.mark.parametrize("case", (
    "retry_same_semantic_new_attempt", "successful_slot_no_rerun", "changed_bytes_rejected",
    "capital_ineligibility_preserved", "worker_count_deterministic",
    "no_inherited_cache_discovery", "receipt_published_last",
))
def test_runner_deterministic_attempt_contract(case: str, tmp_path: Path) -> None:
    assert run_runner_case(case, tmp_path) == expected_runner_case(case)
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_phase9b_runner.py -q`

Expected: FAIL with missing runner module.

- [ ] **Step 3: Implement the orchestration-only runner**

```python
class Phase9BRunner:
    def run(
        self, *, authority: Phase9BDevelopmentDataCapability,
        authority_context: Phase9BAuthorityContext,
        requests: tuple[Phase9BRunRequest, ...],
    ) -> Phase9BRunBatchResult:
        require_development_data_authority(authority, authority_context, Phase9BOperation.RUN)
        canonical = tuple(sorted(
            (Phase9BRunRequest.model_validate(item.model_dump(mode="python")) for item in requests),
            key=lambda item: item.run_key.digest,
        ))
        if len({item.run_key.digest for item in canonical}) != len(canonical):
            raise Phase9BRunError("duplicate semantic run request")
        completed: list[Phase9BRunReceipt] = []
        for request in canonical:
            cached = lookup_phase9b_cache(
                authority=authority, authority_context=authority_context,
                cache_root=self.output_root, expected=request.run_key,
            )
            if cached is not None:
                completed.append(cached)
                continue
            run_dir = self.output_root / request.run_key.digest
            attempt = create_immutable_attempt(run_dir, request.run_key)
            argv = (
                self.python_executable, "scripts/run_backtest.py", "--config", str(request.config_path),
                "--data", *(str(path) for path in request.data_paths), "--output", str(attempt.output_dir),
                "--runtime-config-dir", str(request.runtime_config_dir),
                "--score-start", request.score_start.isoformat().replace("+00:00", "Z"),
                "--score-end", request.score_end.isoformat().replace("+00:00", "Z"),
            )
            result = subprocess.run(
                argv, cwd=self.repo_root, env=scrubbed_phase9b_environment(),
                capture_output=True, check=False,
            )
            attempt.record_process(result.returncode, result.stdout, result.stderr)
            if result.returncode != 0:
                raise Phase9BRunError("INCOMPLETE_EXECUTION")
            artifacts = read_verified_backtest_artifacts(attempt.output_dir)
            receipt = Phase9BRunReceipt.from_verified_artifacts(request.run_key, artifacts)
            attempt.publish_receipt_last(canonical_phase9b_json(receipt))
            completed.append(receipt)
        return Phase9BRunBatchResult(receipts=tuple(completed))
```

The runner invokes the existing CLI; it does not implement bars, risk, orders, fills, sizing, or portfolio state. It verifies each artifact set through the existing artifact reader, then writes the Phase 9B receipt last.

- [ ] **Step 4: Run GREEN and neighboring runner gates**

Run: `python -m pytest tests/backtest/test_phase9b_runner.py tests/backtest/test_validation_runner.py tests/backtest/test_artifacts.py tests/test_architecture_boundaries.py -q`

Expected: PASS with existing validation runner behavior unchanged.

Run: `python -O -m pytest tests/backtest/test_phase9b_runner.py -q`

Expected: identical PASS count.

- [ ] **Step 5: Commit the runner**

```bash
git add src/tradebot/backtest/phase9b_runner.py tests/backtest/test_phase9b_runner.py tests/test_architecture_boundaries.py
git commit -m "feat: run phase 9b semantic slots locally"
```

### Task 11: Select inner candidates with deterministic ranking and no leakage

**Files:**
- Create: `src/tradebot/backtest/phase9b_selection.py`
- Create: `tests/backtest/test_phase9b_inner_selection.py`

**Interfaces:**
- Consumes: registered candidates, exact neighbors, three inner-fold metric sets at 1x/2x, and integrity flags.
- Produces: `assess_inner_candidate(*, candidate: Phase9BCandidate, folds: tuple[Phase9BFoldMetrics, ...], neighbor_folds: Mapping[str, tuple[Phase9BFoldMetrics, ...]]) -> Phase9BInnerAssessment`.
- Produces: `select_inner_candidate(*, family: Literal[H1,H2], assessments: tuple[Phase9BInnerAssessment, ...]) -> Phase9BSelection`.
- Selection key is exactly `(minimum_2x_pf descending, minimum_2x_episode_return_fraction descending, maximum_2x_drawdown ascending, candidate_id ascending)`.

- [ ] **Step 1: Write admissibility, tie, and leakage RED tests**

```python
def test_inner_ranking_uses_exact_order_and_lexical_final_tie() -> None:
    assessments = (
        admissible("H1-L008-R1", min_pf="1.3", min_return="0.01", max_dd="4"),
        admissible("H1-L016-R1", min_pf="1.3", min_return="0.01", max_dd="4"),
    )
    assert select_inner_candidate(family=Phase9BFamily.H1, assessments=assessments).candidate_id == "H1-L008-R1"


def test_outer_results_and_activity_counters_cannot_enter_inner_ranking() -> None:
    assert tuple(inspect.signature(select_inner_candidate).parameters) == ("family", "assessments")
    with pytest.raises(ValidationError):
        Phase9BInnerAssessment.model_validate(inner_payload() | {"outer_return": "999", "emitted_signals": 999})


def test_no_inner_admissible_candidate_rejects_family_without_b0_substitution() -> None:
    with pytest.raises(Phase9BSelectionError, match="REJECT_INNER_SELECTION"):
        select_inner_candidate(family=Phase9BFamily.H2, assessments=all_inadmissible_h2())
```

```python
@pytest.mark.parametrize(("case", "admissible"), (
    ("all_three_folds_both_costs", True), ("missing_inner_fold", False),
    ("zero_episodes", False), ("nonpositive_episode_net", False),
    ("nonpositive_equity", False), ("pf_equal_1_2", True),
    ("drawdown_equal_10", False), ("all_neighbors_positive", True),
    ("missing_neighbor", False), ("changed_3x", True),
    ("extra_episode_count", True), ("other_family_metrics", False),
))
def test_inner_admissibility_contract(case: str, admissible: bool) -> None:
    assert assess_inner_case(case).admissible is admissible
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_phase9b_inner_selection.py -q`

Expected: FAIL with missing selection module.

- [ ] **Step 3: Implement pure inner assessment and ranking**

```python
def _selection_key(item: Phase9BInnerAssessment) -> tuple[Decimal, Decimal, Decimal, str]:
    return (-item.minimum_2x_profit_factor.order_value, -item.minimum_2x_return_fraction, item.maximum_2x_drawdown_pct, item.candidate.candidate_id)
```

Reject undefined PF, nonfinite metrics, integrity failures, or any absent fold/cost/neighbor. Do not accept `Phase9BActivitySummary` or outer metrics in this module's ranking interfaces.

- [ ] **Step 4: Run GREEN and optimizer neighbors**

Run: `python -m pytest tests/backtest/test_phase9b_inner_selection.py tests/backtest/test_optimizer.py -q`

Expected: PASS with deterministic ties and unchanged Phase 9 optimizer behavior.

Run: `python -O -m pytest tests/backtest/test_phase9b_inner_selection.py -q`

Expected: identical PASS count.

- [ ] **Step 5: Commit inner selection**

```bash
git add src/tradebot/backtest/phase9b_selection.py tests/backtest/test_phase9b_inner_selection.py
git commit -m "feat: select phase 9b candidates causally"
```

### Task 12: Classify outer evidence, thresholds, neighbors, and stop/park outcomes

**Files:**
- Modify: `src/tradebot/backtest/phase9b_selection.py`
- Create: `tests/backtest/test_phase9b_acceptance.py`

**Interfaces:**
- Produces: `classify_phase9b_family(*, family: Literal[H1,H2], selected_by_fold: tuple[Phase9BSelection, ...], selected_metrics: tuple[Phase9BFoldMetrics, ...], neighbor_metrics: Mapping[str, tuple[Phase9BFoldMetrics, ...]], risk_visibility: tuple[Phase9BRiskVisibility, ...], integrity_failures: tuple[Phase9BFailure, ...]) -> Phase9BDisposition`.
- Produces: `classify_phase9b_program(h1: Phase9BDisposition, h2: Phase9BDisposition) -> Phase9BProgramDisposition`.
- Produces: `meets_episode_floors(*, cost_multiplier: Literal[1,2], fold_episode_counts: tuple[int,int,int,int,int], total_episode_count: int) -> bool`; callers invoke it independently for cost `1` and cost `2`, never on pooled counts.
- Primary classification priority is the exact 1-14 table in spec section 9; retain all reason codes sorted by `(code,fold,cost,candidate)`.

- [ ] **Step 1: Write exact-threshold RED tests**

```python
@pytest.mark.parametrize("cost_multiplier", (1, 2))
@pytest.mark.parametrize(("fold_counts", "total_count", "expected"), (
    ((20, 20, 20, 20, 20), 99, False),
    ((19, 20, 20, 20, 21), 100, False),
    ((20, 20, 20, 20, 20), 100, True),
))
def test_episode_floor_boundaries_are_exact_and_cost_local(
    cost_multiplier: int,
    fold_counts: tuple[int, int, int, int, int],
    total_count: int,
    expected: bool,
) -> None:
    assert meets_episode_floors(
        cost_multiplier=cost_multiplier,
        fold_episode_counts=fold_counts,
        total_episode_count=total_count,
    ) is expected


@pytest.mark.parametrize(
    "pf,drawdown,net,expected",
    [("1.2", "9.999", "0.01", "DEVELOPMENT_SUPPORTED_PENDING_REVIEW"), ("1.19999999", "9", "1", "REJECT_ECONOMICS"), ("1.3", "10", "1", "REJECT_DRAWDOWN"), ("1.3", "9", "0", "REJECT_ECONOMICS")],
)
def test_pf_drawdown_and_net_boundaries(pf: str, drawdown: str, net: str, expected: str) -> None:
    assert classify_fixture(pf=pf, drawdown=drawdown, net=net).classification == expected


def test_costs_families_and_neighbors_never_pool() -> None:
    evidence = passing_1x_but_short_2x_with_profitable_other_family()
    assert classify_phase9b_family(**evidence).classification == "REJECT_SAMPLE_SIZE"
```

```python
@pytest.mark.parametrize(("case", "classification"), (
    ("positive_infinity_pf", "DEVELOPMENT_SUPPORTED_PENDING_REVIEW"),
    ("undefined_pf", "REJECT_ECONOMICS"), ("fold_failure", "REJECT_ECONOMICS"),
    ("summary_failure", "REJECT_ECONOMICS"), ("chain_drawdown_10", "REJECT_DRAWDOWN"),
    ("neighbor_zero_episodes", "REJECT_NEIGHBOR_STABILITY"),
    ("neighbor_missing", "REJECT_NEIGHBOR_STABILITY"),
    ("neighbor_negative", "REJECT_NEIGHBOR_STABILITY"),
    ("zero_visible_controls", "DEVELOPMENT_SUPPORTED_PENDING_REVIEW"),
    ("synthetic_safety_failure", "INVALID_ENGINE_OR_EVIDENCE"),
    ("contamination", "INVALID_CONTAMINATION"),
    ("interrupted", "INCOMPLETE_EXECUTION"),
    ("both_families_fail", "SPY_PARKED_BOUNDED_HYPOTHESES_FAILED"),
))
def test_outer_classification_contract(case: str, classification: str) -> None:
    assert classify_outer_case(case).primary_classification == classification
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_phase9b_acceptance.py -q`

Expected: FAIL because outer classifiers are absent.

- [ ] **Step 3: Implement exact classifications and program disposition**

```python
def classify_phase9b_program(h1: Phase9BDisposition, h2: Phase9BDisposition) -> Phase9BProgramDisposition:
    if h1.is_valid_economic_rejection and h2.is_valid_economic_rejection:
        return Phase9BProgramDisposition(code="SPY_PARKED_BOUNDED_HYPOTHESES_FAILED", gate_a_eligible=False, execution_authorized=False)
    return Phase9BProgramDisposition.from_separate_family_findings(h1, h2, gate_a_eligible=False, execution_authorized=False)
```

Never name a final production tuple, combine H1/H2, use outer profit to choose a family, or set Gate A/trading booleans true.

- [ ] **Step 4: Run GREEN and optimized gates**

Run: `python -m pytest tests/backtest/test_phase9b_acceptance.py tests/backtest/test_phase9b_inner_selection.py tests/backtest/test_validation_report.py -q`

Expected: PASS with all boundary values and classification priorities.

Run: `python -O -m pytest tests/backtest/test_phase9b_acceptance.py -q`

Expected: identical PASS count.

- [ ] **Step 5: Commit acceptance classifier**

```bash
git add src/tradebot/backtest/phase9b_selection.py tests/backtest/test_phase9b_acceptance.py
git commit -m "feat: classify phase 9b development evidence"
```

### Task 13: Orchestrate registry, inner seal, outer quarantine, and family independence

**Files:**
- Create: `src/tradebot/backtest/phase9b_coordinator.py`
- Create: `tests/backtest/test_phase9b_coordinator.py`

**Interfaces:**
- Consumes: Tasks 1-12 through an authenticated capability/context, injected `Phase9BRunner`, reducers, and report-free pure selectors.
- Produces: `prepare_phase9b_protocol(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, policy: Phase9BPolicy) -> Phase9BPreparedProtocol`.
- Produces: `run_phase9b_inner(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, prepared: Phase9BPreparedProtocol, dataset: Phase9BParsedDataset, runner: Phase9BRunner) -> Phase9BInnerSeal`.
- Produces: `run_phase9b_outer(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, prepared: Phase9BPreparedProtocol, inner_seal: Phase9BInnerSeal, dataset: Phase9BParsedDataset, runner: Phase9BRunner) -> Phase9BOuterEvidence`.
- Produces: `finalize_phase9b(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, prepared: Phase9BPreparedProtocol, inner_seal: Phase9BInnerSeal, outer_evidence: Phase9BOuterEvidence) -> Phase9BResearchResult`.
- Produces: `build_outer_requests_from_seal(prepared, inner_seal, dataset) -> tuple[Phase9BRunRequest, ...]`, containing B0 plus each selected H1/H2 candidate and every exact immediate neighbor for all five outer folds and costs 1/2/3, with no selector or mutable registry input.
- Produces: `reduce_outer_batch(batch, inner_seal) -> Phase9BOuterEvidence`, which requires one exact receipt per sealed request, keeps costs/families/folds separate, and exposes no result to candidate selection.

- [ ] **Step 1: Write sequencing RED tests**

```python
def test_outer_reader_is_never_called_until_all_ten_family_fold_selections_are_sealed() -> None:
    runner = RecordingRunner()
    partial = inner_seal_fixture(selection_count=9)
    with pytest.raises(Phase9BCoordinatorError, match="all selections"):
        run_phase9b_outer(authority=valid_capability(), authority_context=authority_context(), prepared=prepared_fixture(), inner_seal=partial, dataset=dataset_fixture(), runner=runner)
    assert runner.requests == ()


@pytest.mark.parametrize("entry", ("prepare", "inner", "outer", "finalize"))
@pytest.mark.parametrize("capability_case", AUTHORITY_FAILURE_CASES)
def test_every_coordinator_entry_rejects_each_authority_failure_before_own_downstream_calls(
    entry: str, capability_case: str,
) -> None:
    spies = CoordinatorBoundarySpies()
    with pytest.raises(Phase9BCoordinatorError, match="BLOCKED_AUTHORITY"):
        invoke_coordinator_entry(entry, authority=authority_case(capability_case), spies=spies)
    assert spies.calls == {"model_parse": 0, "hash": 0, "cache": 0, "runner": 0, "report": 0}

@pytest.mark.parametrize("entry", ("prepare", "inner", "outer", "finalize"))
def test_every_coordinator_entry_valid_authority_positive_control(entry: str) -> None:
    spies = CoordinatorBoundarySpies()
    invoke_coordinator_entry(entry, authority=valid_capability(), spies=spies)
    assert spies.first_call == expected_coordinator_first_call(entry)


def test_warmup_resets_every_candidate_cost_fold_and_suppresses_orders() -> None:
    result = run_synthetic_protocol()
    assert all(run.starting_positions == () and run.starting_journal_count == 0 for run in result.runs)
    assert all(run.warmup_signal_count == 0 and run.warmup_order_count == 0 for run in result.runs)
    assert all(run.score_initial_signal_state in {"B0_INACTIVE", "H1_ARMED", "H2_INACTIVE"} for run in result.runs)
    h1_runs = tuple(run for run in result.runs if run.family == "H1")
    assert all(run.retained_prior_close_count == 20 for run in h1_runs)
    assert all(run.first_score_indicator_ready for run in h1_runs)
    assert all(run.warmup_episode_count == 0 for run in h1_runs)
    assert all(run.starting_risk_state_is_fresh for run in h1_runs)


def test_h1_failure_does_not_change_h2_registry_or_selection() -> None:
    baseline = run_synthetic_protocol(h1_mode="pass", h2_mode="pass")
    changed = run_synthetic_protocol(h1_mode="reject", h2_mode="pass")
    assert changed.h2.inner_seal == baseline.h2.inner_seal
```

```python
@pytest.mark.parametrize("case", (
    "b0_cannot_rescue", "selections_sealed_before_outer", "neighbors_sealed_before_outer",
    "registry_19_before_data_open", "trial_ceiling_1020", "successful_slot_no_rerun",
    "three_x_not_in_selection",
))
def test_coordinator_protocol_invariant(case: str) -> None:
    proof = run_coordinator_case(case)
    assert proof == expected_coordinator_proof(case)
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_phase9b_coordinator.py -q`

Expected: FAIL with missing coordinator module.

- [ ] **Step 3: Implement explicit coordinator phases**

```python
def run_phase9b_outer(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    prepared: Phase9BPreparedProtocol,
    inner_seal: Phase9BInnerSeal,
    dataset: Phase9BParsedDataset,
    runner: Phase9BRunner,
) -> Phase9BOuterEvidence:
    require_development_data_authority(authority, authority_context, Phase9BOperation.RUN_OUTER)
    canonical_seal = Phase9BInnerSeal.model_validate(inner_seal.model_dump(mode="python"))
    if canonical_seal.selection_count != 10 or not canonical_seal.is_fully_hash_bound:
        raise Phase9BCoordinatorError("all selections must be sealed before outer execution")
    requests = build_outer_requests_from_seal(prepared, canonical_seal, dataset)
    batch = runner.run(authority=authority, authority_context=authority_context, requests=requests)
    return reduce_outer_batch(batch, canonical_seal)
```

`prepare_phase9b_protocol`, `run_phase9b_inner`, and `finalize_phase9b` start with the same authority verifier for their exact operation before model parsing or delegation. No method combines preparation, input opening, selection, outer disclosure, or report publication into one opaque call.

- [ ] **Step 4: Run GREEN with synthetic end-to-end proof**

Run: `python -m pytest tests/backtest/test_phase9b_coordinator.py tests/backtest/test_phase9b_runner.py tests/backtest/test_phase9b_acceptance.py -q`

Expected: PASS using synthetic local bars only; no raw development data.

Run: `python -O -m pytest tests/backtest/test_phase9b_coordinator.py -q`

Expected: identical PASS count.

- [ ] **Step 5: Commit coordinator**

```bash
git add src/tradebot/backtest/phase9b_coordinator.py tests/backtest/test_phase9b_coordinator.py
git commit -m "feat: coordinate sealed phase 9b research"
```

### Task 14: Publish the fixed deterministic evidence set

**Files:**
- Create: `src/tradebot/backtest/phase9b_report.py`
- Create: `tests/backtest/test_phase9b_report.py`
- Modify: `.gitignore`

**Interfaces:**
- Produces: `write_phase9b_reports(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, output_root: Path, bundle: Phase9BReportBundle) -> tuple[Path, ...]`; authority verification precedes output-root inspection or creation.
- Produces: `build_exact_report_payloads(bundle: Phase9BReportBundle) -> Mapping[str, bytes]`, which constructs the 16 named canonical objects only from the typed bundle and returns UTF-8 canonical bytes keyed by the literal filenames below.
- Produces: `independently_review_phase9b_evidence(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, implementation_candidate: str, authority_sha256: str, evidence_paths: tuple[Path, ...], checks: tuple[str, ...], read_bytes: Callable[[Path], bytes]) -> Phase9BDevelopmentEvidenceReview`; it authenticates `REVIEW_EVIDENCE` before any evidence read/hash/parse, accepts exactly the 16 literal paths, recomputes the named checks, and records exact rerun commands/results without writing candidate evidence.
- Produces before candidate `I`: `verify_implementation_review(*, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext, review_path: Path, gate_path: Path, expected_candidate: str, expected_blob_manifest: tuple[Phase9BFileBinding, ...], read_bytes: Callable[[Path], bytes]) -> Phase9BImplementationReview`; `verify_development_review(*, authority, authority_context, review_path: Path, evidence_paths: tuple[Path, ...], expected_candidate: str, expected_authority_sha256: str, read_bytes: Callable[[Path], bytes]) -> Phase9BDevelopmentEvidenceReview`; `verify_cowork_audit(*, authority, authority_context, audit_path: Path, expected_candidate: str, expected_seal_sha256: str, read_bytes: Callable[[Path], bytes]) -> Phase9BCoworkAudit`; and `verify_post_audit_state(*, authority, authority_context, state_path: Path, audit_path: Path, expected_candidate: str, read_bytes: Callable[[Path], bytes]) -> None`. The implementation-review verifier authenticates `REVIEW_IMPLEMENTATION` against the custody-preparation authority encoded in the typed capability; the other three authenticate `REVIEW_EVIDENCE` against the development-execution authority encoded in the same capability type. Every authentication precedes its own reads and verification covers canonical bytes, recursive duplicate rejection, hashes, exact candidate/evidence bindings, permitted verdicts, and all withheld authorization booleans.
- Produces frozen `PytestSummary(passed: int, failed: int, skipped: int, xfailed: int, xpassed: int, errors: int)` and `parse_pytest_summary(stdout: bytes, stderr: bytes) -> PytestSummary`, which accepts exactly one terminal pytest summary, fills omitted categories with zero, and rejects an unparseable or contradictory summary.
- Produces `Phase9BGateCommand(name: str, argv: tuple[str, ...], is_pytest: bool)`, `build_phase9b_gate_commands(python_executable: str, allowed_paths: tuple[str, ...]) -> tuple[Phase9BGateCommand, ...]`, and `capture_gate_command(command: Phase9BGateCommand, cwd: Path) -> CapturedGateResult`. The builder owns the exact focused, optimized, capital-neighbor, full-suite, Ruff, Black, and diff-check argv from Task 20; the capture stores argv, exit code, stdout/stderr hashes and lengths, plus typed `PytestSummary` for pytest or explicit null for non-pytest.
- Produces before candidate `I`: frozen `Phase9BGateBoundaryState(head: bytes, tree: bytes, tracked_status: bytes, index_diff: bytes, worktree_diff: bytes)`, `require_accepted_gate_result(result: CapturedGateResult, expected: PytestSummary | None) -> None`, and `require_gate_boundary_unchanged(before: Phase9BGateBoundaryState, after: Phase9BGateBoundaryState) -> None`; the first verifier rejects nonzero exit, missing/unexpected counts, any failed/errors/xpassed, or passed/skipped/xfailed drift from the committed baseline, and the second rejects HEAD, tree, tracked-status, index-diff, or worktree-diff drift.
- Produces exactly these tracked files under `reports/phase9b/development-v1/`: `authority.json`, `protocol.json`, `dataset-manifest.json`, `candidate-registry.json`, `trial-ledger-index.json`, `folds.json`, `inner-selections.json`, `environment-closure.json`, `code-config-closure.json`, `run-index.json`, `episode-fifo-reconciliation.json`, `activity-risk-visibility.json`, `metrics-neighbors.json`, `classifications.json`, `integrity-reproduction.json`, and `summary.json`.
- Local per-run artifacts remain under the custody-sealed output root `data/phase9b-spy-redesign-v1/runs/{semantic_run_digest}/`; `run-index.json` enumerates every concrete path/hash/byte count before execution. No raw bars are copied into reports.

- [ ] **Step 1: Write fixed-set and strict-JSON RED tests**

```python
EXPECTED_REPORTS = {
    "authority.json", "protocol.json", "dataset-manifest.json", "candidate-registry.json",
    "trial-ledger-index.json", "folds.json", "inner-selections.json", "environment-closure.json",
    "code-config-closure.json", "run-index.json", "episode-fifo-reconciliation.json",
    "activity-risk-visibility.json", "metrics-neighbors.json", "classifications.json",
    "integrity-reproduction.json", "summary.json",
}
DEVELOPMENT_EVIDENCE_PATHS = tuple(
    Path("reports/phase9b/development-v1") / name for name in (
        "authority.json", "protocol.json", "dataset-manifest.json", "candidate-registry.json",
        "trial-ledger-index.json", "folds.json", "inner-selections.json", "environment-closure.json",
        "code-config-closure.json", "run-index.json", "episode-fifo-reconciliation.json",
        "activity-risk-visibility.json", "metrics-neighbors.json", "classifications.json",
        "integrity-reproduction.json", "summary.json",
    )
)
PHASE9B_EVIDENCE_CHECKS = (
    "run_hashes", "candidate_registry", "trial_ceiling", "selection_quarantine",
    "episode_fifo_conservation", "cost_separation", "thresholds", "neighbors",
    "risk_visibility", "a5_nonranking", "classification_priority", "cw_a5_f1",
)


def test_writer_emits_exact_canonical_set_and_manifest_bindings(tmp_path: Path) -> None:
    paths = write_phase9b_reports(authority=valid_capability(), authority_context=authority_context(), output_root=tmp_path, bundle=report_bundle())
    assert {path.name for path in paths} == EXPECTED_REPORTS
    assert all(path.read_bytes().endswith(b"\n") for path in paths)
    assert verify_report_cross_bindings(paths).ok


def test_writer_rejects_duplicate_keys_nonfinite_values_and_existing_different_bytes(tmp_path: Path) -> None:
    with pytest.raises(Phase9BReportError):
        write_phase9b_reports(authority=valid_capability(), authority_context=authority_context(), output_root=tmp_path, bundle=malformed_bundle("duplicate_key"))
    with pytest.raises(Phase9BReportError):
        write_phase9b_reports(authority=valid_capability(), authority_context=authority_context(), output_root=tmp_path, bundle=malformed_bundle("nan"))
    write_phase9b_reports(authority=valid_capability(), authority_context=authority_context(), output_root=tmp_path, bundle=report_bundle())
    with pytest.raises(Phase9BReportError, match="overwrite"):
        write_phase9b_reports(authority=valid_capability(), authority_context=authority_context(), output_root=tmp_path, bundle=changed_report_bundle())


def test_report_writer_rejects_authority_before_output_inspection(tmp_path: Path) -> None:
    guarded = GuardedPath(tmp_path)
    with pytest.raises(Phase9BReportError, match="BLOCKED_AUTHORITY"):
        write_phase9b_reports(authority=tampered_capability(), authority_context=authority_context(), output_root=guarded, bundle=report_bundle())
    assert guarded.operations == ()

@pytest.mark.parametrize("capability_case", AUTHORITY_FAILURE_CASES)
def test_reporter_denies_every_authority_failure_before_its_own_operations(
    capability_case: str, tmp_path: Path,
) -> None:
    spies = ReporterBoundarySpies()
    with pytest.raises(Phase9BReportError, match="BLOCKED_AUTHORITY"):
        write_phase9b_reports(
            authority=authority_case(capability_case), authority_context=valid_context(tmp_path),
            output_root=spies.guarded_path(tmp_path), bundle=spies.guarded_bundle(),
        )
    assert spies.calls == {"stat": 0, "parse": 0, "stage": 0, "open": 0, "hash": 0, "publish": 0}

def test_reporter_valid_authority_positive_control_reaches_bundle_validation(tmp_path: Path) -> None:
    spies = ReporterBoundarySpies()
    write_phase9b_reports(
        authority=valid_capability(tmp_path), authority_context=valid_context(tmp_path),
        output_root=spies.guarded_path(tmp_path), bundle=report_bundle(),
    )
    assert spies.first_call == "bundle_validation"

@pytest.mark.parametrize("entry", (
    "independent_review", "verify_development_review", "verify_cowork_audit",
    "verify_post_audit_state",
))
@pytest.mark.parametrize("capability_case", AUTHORITY_FAILURE_CASES)
def test_every_evidence_review_entry_denies_before_its_own_operations(
    entry: str, capability_case: str, tmp_path: Path,
) -> None:
    spies = EvidenceReviewSpies()
    with pytest.raises(Phase9BReportError, match="BLOCKED_AUTHORITY"):
        invoke_evidence_review_entry(
            entry, authority=authority_case(capability_case),
            authority_context=valid_context(tmp_path), read_bytes=spies.open,
            hash_bytes=spies.hash, parse_bytes=spies.parse,
        )
    assert spies.calls == {"open": 0, "stat": 0, "hash": 0, "parse": 0, "review": 0}

@pytest.mark.parametrize("entry", (
    "independent_review", "verify_development_review", "verify_cowork_audit",
    "verify_post_audit_state",
))
def test_every_evidence_review_entry_valid_authority_positive_control(
    entry: str, tmp_path: Path,
) -> None:
    spies = EvidenceReviewSpies.with_valid_fixtures(tmp_path)
    invoke_evidence_review_entry(
        entry, authority=valid_capability(tmp_path),
        authority_context=valid_context(tmp_path), read_bytes=spies.open,
        hash_bytes=spies.hash, parse_bytes=spies.parse,
    )
    assert spies.first_call == "open"

@pytest.mark.parametrize("capability_case", AUTHORITY_FAILURE_CASES)
def test_implementation_review_verifier_denies_before_its_own_operations(
    capability_case: str, tmp_path: Path,
) -> None:
    spies = ImplementationReviewSpies()
    with pytest.raises(Phase9BReportError, match="BLOCKED_AUTHORITY"):
        verify_implementation_review(
            authority=custody_authority_case(capability_case),
            authority_context=valid_custody_context(tmp_path),
            review_path=spies.review_path, gate_path=spies.gate_path,
            expected_candidate=COMMIT_40_HEX,
            expected_blob_manifest=(), read_bytes=spies.open,
        )
    assert spies.calls == {"open": 0, "stat": 0, "hash": 0, "parse": 0, "review": 0}

def test_implementation_review_verifier_valid_authority_positive_control(tmp_path: Path) -> None:
    spies = ImplementationReviewSpies.with_valid_fixtures(tmp_path)
    result = verify_implementation_review(
        authority=valid_custody_capability(tmp_path),
        authority_context=valid_custody_context(tmp_path),
        review_path=spies.review_path, gate_path=spies.gate_path,
        expected_candidate=spies.candidate,
        expected_blob_manifest=spies.blob_manifest, read_bytes=spies.open,
    )
    assert spies.first_call == "open"
    assert result.verdict == "APPROVE"

@pytest.mark.parametrize("case", (
    "duplicate_key", "noncanonical_bytes", "wrong_review_evidence_hash",
    "wrong_review_candidate", "wrong_review_authority", "blocking_review_finding",
    "wrong_cowork_candidate", "wrong_cowork_seal", "unknown_cowork_verdict",
    "cowork_future_holdout_true", "cowork_gate_a_true", "cowork_paper_true",
    "cowork_live_true", "cowork_strategy_enablement_true",
    "post_state_candidate_mismatch", "post_state_gate_a_true", "post_state_paper_true",
    "post_state_live_true", "post_state_future_holdout_true",
    "post_state_phase10_true", "post_state_strategy_enablement_true",
))
def test_review_verifiers_reject_malformed_or_misbound_artifacts(case: str, tmp_path: Path) -> None:
    with pytest.raises(Phase9BReportError):
        run_review_verifier_case(case, tmp_path, authority=valid_capability(tmp_path))

@pytest.mark.parametrize(("line", "expected"), (
    (b"12 passed in 1.00s\n", PytestSummary(passed=12, failed=0, skipped=0, xfailed=0, xpassed=0, errors=0)),
    (b"10 passed, 2 skipped, 1 xfailed in 1.00s\n", PytestSummary(passed=10, failed=0, skipped=2, xfailed=1, xpassed=0, errors=0)),
    (b"8 passed, 1 failed, 2 errors in 1.00s\n", PytestSummary(passed=8, failed=1, skipped=0, xfailed=0, xpassed=0, errors=2)),
))
def test_parse_pytest_summary_has_exact_typed_counts(line: bytes, expected: PytestSummary) -> None:
    assert parse_pytest_summary(line, b"") == expected

def test_parse_pytest_summary_rejects_missing_or_multiple_terminal_summaries() -> None:
    with pytest.raises(Phase9BReportError):
        parse_pytest_summary(b"collection started\n", b"")
    with pytest.raises(Phase9BReportError):
        parse_pytest_summary(b"1 passed in 1s\n2 passed in 2s\n", b"")

@pytest.mark.parametrize("case", (
    "missing_counts", "ambiguous_counts", "nonzero_failed", "nonzero_errors",
    "nonzero_xpassed", "passed_drift", "skipped_drift", "xfailed_drift",
))
def test_gate_result_acceptance_is_typed_and_fail_closed(case: str) -> None:
    result, baseline = gate_result_case(case)
    with pytest.raises(Phase9BGateEvidenceError):
        require_accepted_gate_result(result, baseline)

@pytest.mark.parametrize("field", (
    "head", "tree", "tracked_status", "index_diff", "worktree_diff",
))
def test_audit_boundary_rejects_head_tree_index_and_worktree_drift(field: str) -> None:
    before, after = gate_boundary_case(field)
    with pytest.raises(Phase9BGateEvidenceError, match=field):
        require_gate_boundary_unchanged(before, after)
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_phase9b_report.py -q`

Expected: FAIL with missing report module.

- [ ] **Step 3: Implement stage-verify-publish reporting**

```python
def write_phase9b_reports(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    output_root: Path,
    bundle: Phase9BReportBundle,
) -> tuple[Path, ...]:
    require_development_data_authority(authority, authority_context, Phase9BOperation.REPORT)
    canonical = Phase9BReportBundle.model_validate(bundle.model_dump(mode="python"))
    payloads = build_exact_report_payloads(canonical)
    if set(payloads) != EXPECTED_REPORT_NAMES:
        raise Phase9BReportError("report set is not exact")
    stage = require_absent_plain_sibling_stage(output_root)
    written = tuple(write_and_fsync(stage / name, payloads[name]) for name in sorted(payloads))
    verify_all_report_bytes_and_cross_bindings(written, canonical)
    publish_stage_once(stage, output_root)
    return tuple(output_root / name for name in sorted(payloads))

def _read_canonical_bound_json(
    path: Path, model_type: type[BaseModel], read_bytes: Callable[[Path], bytes]
) -> tuple[BaseModel, bytes]:
    raw = read_bytes(path)
    value = model_type.model_validate(strict_json_loads(raw))
    if raw != canonical_phase9b_json(value):
        raise Phase9BReportError("noncanonical JSON bytes")
    return value, raw

class PytestSummary(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    passed: NonNegativeInt
    failed: NonNegativeInt
    skipped: NonNegativeInt
    xfailed: NonNegativeInt
    xpassed: NonNegativeInt
    errors: NonNegativeInt

class CapturedGateResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    name: str
    argv: tuple[str, ...]
    exit_code: int
    pytest_summary: PytestSummary | None
    stdout_sha256: str
    stdout_bytes: NonNegativeInt
    stderr_sha256: str
    stderr_bytes: NonNegativeInt

def parse_pytest_summary(stdout: bytes, stderr: bytes) -> PytestSummary:
    text = (stdout + b"\n" + stderr).decode("utf-8", errors="strict")
    terminal = tuple(
        line for line in text.splitlines()
        if re.search(r"\b(passed|failed|skipped|xfailed|xpassed|error|errors)\b", line)
        and re.search(r"\bin\s+[0-9.]+s\b", line)
    )
    if len(terminal) != 1:
        raise Phase9BReportError("pytest output must contain one terminal summary")
    counts = {name: 0 for name in ("passed", "failed", "skipped", "xfailed", "xpassed", "errors")}
    for number, label in re.findall(r"(\d+)\s+(passed|failed|skipped|xfailed|xpassed|errors?|error)", terminal[0]):
        key = "errors" if label in {"error", "errors"} else label
        counts[key] += int(number)
    return PytestSummary(**counts)

PHASE9B_FOCUSED_TESTS = (
    "tests/backtest/test_phase9b_models.py", "tests/backtest/test_phase9b_policy.py",
    "tests/backtest/test_phase9b_authority.py", "tests/backtest/test_phase9b_custody.py",
    "tests/backtest/test_phase9b_dataset.py", "tests/backtest/test_phase9b_identity.py",
    "tests/backtest/test_phase9b_baseline.py", "tests/strategies/test_spy_mean_reversion_h1.py",
    "tests/strategies/test_spy_mean_reversion_h2.py", "tests/backtest/test_phase9b_protocol.py",
    "tests/backtest/test_phase9b_episodes.py", "tests/backtest/test_phase9b_observability.py",
    "tests/backtest/test_phase9b_runner.py", "tests/backtest/test_phase9b_inner_selection.py",
    "tests/backtest/test_phase9b_acceptance.py", "tests/backtest/test_phase9b_coordinator.py",
    "tests/backtest/test_phase9b_report.py", "tests/backtest/test_run_phase9b_cli.py",
    "tests/backtest/test_phase9b_e2e.py", "tests/agent_loop/test_phase9b_protocol_assets.py",
)
PHASE9B_CAPITAL_TESTS = (
    "tests/backtest/test_a5_observability.py", "tests/backtest/test_runner_capital_safety.py",
    "tests/backtest/test_models.py", "tests/backtest/test_metrics.py",
    "tests/backtest/test_artifacts.py", "tests/backtest/test_validation_runner.py",
    "tests/backtest/test_validation_report.py", "tests/strategies",
    "tests/test_architecture_boundaries.py", "tests/test_phase5_integration.py",
    "tests/test_phase6_integration.py",
)

def build_phase9b_gate_commands(
    python_executable: str, allowed_paths: tuple[str, ...]
) -> tuple[Phase9BGateCommand, ...]:
    python_paths = tuple(path for path in allowed_paths if path.endswith(".py"))
    return (
        Phase9BGateCommand("focused", (python_executable, "-m", "pytest", *PHASE9B_FOCUSED_TESTS, "-q"), True),
        Phase9BGateCommand("focused_optimized", (python_executable, "-O", "-m", "pytest", *PHASE9B_FOCUSED_TESTS, "-q"), True),
        Phase9BGateCommand("capital_neighbors", (python_executable, "-m", "pytest", *PHASE9B_CAPITAL_TESTS, "-q"), True),
        Phase9BGateCommand("full_suite", (python_executable, "-m", "pytest", "-q"), True),
        Phase9BGateCommand("ruff", ("ruff", "check", *python_paths), False),
        Phase9BGateCommand("black", ("black", "--check", *python_paths), False),
        Phase9BGateCommand("diff_check", ("git", "diff", "--check"), False),
    )

def capture_gate_command(command: Phase9BGateCommand, cwd: Path) -> CapturedGateResult:
    process = subprocess.run(command.argv, cwd=cwd, capture_output=True, check=False)
    summary = parse_pytest_summary(process.stdout, process.stderr) if command.is_pytest else None
    return CapturedGateResult(
        name=command.name, argv=command.argv, exit_code=process.returncode,
        pytest_summary=summary,
        stdout_sha256=hashlib.sha256(process.stdout).hexdigest(),
        stdout_bytes=len(process.stdout),
        stderr_sha256=hashlib.sha256(process.stderr).hexdigest(),
        stderr_bytes=len(process.stderr),
    )

def require_accepted_gate_result(
    result: CapturedGateResult, expected: PytestSummary | None,
) -> None:
    if result.exit_code != 0:
        raise Phase9BGateEvidenceError("nonzero_exit")
    if expected is None:
        if result.pytest_summary is not None:
            raise Phase9BGateEvidenceError("unexpected_counts")
        return
    actual = result.pytest_summary
    if actual is None:
        raise Phase9BGateEvidenceError("missing_counts")
    if actual.failed != 0 or actual.errors != 0 or actual.xpassed != 0:
        raise Phase9BGateEvidenceError("nonzero_failed_errors_or_xpassed")
    if actual != expected:
        raise Phase9BGateEvidenceError("passed_skipped_or_xfailed_count_drift")

class Phase9BGateBoundaryState(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    head: bytes
    tree: bytes
    tracked_status: bytes
    index_diff: bytes
    worktree_diff: bytes

def require_gate_boundary_unchanged(
    before: Phase9BGateBoundaryState, after: Phase9BGateBoundaryState,
) -> None:
    for field in ("head", "tree", "tracked_status", "index_diff", "worktree_diff"):
        if getattr(before, field) != getattr(after, field):
            raise Phase9BGateEvidenceError(field)

def independently_review_phase9b_evidence(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    implementation_candidate: str,
    authority_sha256: str,
    evidence_paths: tuple[Path, ...],
    checks: tuple[str, ...],
    read_bytes: Callable[[Path], bytes],
) -> Phase9BDevelopmentEvidenceReview:
    require_development_data_authority(
        authority, authority_context, Phase9BOperation.REVIEW_EVIDENCE
    )
    if evidence_paths != DEVELOPMENT_EVIDENCE_PATHS:
        raise Phase9BReportError("review evidence path set is not exact")
    payloads: dict[str, BaseModel] = {}
    bindings: list[Phase9BFileBinding] = []
    for path in evidence_paths:
        model_type = REPORT_MODEL_BY_NAME[path.name]
        value, raw = _read_canonical_bound_json(path, model_type, read_bytes)
        payloads[path.name] = value
        bindings.append(Phase9BFileBinding(path=path.as_posix(), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest()))
    bundle = Phase9BEvidenceSet(
        authority=payloads["authority.json"],
        protocol=payloads["protocol.json"],
        dataset_manifest=payloads["dataset-manifest.json"],
        candidate_registry=payloads["candidate-registry.json"],
        trial_ledger_index=payloads["trial-ledger-index.json"],
        folds=payloads["folds.json"],
        inner_selections=payloads["inner-selections.json"],
        environment_closure=payloads["environment-closure.json"],
        code_config_closure=payloads["code-config-closure.json"],
        run_index=payloads["run-index.json"],
        episode_fifo_reconciliation=payloads["episode-fifo-reconciliation.json"],
        activity_risk_visibility=payloads["activity-risk-visibility.json"],
        metrics_neighbors=payloads["metrics-neighbors.json"],
        classifications=payloads["classifications.json"],
        integrity_reproduction=payloads["integrity-reproduction.json"],
        summary=payloads["summary.json"],
    )
    failures = validate_phase9b_evidence_set(bundle=bundle, checks=checks)
    return Phase9BDevelopmentEvidenceReview(
        implementation_candidate=implementation_candidate,
        authority_sha256=authority_sha256,
        evidence_bindings=tuple(bindings), checks=checks, findings=failures,
        verdict="APPROVE" if not any(item.severity in {"Critical", "Important"} for item in failures) else "REVISE",
        rerun_commands=(), rerun_results=(),
    )

def validate_phase9b_evidence_set(
    *, bundle: Phase9BEvidenceSet, checks: tuple[str, ...]
) -> tuple[Phase9BReviewFinding, ...]:
    if checks != PHASE9B_EVIDENCE_CHECKS:
        raise Phase9BReportError("review check set is not exact")
    findings: list[Phase9BReviewFinding] = []
    identities = {
        bundle.authority.implementation_candidate_commit,
        bundle.protocol.implementation_candidate_commit,
        bundle.code_config_closure.implementation_candidate_commit,
        bundle.summary.implementation_candidate_commit,
    }
    if len(identities) != 1 or bundle.authority.dataset_manifest_sha256 != bundle.dataset_manifest.sha256:
        findings.append(Phase9BReviewFinding("Important", "BINDING_MISMATCH", "candidate or dataset binding differs"))
    if bundle.candidate_registry.candidate_ids != bundle.trial_ledger_index.candidate_ids:
        findings.append(Phase9BReviewFinding("Important", "REGISTRY_DRIFT", "ledger candidate set differs from registry"))
    if bundle.folds.outer_fold_ids != bundle.run_index.outer_fold_ids or bundle.run_index.cost_multipliers != (1, 2, 3):
        findings.append(Phase9BReviewFinding("Important", "RUN_CLOSURE_MISMATCH", "fold or cost closure differs"))
    if bundle.inner_selections.outer_payload_read_count != 0 or bundle.inner_selections.selection_count != 10:
        findings.append(Phase9BReviewFinding("Critical", "OUTER_LEAKAGE", "inner selection read outer evidence or is incomplete"))
    if not bundle.episode_fifo_reconciliation.every_episode_reconciled or not bundle.episode_fifo_reconciliation.exact_cost_conservation:
        findings.append(Phase9BReviewFinding("Important", "EPISODE_FIFO_MISMATCH", "episode/FIFO or cost conservation failed"))
    if not bundle.metrics_neighbors.sample_rules_separate_by_cost or not bundle.metrics_neighbors.economic_rules_separate_by_cost:
        findings.append(Phase9BReviewFinding("Important", "POOLED_ACCEPTANCE", "sample or economic rules were pooled across costs"))
    if not bundle.metrics_neighbors.every_selected_candidate_has_exact_neighbors:
        findings.append(Phase9BReviewFinding("Important", "NEIGHBOR_SET_MISMATCH", "selected-candidate neighbor set is incomplete"))
    if not bundle.activity_risk_visibility.all_frozen_categories_present:
        findings.append(Phase9BReviewFinding("Important", "RISK_VISIBILITY_MISSING", "frozen risk categories are incomplete"))
    if not bundle.integrity_reproduction.all_receipts_reproduced or not bundle.integrity_reproduction.all_bound_files_verified:
        findings.append(Phase9BReviewFinding("Critical", "INTEGRITY_REPRODUCTION_FAILED", "receipt or bound-file reproduction failed"))
    if bundle.summary.a5_used_for_ranking or bundle.summary.any_strategy_enabled:
        findings.append(Phase9BReviewFinding("Critical", "GOVERNANCE_WIDENED", "A-5 ranked candidates or a strategy was enabled"))
    if bundle.summary.gate_a_authorized or bundle.summary.paper_authorized or bundle.summary.live_authorized:
        findings.append(Phase9BReviewFinding("Critical", "TRADING_AUTHORITY_WIDENED", "withheld trading authority became true"))
    return tuple(sorted(findings, key=lambda item: item.sort_key))

def verify_implementation_review(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    review_path: Path, gate_path: Path, expected_candidate: str,
    expected_blob_manifest: tuple[Phase9BFileBinding, ...],
    read_bytes: Callable[[Path], bytes],
) -> Phase9BImplementationReview:
    require_custody_preparation_authority(
        authority, authority_context, Phase9BOperation.REVIEW_IMPLEMENTATION
    )
    gate, gate_raw = _read_canonical_bound_json(gate_path, Phase9BGateAudit, read_bytes)
    review, _ = _read_canonical_bound_json(review_path, Phase9BImplementationReview, read_bytes)
    if gate.implementation_candidate_commit != expected_candidate:
        raise Phase9BReportError("gate candidate mismatch")
    if gate.implementation_blob_manifest != expected_blob_manifest:
        raise Phase9BReportError("gate blob manifest mismatch")
    if review.implementation_candidate_commit != expected_candidate:
        raise Phase9BReportError("implementation review candidate mismatch")
    if review.gate_audit_sha256 != hashlib.sha256(gate_raw).hexdigest():
        raise Phase9BReportError("implementation review gate hash mismatch")
    if review.reviewed_blob_manifest != expected_blob_manifest or review.verdict != "APPROVE":
        raise Phase9BReportError("implementation review blob manifest or verdict mismatch")
    if any(item.severity in {"Critical", "Important"} for item in review.findings):
        raise Phase9BReportError("implementation review has blocking findings")
    return review

def verify_development_review(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    review_path: Path,
    evidence_paths: tuple[Path, ...],
    expected_candidate: str,
    expected_authority_sha256: str,
    read_bytes: Callable[[Path], bytes],
) -> Phase9BDevelopmentEvidenceReview:
    require_development_data_authority(authority, authority_context, Phase9BOperation.REVIEW_EVIDENCE)
    if evidence_paths != DEVELOPMENT_EVIDENCE_PATHS:
        raise Phase9BReportError("development review path set is not exact")
    review, _ = _read_canonical_bound_json(review_path, Phase9BDevelopmentEvidenceReview, read_bytes)
    actual = tuple(
        Phase9BFileBinding(path=path.as_posix(), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        for path in evidence_paths for raw in (read_bytes(path),)
    )
    if review.implementation_candidate != expected_candidate or review.authority_sha256 != expected_authority_sha256:
        raise Phase9BReportError("development review candidate or authority mismatch")
    if any(item.severity in {"Critical", "Important"} for item in review.findings):
        raise Phase9BReportError("development review has blocking findings")
    if review.verdict != "APPROVE" or review.evidence_bindings != actual:
        raise Phase9BReportError("development review verdict or evidence binding mismatch")
    return review

def verify_cowork_audit(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    audit_path: Path,
    expected_candidate: str,
    expected_seal_sha256: str,
    read_bytes: Callable[[Path], bytes],
) -> Phase9BCoworkAudit:
    require_development_data_authority(authority, authority_context, Phase9BOperation.REVIEW_EVIDENCE)
    audit, _ = _read_canonical_bound_json(audit_path, Phase9BCoworkAudit, read_bytes)
    if audit.candidate_commit != expected_candidate or audit.evidence_seal_sha256 != expected_seal_sha256:
        raise Phase9BReportError("Cowork audit binding mismatch")
    if audit.verdict not in {"APPROVE", "REJECT", "APPROVE_WITH_CONDITIONS"}:
        raise Phase9BReportError("unknown Cowork verdict")
    if any((audit.future_holdout_authorized, audit.gate_a_authorized, audit.paper_authorized,
            audit.live_authorized, audit.strategy_enablement_authorized)):
        raise Phase9BReportError("Cowork audit widened withheld authority")
    return audit

def verify_post_audit_state(
    *, authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    state_path: Path,
    audit_path: Path,
    expected_candidate: str,
    read_bytes: Callable[[Path], bytes],
) -> None:
    require_development_data_authority(authority, authority_context, Phase9BOperation.REVIEW_EVIDENCE)
    state, _ = _read_canonical_bound_json(state_path, Phase9BState, read_bytes)
    audit, audit_raw = _read_canonical_bound_json(audit_path, Phase9BCoworkAudit, read_bytes)
    if state.phase9b.audit_candidate != expected_candidate or audit.candidate_commit != expected_candidate:
        raise Phase9BReportError("post-audit candidate mismatch")
    if state.phase9b.cowork_audit_sha256 != hashlib.sha256(audit_raw).hexdigest():
        raise Phase9BReportError("post-audit artifact hash mismatch")
    if any((
        state.authorizations.gate_a, state.authorizations.gate_b,
        state.authorizations.paper_trading, state.authorizations.live_trading,
        state.authorizations.future_holdout_execution, state.authorizations.phase10_entry,
        state.authorizations.strategy_enablement, state.authorizations.network,
        state.authorizations.credentials, state.authorizations.broker_account_order_endpoints,
    )):
        raise Phase9BReportError("post-audit state widened authority")
```

`_read_canonical_bound_json` is private, is not exported, and is called only after the public caller's authority check; architecture tests reject any call to it from outside `phase9b_report.py`. A prior complete identical set is an idempotent no-op; any different existing byte is a conflict. Enumerate the 16 exact `.gitignore` exceptions individually and do not unignore run stores or data.

- [ ] **Step 4: Run GREEN and artifact regressions**

Run: `python -m pytest tests/backtest/test_phase9b_report.py tests/backtest/test_artifacts.py tests/backtest/test_validation_report.py -q`

Expected: PASS with unchanged Phase 8/9 artifact schemas.

Run: `python -O -m pytest tests/backtest/test_phase9b_report.py -q`

Expected: identical PASS count.

- [ ] **Step 5: Commit report contract**

```bash
git add .gitignore src/tradebot/backtest/phase9b_report.py tests/backtest/test_phase9b_report.py
git commit -m "feat: publish deterministic phase 9b evidence"
```

### Task 15: Add the local CLI and CW-A5-F1 single-writer serialization

**Files:**
- Create: `scripts/run_phase9b.py`
- Create: `tests/backtest/test_run_phase9b_cli.py`
- Modify: `tests/test_architecture_boundaries.py`

**Interfaces:**
- CLI subcommands are exactly `custody-seal`, `preflight`, `seal`, `run-inner`, `seal-selections`, `run-outer`, and `report`; `custody-seal` accepts only custody authority and cannot construct a runner.
- Produces: `acquire_phase9b_ownership(lock_path: Path, expected_inputs: Mapping[str, str]) -> ContextManager[Phase9BOwnership]`.
- Produces: `iter_cli_actions(parser: argparse.ArgumentParser) -> tuple[argparse.Action, ...]` and `require_no_forbidden_cli_options(parser: argparse.ArgumentParser) -> None`; traversal includes the root, every recursively nested `_SubParsersAction` choice, and every action on every visited parser.
- Produces: `capture_git_drift_snapshot() -> Phase9BGitDriftSnapshot` and `require_clean_audit_boundary(before: Phase9BGitDriftSnapshot, after: Phase9BGitDriftSnapshot) -> None`, rejecting either staged-index or unstaged-working-tree drift.
- Produces one dispatch surface: `dispatch_phase9b_command(*, command: str, args: Phase9BCLIArgs, authority: Phase9BDevelopmentDataCapability, authority_context: Phase9BAuthorityContext) -> int`; both tests and `main()` use this exact function, which reauthenticates the command operation before delegation.
- Produces seven command adapters with the identical keyword signature `(args, authority, authority_context) -> int`: `run_custody_seal_command` calls `seal_phase9b_dataset_manifest` and writes only `reports/phase9b/phase9b_development_dataset_manifest.json`; `run_preflight_command` calls `preflight_phase9b_dataset`; `run_seal_command` calls `open_and_validate_phase9b_bars`; `run_inner_command` calls `run_phase9b_inner`; `run_seal_selections_command` canonicalizes and atomically writes `Phase9BInnerSeal`; `run_outer_command` calls `run_phase9b_outer`; and `run_report_command` calls `finalize_phase9b` then `write_phase9b_reports`. Each passes the same capability/context and returns `0` only after its named public interface succeeds.
- Every subcommand requires `--policy`, `--authority`, `--dataset-manifest`, `--input-root`, `--output-root`, and `--evidence-root` as applicable; none accepts symbol, candidate, parameter, fold, cost, paper, live, account, URL, credential, or provider overrides.

- [ ] **Step 1: Write CLI and ownership RED tests**

```python
def iter_cli_actions(parser: argparse.ArgumentParser) -> tuple[argparse.Action, ...]:
    actions: list[argparse.Action] = []
    stack = [parser]
    seen: set[int] = set()
    while stack:
        current = stack.pop()
        if id(current) in seen:
            raise Phase9BCLIError("parser cycle or alias detected")
        seen.add(id(current))
        actions.extend(current._actions)
        for action in current._actions:
            if isinstance(action, argparse._SubParsersAction):
                stack.extend(reversed(tuple(action.choices.values())))
    return tuple(actions)


def test_cli_surface_has_no_scope_or_trading_overrides_recursively() -> None:
    parser = build_parser()
    actions = iter_cli_actions(parser)
    option_strings = {item for action in actions for item in action.option_strings}
    assert not option_strings & {"--symbol", "--candidate", "--parameter", "--fold", "--cost", "--paper", "--live", "--account", "--broker", "--url", "--credential", "--provider"}
    require_no_forbidden_cli_options(parser)


def test_cli_forbidden_option_audit_visits_every_nested_subparser_action() -> None:
    parser = build_parser()
    run_inner = root_subparser_choices(parser)["run-inner"]
    probe = run_inner.add_subparsers(dest="nested_probe", required=False).add_parser("probe")
    forbidden_action = probe.add_argument("--live", action="store_true")
    assert forbidden_action in iter_cli_actions(parser)
    with pytest.raises(Phase9BCLIError, match="--live"):
        require_no_forbidden_cli_options(parser)


def test_audit_lock_refuses_second_writer_and_hash_drift(tmp_path: Path) -> None:
    input_path = tmp_path / "protocol.json"
    input_path.write_bytes(b"{}\n")
    expected = {str(input_path): sha256(input_path)}
    with acquire_phase9b_ownership(tmp_path / "owner.lock", expected):
        with pytest.raises(Phase9BOwnershipError, match="writer"):
            with acquire_phase9b_ownership(tmp_path / "owner.lock", expected):
                pass
        input_path.write_bytes(b'{"changed":true}\n')
        with pytest.raises(Phase9BOwnershipError, match="hash drift"):
            verify_frozen_inputs(expected)


@pytest.mark.parametrize("field", ("index_diff", "worktree_diff"))
def test_audit_boundary_rejects_index_and_worktree_drift(field: str) -> None:
    clean = Phase9BGitDriftSnapshot(head="a" * 40, index_diff=b"", worktree_diff=b"", status=b"")
    dirty = dataclasses.replace(clean, **{field: b"nonempty"}, status=b" M tracked.py\n")
    with pytest.raises(Phase9BOwnershipError, match=field):
        require_clean_audit_boundary(clean, dirty)

@pytest.mark.parametrize("command", ("custody-seal", "preflight", "seal", "run-inner", "seal-selections", "run-outer", "report"))
@pytest.mark.parametrize("capability_case", AUTHORITY_FAILURE_CASES)
def test_cli_dispatch_denies_every_authority_failure_before_lock_or_dispatch(
    command: str, capability_case: str,
) -> None:
    spies = CliBoundarySpies()
    with pytest.raises(Phase9BDataError, match="BLOCKED_AUTHORITY"):
        dispatch_phase9b_command(command=command, args=guarded_args(spies), authority=authority_case(capability_case), authority_context=valid_context())
    assert spies.calls == {"stat": 0, "lock": 0, "open": 0, "hash": 0, "dispatch": 0, "report": 0}

@pytest.mark.parametrize("command", ("custody-seal", "preflight", "seal", "run-inner", "seal-selections", "run-outer", "report"))
def test_cli_dispatch_valid_authority_positive_control(command: str) -> None:
    spies = CliBoundarySpies()
    dispatch_phase9b_command(command=command, args=guarded_args(spies), authority=valid_capability(), authority_context=valid_context())
    assert spies.first_call == "lock"
```

```python
@pytest.mark.parametrize("case", (
    "output_root_must_be_absent", "command_order", "authority_before_dataset",
    "no_environment_copy", "exact_report_outputs", "stale_lock_is_evidence",
    "read_only_audit_refuses_candidate_write",
))
def test_cli_and_lock_contract(case: str, tmp_path: Path) -> None:
    assert run_cli_case(case, tmp_path) == expected_cli_case(case)
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_run_phase9b_cli.py -q`

Expected: FAIL because CLI does not exist.

- [ ] **Step 3: Implement thin CLI and lock discipline**

```python
def dispatch_phase9b_command(
    *, command: str, args: Phase9BCLIArgs,
    authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
) -> int:
    verified = require_development_data_authority(
        authority, authority_context, operation_for(command)
    )
    handlers = {
        "custody-seal": run_custody_seal_command,
        "preflight": run_preflight_command,
        "seal": run_seal_command,
        "run-inner": run_inner_command,
        "seal-selections": run_seal_selections_command,
        "run-outer": run_outer_command,
        "report": run_report_command,
    }
    if command not in handlers:
        raise Phase9BDataError("BLOCKED_AUTHORITY", "unknown command")
    return handlers[command](args=args, authority=authority, authority_context=authority_context)

def main(argv: Sequence[str] | None = None) -> int:
    args = Phase9BCLIArgs.from_namespace(build_parser().parse_args(argv))
    # This bootstrap reads only the explicitly named authority artifact; it opens no policy,
    # manifest, root, cache, lock, or report path.
    capability, context = load_authority_capability_without_other_io(
        args.authority, expected_sha256=args.authority_sha256
    )
    verified = require_development_data_authority(capability, context, operation_for(args.command))
    with acquire_phase9b_ownership(verified.lock_path, verified.input_hashes):
        return dispatch_phase9b_command(
            command=args.command, args=args, authority=capability, authority_context=context
        )
```

The lock record names the sole writer, PID, declared input hashes, declared output paths, and mode. Audit mode begins only after the writer exits and verifies all frozen hashes before and after read-only audit.

- [ ] **Step 4: Run GREEN and architecture gates**

Run: `python -m pytest tests/backtest/test_run_phase9b_cli.py tests/test_architecture_boundaries.py -q`

Expected: PASS with no broker/network/credential import or CLI surface.

Run: `python -O -m pytest tests/backtest/test_run_phase9b_cli.py -q`

Expected: identical PASS count.

- [ ] **Step 5: Commit CLI and serialization**

```bash
git add scripts/run_phase9b.py tests/backtest/test_run_phase9b_cli.py tests/test_architecture_boundaries.py
git commit -m "feat: serialize phase 9b research execution"
```

### Task 16: Prove the integrated synthetic pipeline and frozen capital controls

**Files:**
- Create: `tests/backtest/test_phase9b_e2e.py`
- Modify: `tests/backtest/fixtures.py`
- Modify: `tests/test_architecture_boundaries.py`
- Modify: `automation/manifests/phase-9b-implementation.json` only to add the exact typed pytest-summary baseline captured from the final committed implementation tree before custody governance.

**Interfaces:**
- Consumes all prior public interfaces, including an exact synthetic-only authority capability; adds deterministic synthetic fixtures only.
- Produces no production interface.

- [ ] **Step 1: Write integrated synthetic RED tests**

```python
def test_phase9b_synthetic_pipeline_uses_shared_engine_and_preserves_risk(tmp_path: Path) -> None:
    result = run_phase9b_synthetic_e2e(tmp_path)
    assert result.engine_path == "EventDrivenEngine->RiskContextService->AdmissionExecutionGateway->SimulatedExecutionHandler"
    assert result.registry_count == 19
    assert result.outer_selection_count == 10
    assert result.gate_a_eligible is False
    assert result.execution_authorized is False
    assert result.production_enablement == {"SPY": False, "QQQ": False, "GLD": False, "USO": False, "BTC/USD": False}
    assert result.risk_limits == frozen_risk_limits()


def test_every_frozen_control_has_synthetic_activation_and_zero_visible_market_count() -> None:
    proof = run_every_control_synthetic_gate()
    assert proof.all_controls_exercised
    assert proof.natural_market_counts_can_be_zero
```

```python
@pytest.mark.parametrize("case", (
    "h1_h2_separate_dispatch", "independent_cost_runs", "warmup_suppression",
    "partial_fills", "protective_exit", "daily_loss_halt_flatten", "drawdown_breaker",
    "combined_spy_qqq_risk", "gross_limit", "position_limit", "kill_switch",
    "deterministic_client_order_ids", "startup_reconciliation", "a5_exact_thresholds",
))
def test_synthetic_shared_engine_contract(case: str, tmp_path: Path) -> None:
    result = run_phase9b_synthetic_case(case, tmp_path)
    assert result == expected_phase9b_synthetic_case(case)
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/backtest/test_phase9b_e2e.py -q`

Expected: FAIL until fixture composition is complete or expose a concrete integration mismatch.

- [ ] **Step 3: Add only synthetic fixtures and composition glue**

```python
def run_phase9b_synthetic_e2e(tmp_path: Path) -> SyntheticPhase9BResult:
    capability, context = synthetic_authority(tmp_path)
    prepared = prepare_phase9b_protocol(authority=capability, authority_context=context, policy=synthetic_policy())
    parsed = open_and_validate_phase9b_bars(
        authority=capability, authority_context=context,
        dataset=synthetic_validated_dataset(tmp_path), policy=synthetic_policy(),
        calendar=synthetic_calendar(), read_data_bytes=synthetic_reader(),
    )
    runner = Phase9BRunner(tmp_path / "runs", python_executable=sys.executable, repo_root=REPO_ROOT, max_workers=2)
    inner = run_phase9b_inner(authority=capability, authority_context=context, prepared=prepared, dataset=parsed, runner=runner)
    outer = run_phase9b_outer(authority=capability, authority_context=context, prepared=prepared, inner_seal=inner, dataset=parsed, runner=runner)
    final = finalize_phase9b(authority=capability, authority_context=context, prepared=prepared, inner_seal=inner, outer_evidence=outer)
    return SyntheticPhase9BResult.from_research(final)
```

`synthetic_authority()` emits canonical bytes bound only to synthetic roots and operations, so it cannot authorize development inputs. `synthetic_reader()` returns committed fixture bytes and records every open. Do not change risk/execution/shared-engine semantics to make the test pass. If the frozen engine cannot represent a required contract, stop with a structured architecture blocker.

- [ ] **Step 4: Run integrated normal and optimized gates**

Run: `python -m pytest tests/backtest/test_phase9b_e2e.py tests/backtest/test_a5_observability.py tests/backtest/test_runner_capital_safety.py tests/test_phase5_integration.py tests/test_phase6_integration.py -q`

Expected: PASS with no skip/xfail added.

Run: `python -O -m pytest tests/backtest/test_phase9b_e2e.py tests/backtest/test_a5_observability.py tests/backtest/test_runner_capital_safety.py -q`

Expected: identical PASS count except pre-existing documented skips.

```python
manifest_path = Path("automation/manifests/phase-9b-implementation.json")
manifest = strict_json_loads(manifest_path.read_bytes())
commands = build_phase9b_gate_commands(sys.executable, tuple(manifest["allowed_paths"]))
pytest_baseline: dict[str, dict[str, int]] = {}
for command in commands:
    if command.is_pytest:
        result = capture_gate_command(command, REPO_ROOT)
        if result.exit_code != 0 or result.pytest_summary.failed or result.pytest_summary.errors:
            raise RuntimeError(f"baseline gate failed: {command.name}")
        pytest_baseline[command.name] = result.pytest_summary.model_dump(mode="json")
manifest["pytest_summary_baseline"] = pytest_baseline
write_canonical_once(manifest_path, manifest, replace_exact_prior=True)
```

Expected: all four pytest baselines contain explicit passed/failed/skipped/xfailed/xpassed/errors counts; failed/errors are zero. This baseline is committed in Step 5 and later Task 20 requires exact skipped/xfailed/xpassed equality.

- [ ] **Step 5: Commit synthetic integration proof**

```bash
git add tests/backtest/test_phase9b_e2e.py tests/backtest/fixtures.py tests/test_architecture_boundaries.py automation/manifests/phase-9b-implementation.json
git commit -m "test: prove phase 9b shared-engine safety"
```

### Task 17: Bind the supervisor packet and implementation governance

**Files:**
- Create after human plan approval: `reports/phase9b/phase9b_plan_approval.json`
- Create: `automation/manifests/phase-9b-implementation.json`
- Create: `tests/agent_loop/test_phase9b_protocol_assets.py`
- Modify: `automation/claude/phase9-state.json`
- Modify: `PROJECT.md`
- Modify: `README.md`

**Interfaces:**
- Manifest schema follows existing automation manifest schema version 1 with exact `baseline_commit`, `allowed_paths`, `forbidden_paths`, `artifact_paths`, focused gates, invariants, reviewer criteria, model routing, and human-only actions.
- `Phase9BPlanApproval` binds the already committed five-file plan package commit `P`, the committed plan blob SHA-256/length, the approved specification commit `e5dfa8142e3bf2c5d4dec89bdd7002da910b186a`, and Mark's later exact plan-review reply `yes`. It is a separate post-approval record and never claims its own containing commit.
- Produces `record_phase9b_plan_approval(*, plan_package_commit: str, human_response: str | None, git_show: Callable[[str,str], bytes], write_once: Callable[[Path,bytes], None]) -> Phase9BPlanApproval`. The actual response is mandatory external input, must equal `"yes"` exactly before any artifact write, and is recorded unchanged; absence, case/whitespace variants, or any other value produce zero writes.
- `load_verified_plan_approval(path: Path, expected_package_commit: str) -> Phase9BPlanApproval` recursively rejects duplicate keys/nonfinite constants, reads the plan blob with `git show P:path`, verifies its bytes and the record's bindings, and supplies `P` as the manifest baseline. Task 17 is the post-approval preflight and must execute before Task 1; Tasks 1-16 may not start until its GREEN check and commit complete.
- Exact execution order is mandatory: after human plan approval, execute Task 17 and commit governance bootstrap `G` with the plan-approval record included; then execute Tasks 1-16 in numeric order; then Task 18 custody-preparation authority; Task 19 manifest seal; Task 20 candidate/gates/review; and Tasks 21-26 in numeric order. Numbering does not authorize executing Tasks 1-16 before Task 17.
- State transition after synthetic implementation is `phase9b_synthetic_candidate_review`; it cannot become `ready_for_cowork_audit` until development evidence, independent review, documentation closure, and a sealed exact candidate all exist.

- [ ] **Step 1: Write governance RED tests**

```python
def test_phase9b_manifest_closes_paths_and_human_boundaries() -> None:
    manifest = json.loads(Path("automation/manifests/phase-9b-implementation.json").read_text("utf-8"))
    assert manifest["schema_version"] == 1
    assert manifest["cowork_required"] is True
    assert "data/" in manifest["forbidden_paths"]
    assert set(manifest["human_only_actions"]) >= {
        "development-data execution authorization", "future holdout authorization",
        "Gate A", "Gate B", "paper trading", "live trading",
    }

def test_plan_approval_binds_prior_committed_package_and_exact_yes() -> None:
    approval = load_verified_plan_approval(
        Path("reports/phase9b/phase9b_plan_approval.json"),
        expected_package_commit=plan_package_commit_from_test_fixture(),
    )
    assert approval.user_reply_verbatim == "yes"
    assert approval.specification_commit == "e5dfa8142e3bf2c5d4dec89bdd7002da910b186a"
    assert not git_path_exists(
        approval.plan_package_commit, "reports/phase9b/phase9b_plan_approval.json"
    )


@pytest.mark.parametrize("human_response", (None, "", "no", "Yes", " yes", "yes "))
def test_plan_approval_recorder_rejects_absent_or_non_exact_yes_before_any_write(
    human_response: str | None,
) -> None:
    writer = RecordingWriteOnce()
    with pytest.raises(Phase9BGovernanceError, match="exact human plan approval response"):
        record_phase9b_plan_approval(
            plan_package_commit="a" * 40,
            human_response=human_response,
            git_show=committed_plan_blob_fixture,
            write_once=writer,
        )
    assert writer.calls == []


def test_plan_approval_recorder_records_exact_received_yes() -> None:
    writer = RecordingWriteOnce()
    received = external_human_response_fixture("yes")
    approval = record_phase9b_plan_approval(
        plan_package_commit="a" * 40,
        human_response=received,
        git_show=committed_plan_blob_fixture,
        write_once=writer,
    )
    assert approval.user_reply_verbatim == received == "yes"
    assert len(writer.calls) == 1


def test_state_cannot_skip_from_plan_approval_to_cowork_or_trading() -> None:
    state = json.loads(Path("automation/claude/phase9-state.json").read_text("utf-8"))
    assert state["authorizations"]["gate_a"] is False
    assert state["authorizations"]["paper_trading"] is False
    assert state["authorizations"]["live_trading"] is False
    assert state["phase9b"]["future_holdout_authorized"] is False
```

- [ ] **Step 2: Run RED**

Run: `python -m pytest tests/agent_loop/test_phase9b_protocol_assets.py -q`

Expected: FAIL because the manifest is absent.

- [ ] **Step 3: Record and verify the separate human plan approval**

```python
def record_phase9b_plan_approval(
    *, plan_package_commit: str, human_response: str | None,
    git_show: Callable[[str, str], bytes], write_once: Callable[[Path, bytes], None],
) -> Phase9BPlanApproval:
    if human_response != "yes":
        raise Phase9BGovernanceError("exact human plan approval response must be yes")
    commit = require_full_git_oid(plan_package_commit)
    plan_path = "docs/superpowers/plans/2026-09-26-phase-9b-spy-redesign-validation-plan.md"
    plan_blob = git_show(commit, plan_path)
    approval = Phase9BPlanApproval(
        schema_version=1,
        plan_package_commit=commit,
        plan_path=plan_path,
        plan_sha256=hashlib.sha256(plan_blob).hexdigest(),
        plan_bytes=len(plan_blob),
        specification_commit="e5dfa8142e3bf2c5d4dec89bdd7002da910b186a",
        user_reply_verbatim=human_response,
        implementation_authorized=True,
        data_access_authorized=False,
        gate_a_authorized=False,
        paper_authorized=False,
        live_authorized=False,
    )
    write_once(Path("reports/phase9b/phase9b_plan_approval.json"), canonical_phase9b_json(approval))
    return approval


plan_package_commit = require_full_git_oid(sys.argv[1])
human_response = require_external_human_response(sys.argv[2] if len(sys.argv) > 2 else None)
approval = record_phase9b_plan_approval(
    plan_package_commit=plan_package_commit,
    human_response=human_response,
    git_show=git_show_committed_blob,
    write_once=write_canonical_once,
)
verified_approval = load_verified_plan_approval(
    Path("reports/phase9b/phase9b_plan_approval.json"), plan_package_commit
)
```

This step is legal only after Mark actually reviews the committed plan package and replies exactly `yes`; otherwise stop. The operator passes the full 40-character package commit and the actual human response as two explicit external inputs. The recorder validates the response before reading for construction or writing, records that exact received value, and never substitutes a literal claimed response. The record binds the already existing commit and cannot bind the later commit that contains the record.

- [ ] **Step 4: Add the exact implementation packet and synchronized status**

```python
implementation_allowed_paths = (
    ".gitignore",
    "PROJECT.md",
    "README.md",
    "automation/claude/phase9-state.json",
    "automation/manifests/phase-9b-implementation.json",
    "config/phase9b_spy_redesign.yaml",
    "reports/phase9b/phase9b_custody_preparation_authority_request.json",
    "reports/phase9b/phase9b_custody_preparation_authority.json",
    "reports/phase9b/phase9b_development_dataset_manifest.json",
    "reports/phase9b/phase9b_plan_approval.json",
    "scripts/run_phase9b.py",
    "src/tradebot/backtest/phase9b_authority.py",
    "src/tradebot/backtest/phase9b_coordinator.py",
    "src/tradebot/backtest/phase9b_custody.py",
    "src/tradebot/backtest/phase9b_dataset.py",
    "src/tradebot/backtest/phase9b_episodes.py",
    "src/tradebot/backtest/phase9b_identity.py",
    "src/tradebot/backtest/phase9b_models.py",
    "src/tradebot/backtest/phase9b_observability.py",
    "src/tradebot/backtest/phase9b_policy.py",
    "src/tradebot/backtest/phase9b_protocol.py",
    "src/tradebot/backtest/phase9b_report.py",
    "src/tradebot/backtest/phase9b_runner.py",
    "src/tradebot/backtest/phase9b_selection.py",
    "src/tradebot/strategies/base.py",
    "src/tradebot/strategies/registry_bootstrap.py",
    "src/tradebot/strategies/spy_mean_reversion_h1.py",
    "src/tradebot/strategies/spy_mean_reversion_h2.py",
    "tests/agent_loop/test_phase9b_protocol_assets.py",
    "tests/backtest/fixtures.py",
    "tests/backtest/test_phase9b_acceptance.py",
    "tests/backtest/test_phase9b_authority.py",
    "tests/backtest/test_phase9b_baseline.py",
    "tests/backtest/test_phase9b_coordinator.py",
    "tests/backtest/test_phase9b_custody.py",
    "tests/backtest/test_phase9b_dataset.py",
    "tests/backtest/test_phase9b_e2e.py",
    "tests/backtest/test_phase9b_episodes.py",
    "tests/backtest/test_phase9b_identity.py",
    "tests/backtest/test_phase9b_inner_selection.py",
    "tests/backtest/test_phase9b_models.py",
    "tests/backtest/test_phase9b_observability.py",
    "tests/backtest/test_phase9b_policy.py",
    "tests/backtest/test_phase9b_protocol.py",
    "tests/backtest/test_phase9b_report.py",
    "tests/backtest/test_phase9b_runner.py",
    "tests/backtest/test_run_phase9b_cli.py",
    "tests/strategies/test_registration_bootstrap.py",
    "tests/strategies/test_spy_mean_reversion_h1.py",
    "tests/strategies/test_spy_mean_reversion_h2.py",
    "tests/test_architecture_boundaries.py",
)
gate_and_review_paths = (
    "reports/phase9b/phase9b_plan_approval.json",
    "reports/phase9b/phase9b_custody_preparation_authority_request.json",
    "reports/phase9b/phase9b_custody_preparation_authority.json",
    "reports/phase9b/phase9b_development_dataset_manifest.json",
    "reports/phase9b/phase9b_implementation_gate_audit.json",
    "reports/phase9b/phase9b_implementation_codex_review.json",
    "reports/phase9b/phase9b_development_data_authority_request.json",
    "reports/phase9b/phase9b_development_data_authority.json",
    "reports/phase9b/phase9b_development_evidence_codex_review.json",
    "reports/phase9b/phase9b_evidence_seal.json",
    "reports/phase9b/phase9b_cowork_audit.json",
    "reports/phase9b/development-v1/authority.json",
    "reports/phase9b/development-v1/protocol.json",
    "reports/phase9b/development-v1/dataset-manifest.json",
    "reports/phase9b/development-v1/candidate-registry.json",
    "reports/phase9b/development-v1/trial-ledger-index.json",
    "reports/phase9b/development-v1/folds.json",
    "reports/phase9b/development-v1/inner-selections.json",
    "reports/phase9b/development-v1/environment-closure.json",
    "reports/phase9b/development-v1/code-config-closure.json",
    "reports/phase9b/development-v1/run-index.json",
    "reports/phase9b/development-v1/episode-fifo-reconciliation.json",
    "reports/phase9b/development-v1/activity-risk-visibility.json",
    "reports/phase9b/development-v1/metrics-neighbors.json",
    "reports/phase9b/development-v1/classifications.json",
    "reports/phase9b/development-v1/integrity-reproduction.json",
    "reports/phase9b/development-v1/summary.json",
)
manifest = {
    "schema_version": 1,
    "slice_id": "phase-9b-spy-redesign-v1",
    "baseline_commit": verified_approval.plan_package_commit,
    "allowed_paths": list(implementation_allowed_paths),
    "forbidden_paths": sorted({
        ".env", "data/", "src/tradebot/brokers/", "config/strategies/",
        "reports/phase9/", "reports/phase9b/phase9b_cowork_audit.json",
    }),
    "artifact_paths": list(gate_and_review_paths),
    "gates": [
        "python -m pytest tests/backtest/test_phase9b_models.py tests/backtest/test_phase9b_policy.py tests/backtest/test_phase9b_authority.py tests/backtest/test_phase9b_custody.py tests/backtest/test_phase9b_dataset.py tests/backtest/test_phase9b_identity.py tests/backtest/test_phase9b_baseline.py tests/strategies/test_spy_mean_reversion_h1.py tests/strategies/test_spy_mean_reversion_h2.py tests/backtest/test_phase9b_protocol.py tests/backtest/test_phase9b_episodes.py tests/backtest/test_phase9b_observability.py tests/backtest/test_phase9b_runner.py tests/backtest/test_phase9b_inner_selection.py tests/backtest/test_phase9b_acceptance.py tests/backtest/test_phase9b_coordinator.py tests/backtest/test_phase9b_report.py tests/backtest/test_run_phase9b_cli.py tests/backtest/test_phase9b_e2e.py tests/agent_loop/test_phase9b_protocol_assets.py -q",
        "python -O -m pytest tests/backtest/test_phase9b_models.py tests/backtest/test_phase9b_policy.py tests/backtest/test_phase9b_authority.py tests/backtest/test_phase9b_custody.py tests/backtest/test_phase9b_dataset.py tests/backtest/test_phase9b_identity.py tests/backtest/test_phase9b_baseline.py tests/strategies/test_spy_mean_reversion_h1.py tests/strategies/test_spy_mean_reversion_h2.py tests/backtest/test_phase9b_protocol.py tests/backtest/test_phase9b_episodes.py tests/backtest/test_phase9b_observability.py tests/backtest/test_phase9b_runner.py tests/backtest/test_phase9b_inner_selection.py tests/backtest/test_phase9b_acceptance.py tests/backtest/test_phase9b_coordinator.py tests/backtest/test_phase9b_report.py tests/backtest/test_run_phase9b_cli.py tests/backtest/test_phase9b_e2e.py tests/agent_loop/test_phase9b_protocol_assets.py -q",
        "python -m pytest -q",
        "ruff check src/tradebot/backtest/phase9b_*.py src/tradebot/strategies/spy_mean_reversion_h1.py src/tradebot/strategies/spy_mean_reversion_h2.py scripts/run_phase9b.py tests/backtest/test_phase9b_*.py tests/backtest/test_run_phase9b_cli.py tests/strategies/test_spy_mean_reversion_h1.py tests/strategies/test_spy_mean_reversion_h2.py tests/agent_loop/test_phase9b_protocol_assets.py",
        "black --check src/tradebot/backtest/phase9b_*.py src/tradebot/strategies/spy_mean_reversion_h1.py src/tradebot/strategies/spy_mean_reversion_h2.py scripts/run_phase9b.py tests/backtest/test_phase9b_*.py tests/backtest/test_run_phase9b_cli.py tests/strategies/test_spy_mean_reversion_h1.py tests/strategies/test_spy_mean_reversion_h2.py tests/agent_loop/test_phase9b_protocol_assets.py",
        "git diff --check",
    ],
    "invariants": [
        "authenticated capability before non-authority I/O",
        "canonical H1/H2 parameter vocabulary",
        "no consumed or reserved data",
        "all deployed strategies disabled",
        "Gate A and trading remain false",
        "serialized evidence writer and audit",
    ],
    "cowork_required": True,
    "human_only_actions": [
        "development-data custody-preparation authorization",
        "development-data execution authorization", "future holdout authorization",
        "Gate A", "Gate B", "paper trading", "live trading",
    ],
}
write_canonical_once(Path("automation/manifests/phase-9b-implementation.json"), manifest)

state = strict_load_state(Path("automation/claude/phase9-state.json"))
state["status"] = "in_progress"
state["next_task"] = "phase9b_synthetic_candidate_review"
state["phase9b"]["implementation_started"] = True
state["phase9b"]["development_data_authorized"] = False
state["phase9b"]["future_holdout_authorized"] = False
assert not any(state["authorizations"][key] for key in ("gate_a", "paper_trading", "live_trading"))
write_canonical_once(Path("automation/claude/phase9-state.json"), state, replace_exact_prior=True)
```

The asset test compares these tuples byte-for-byte with the manifest, rejects directory globs and unlisted paths, and requires forbidden credentials, broker adapters, production strategy YAML, Phase 9 seals/receipts, consumed/reserved data, and unrelated reports. Claude packets must be disjoint; integration and evidence publication remain serialized.

- [ ] **Step 5: Run GREEN and protocol regressions**

Run: `python -m pytest tests/agent_loop/test_phase9b_protocol_assets.py tests/agent_loop/test_protocol_assets.py tests/agent_loop/test_artifacts.py -q`

Expected: PASS with exact state and path boundaries.

- [ ] **Step 6: Commit governance packet**

```bash
git add reports/phase9b/phase9b_plan_approval.json automation/manifests/phase-9b-implementation.json automation/claude/phase9-state.json tests/agent_loop/test_phase9b_protocol_assets.py PROJECT.md README.md
git commit -m "docs: bind phase 9b implementation governance"
$G = git rev-parse HEAD
if ((git rev-parse "$G^") -ne $plan_package_commit) { throw 'G must directly follow committed plan package P' }
```

### Task 18: Request and record custody-preparation authority

**Files:**
- Create before the human stop: `reports/phase9b/phase9b_custody_preparation_authority_request.json`
- Create only after Mark's exact response: `reports/phase9b/phase9b_custody_preparation_authority.json`
- Modify only after Mark's response: `automation/claude/phase9-state.json`, `PROJECT.md`, `README.md`

**Interfaces:**
- Produces typed `Phase9BCustodyPreparationAuthority` and capability bound to governance bootstrap `G`, the current cumulative implementation HEAD `S`, exact canonical input root, literal declared relative input paths, SPY/15min, `[2021-01-04, 2025-08-01)`, calendar/provenance/adjustment attestations, expiry, and only `CUSTODY_PREFLIGHT`, `CUSTODY_MANIFEST_VALIDATE`, `CUSTODY_OPEN_RAW`, `CUSTODY_SEAL_MANIFEST`, and `REVIEW_IMPLEMENTATION`.
- Explicitly withholds strategy construction, runner/subprocess/cache/trial-ledger/report operations, backtests, development execution, consumed/reserved data, network, credentials, broker, Gate A/B, paper, live, and strategy enablement.
- Produces custody-authority commit `C`; `C^` is the last Task 1-16 implementation commit `S`. No raw input path is opened, statted, resolved, hashed, or parsed before `C` exists.

- [ ] **Step 1: Prove custody authority and manifest are absent**

Run: `python -c "from pathlib import Path; assert not Path('reports/phase9b/phase9b_custody_preparation_authority.json').exists(); assert not Path('reports/phase9b/phase9b_development_dataset_manifest.json').exists()"`

Expected: PASS without inspecting `data/` or any proposed input path.

- [ ] **Step 2: Create the exact custody request without input inspection**

```python
def create_custody_request(
    *, input_root_from_human: str,
    relative_inputs_from_human: tuple[str, ...],
    expires_at_utc_from_human: datetime,
) -> Phase9BCustodyPreparationAuthorityRequest:
    policy_raw = subprocess.run(
        ["git", "show", "HEAD:config/phase9b_spy_redesign.yaml"],
        check=True, capture_output=True,
    ).stdout
    request = Phase9BCustodyPreparationAuthorityRequest(
        schema_version=1,
        governance_bootstrap_commit=G,
        implementation_head_before_custody=git_output("rev-parse", "HEAD"),
        policy_sha256=hashlib.sha256(policy_raw).hexdigest(),
        input_root=input_root_from_human,
        declared_relative_inputs=relative_inputs_from_human,
        expires_at_utc=expires_at_utc_from_human,
        symbol="SPY", timeframe="15min",
        development_start="2021-01-04T00:00:00Z",
        development_end="2025-08-01T00:00:00Z",
        requested_operations=(
            "CUSTODY_PREFLIGHT", "CUSTODY_MANIFEST_VALIDATE",
            "CUSTODY_OPEN_RAW", "CUSTODY_SEAL_MANIFEST", "REVIEW_IMPLEMENTATION",
        ),
        withheld=(
            "strategy", "runner", "subprocess", "cache", "trial-ledger", "report",
            "backtest", "development-execution", "consumed-holdout", "reserved-data",
            "network", "credentials", "broker", "Gate A", "Gate B", "paper", "live",
            "strategy-enablement",
        ),
    )
    write_canonical_once(
        Path("reports/phase9b/phase9b_custody_preparation_authority_request.json"), request
    )
    return request
```

The three function arguments are copied verbatim from Mark's custody decision; request construction treats paths as strings and performs no filesystem operation. Empty paths, absolute child paths, traversal components, URLs, UNC paths, duplicate relative paths, or a nonfuture UTC expiry are rejected syntactically before request creation.

- [ ] **Step 3: Stop for Mark's exact custody-preparation response**

Ask Mark to authorize only the request's literal custody operations and files. Do not inspect paths, open data, create a manifest, run tests/backtests, or continue on silence, a changed scope, or any response other than exact `yes`.

- [ ] **Step 4: Create and verify the custody-only authority after the actual response**

```python
def record_custody_authority(
    *, request: Phase9BCustodyPreparationAuthorityRequest,
    user_reply_verbatim: str,
) -> Phase9BDevelopmentDataCapability:
    if user_reply_verbatim != "yes":
        raise Phase9BDataError("BLOCKED_AUTHORITY", "exact custody reply was not yes")
    authority = Phase9BCustodyPreparationAuthority(
        request_sha256=hashlib.sha256(canonical_phase9b_json(request)).hexdigest(),
        context=request.to_authority_context(), authority_kind="CUSTODY_PREPARATION",
        allowed_operations=request.requested_operations, user_reply_verbatim="yes",
        status="AUTHORIZED", expires_at_utc=request.expires_at_utc,
        gate_a=False, gate_b=False, paper=False, live=False,
    )
    raw = canonical_phase9b_json(authority)
    write_once(Path("reports/phase9b/phase9b_custody_preparation_authority.json"), raw)
    capability = Phase9BDevelopmentDataCapability(
        raw_authority_bytes=raw, expected_artifact_sha256=hashlib.sha256(raw).hexdigest()
    )
    require_development_data_authority(
        capability, authority.context, Phase9BOperation.CUSTODY_PREFLIGHT
    )
    return capability
```

- [ ] **Step 5: Commit custody governance as `C` and stop before data access**

```powershell
$S = git rev-parse HEAD
git add reports/phase9b/phase9b_custody_preparation_authority_request.json reports/phase9b/phase9b_custody_preparation_authority.json automation/claude/phase9-state.json PROJECT.md README.md
git commit -m "docs: authorize phase 9b custody preparation"
$C = git rev-parse HEAD
if ((git rev-parse "$C^") -ne $S) { throw 'custody commit C must directly follow implementation head S' }
```

Expected: `C` contains authority/governance only. Development execution remains false and no dataset manifest or run artifact exists.

### Task 19: Seal the custody-authorized development dataset manifest

**Files:**
- Create exactly: `reports/phase9b/phase9b_development_dataset_manifest.json`
- Do not create run stores, trial ledgers, selections, metrics, or any of the 16 development evidence files.

**Interfaces:**
- Consumes the exact custody capability from Task 18 and `seal_phase9b_dataset_manifest` from Task 2.
- Produces manifest-seal commit `M` with `M^ == C`. Task 20 designates this same committed tree as implementation candidate `I`, so `I == M`; this is one OID with two explicitly recorded roles, not two commits.

- [ ] **Step 1: Run the no-manifest RED check**

Run: `python -c "from pathlib import Path; assert Path('reports/phase9b/phase9b_development_dataset_manifest.json').is_file()"`

Expected: FAIL with `AssertionError`; no manifest is presumed.

- [ ] **Step 2: Seal custody bytes without executing a strategy or backtest**

Run:

```powershell
$CUSTODY_SHA256 = (Get-FileHash -Algorithm SHA256 reports/phase9b/phase9b_custody_preparation_authority.json).Hash.ToLowerInvariant()
python scripts/run_phase9b.py custody-seal --authority reports/phase9b/phase9b_custody_preparation_authority.json --authority-sha256 $CUSTODY_SHA256 --policy config/phase9b_spy_redesign.yaml --output-manifest reports/phase9b/phase9b_development_dataset_manifest.json
```

Expected: exit 0 after opening only the custody authority's literal input files once; no subprocess runner, strategy, signal, order, fill, cache, trial ledger, or development evidence output is created.

- [ ] **Step 3: Verify the canonical manifest and custody binding**

```python
raw = Path("reports/phase9b/phase9b_development_dataset_manifest.json").read_bytes()
custody_raw = Path("reports/phase9b/phase9b_custody_preparation_authority.json").read_bytes()
manifest = Phase9BDatasetManifest.model_validate(strict_json_loads(raw))
assert raw == canonical_phase9b_json(manifest)
assert manifest.custody_authority_sha256 == hashlib.sha256(custody_raw).hexdigest()
assert manifest.symbol == "SPY" and manifest.timeframe == "15min"
assert manifest.start == utc("2021-01-04T00:00:00Z")
assert manifest.end == utc("2025-08-01T00:00:00Z")
assert tuple(item.relative_path for item in manifest.files) == manifest.allowed_relative_paths
assert all(item.content_sha256 and item.byte_length > 0 and item.row_count > 0 for item in manifest.files)
assert manifest.coverage.unexpected_missing_count == 0
```

- [ ] **Step 4: Commit the literal manifest as `M`**

```powershell
git add reports/phase9b/phase9b_development_dataset_manifest.json
git commit -m "docs: seal phase 9b development custody manifest"
$M = git rev-parse HEAD
if ((git rev-parse "$M^") -ne $C) { throw 'manifest commit M must directly follow custody commit C' }
```

- [ ] **Step 5: Stop with execution still unauthorized**

Confirm state still records `development_data_execution_authorized=false`, all Gate/trading flags false, and none of the 16 development evidence paths exists. Do not run preflight, strategies, backtests, or Task 22 (Execute the authorized development protocol exactly once) until Task 21 (Request and record exact human development-execution authority) records separate execution authority.

### Task 20: Define the cumulative implementation candidate and produce its gate audit

**Files:**
- Create after the implementation commit: `reports/phase9b/phase9b_implementation_gate_audit.json`
- Create after independent implementation review: `reports/phase9b/phase9b_implementation_codex_review.json`
- Do not modify source/test/config after recording implementation candidate `I`.

**Interfaces:**
- Produces external variables `I = git rev-parse HEAD`, `I_TREE = git rev-parse "$I^{tree}"`, implementation-path blob manifest, engine closure, policy hash, plan hash, and exact gate evidence.
- The two reports bind `I`; they are not contained in `I` and do not claim the commit that will later contain them.
- Consumes typed `CapturedGateResult` and `PytestSummary(passed, failed, skipped, xfailed, xpassed, errors)` from Task 14. `require_accepted_gate_result()` fails closed unless every pytest count is present and exactly matches the manifest baseline, exit code is zero, and failed/errors/xpassed are zero; non-pytest gates require explicit null counts.

- [ ] **Step 1: Run RED milestone check before the reports exist**

Run: `python -c "from pathlib import Path; assert Path('reports/phase9b/phase9b_implementation_gate_audit.json').is_file()"`

Expected: FAIL with `AssertionError`; this proves no gate result is being presumed.

- [ ] **Step 2: Verify cumulative scope and designate the already committed candidate `I`**

```powershell
$manifest = Get-Content -Raw automation/manifests/phase-9b-implementation.json | ConvertFrom-Json
$approval = Get-Content -Raw reports/phase9b/phase9b_plan_approval.json | ConvertFrom-Json
$P = $approval.plan_package_commit
$tracked = @(git status --porcelain=v1 --untracked-files=no)
if ($tracked.Count -ne 0) { throw 'tracked worktree or index is not clean before candidate designation' }
git diff --quiet
if ($LASTEXITCODE -ne 0) { throw 'unstaged tracked drift exists' }
git diff --cached --quiet
if ($LASTEXITCODE -ne 0) { throw 'staged drift exists' }
$changed = @(git diff --name-only $P HEAD | Sort-Object)
$required = @($manifest.allowed_paths | Sort-Object)
if (Compare-Object $required $changed) { throw 'cumulative P..HEAD path set differs from literal candidate allowlist' }
$outside = @($changed | Where-Object { $_ -notin $required })
if ($outside.Count -ne 0) { throw 'outside candidate path detected' }
foreach ($forbidden in $manifest.forbidden_paths) {
    if ($changed | Where-Object { $_ -eq $forbidden -or $_.StartsWith($forbidden) }) {
        throw "forbidden candidate path detected: $forbidden"
    }
}
$M = git rev-parse HEAD
$I = $M
$I_TREE = git rev-parse "$I^{tree}"
```

Expected: tracked/index state is clean; cumulative `P..I` paths equal the literal candidate allowlist; no forbidden/outside path exists; `I == M`; no new commit is created, no file is staged, and `I` is never amended.

- [ ] **Step 3: Load the committed pytest-summary baseline and pre-gate repository state**

```python
manifest = strict_json_loads(Path("automation/manifests/phase-9b-implementation.json").read_bytes())
pytest_summary_baseline = {
    name: PytestSummary.model_validate(value)
    for name, value in manifest["pytest_summary_baseline"].items()
}


pre_gate_head = git_bytes("rev-parse", "HEAD")
pre_gate_tree = git_bytes("rev-parse", "HEAD^{tree}")
pre_gate_tracked_status = git_bytes("status", "--porcelain=v1", "--untracked-files=no")
pre_gate_index_diff = git_bytes("diff", "--cached", "--binary")
pre_gate_worktree_diff = git_bytes("diff", "--binary")
if pre_gate_head.strip().decode() != I or pre_gate_tracked_status or pre_gate_index_diff or pre_gate_worktree_diff:
    raise RuntimeError("candidate must be clean before gate capture")
pre_gate_state = Phase9BGateBoundaryState(
    head=pre_gate_head, tree=pre_gate_tree, tracked_status=pre_gate_tracked_status,
    index_diff=pre_gate_index_diff, worktree_diff=pre_gate_worktree_diff,
)
```

- [ ] **Step 4: Rerun the exact gates at `I` and build typed gate/review records**

```python
gate_commands = build_phase9b_gate_commands(sys.executable, tuple(manifest["allowed_paths"]))
if git_output("rev-parse", "HEAD") != I:
    raise RuntimeError("gate capture must run at implementation candidate I")
captured: list[CapturedGateResult] = []
for command in gate_commands:
    result = capture_gate_command(command, REPO_ROOT)
    require_accepted_gate_result(
        result,
        pytest_summary_baseline[command.name] if command.is_pytest else None,
    )
    captured.append(result)
post_gate_head = git_bytes("rev-parse", "HEAD")
post_gate_tree = git_bytes("rev-parse", "HEAD^{tree}")
post_gate_tracked_status = git_bytes("status", "--porcelain=v1", "--untracked-files=no")
post_gate_index_diff = git_bytes("diff", "--cached", "--binary")
post_gate_worktree_diff = git_bytes("diff", "--binary")
post_gate_state = Phase9BGateBoundaryState(
    head=post_gate_head, tree=post_gate_tree, tracked_status=post_gate_tracked_status,
    index_diff=post_gate_index_diff, worktree_diff=post_gate_worktree_diff,
)
require_gate_boundary_unchanged(pre_gate_state, post_gate_state)

def committed_blob_binding(commit: str, path: str) -> dict[str, str | int]:
    raw = subprocess.run(["git", "show", f"{commit}:{path}"], check=True, capture_output=True).stdout
    return {"path": path, "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}

implementation_bindings = tuple(
    committed_blob_binding(I, path) for path in manifest["allowed_paths"]
)
policy_binding = committed_blob_binding(I, "config/phase9b_spy_redesign.yaml")
plan_binding = committed_blob_binding(
    I, "docs/superpowers/plans/2026-09-26-phase-9b-spy-redesign-validation-plan.md"
)
gate = Phase9BGateAudit(
    implementation_candidate_commit=I,
    implementation_candidate_tree=I_TREE,
    authority_record_commit=None,
    command_results=tuple(captured),
    implementation_blob_manifest=implementation_bindings,
    frozen_engine_identity="3f6dd377780a7874820aabe21421d35250e6e964059143fa9e306264404d54bb",
    policy_sha256=str(policy_binding["sha256"]),
    policy_bytes=int(policy_binding["bytes"]),
    plan_sha256=str(plan_binding["sha256"]),
    plan_bytes=int(plan_binding["bytes"]),
    pre_gate_head_sha256=hashlib.sha256(pre_gate_head).hexdigest(),
    pre_gate_head_bytes=len(pre_gate_head),
    pre_gate_tree_sha256=hashlib.sha256(pre_gate_tree).hexdigest(),
    pre_gate_tree_bytes=len(pre_gate_tree),
    pre_gate_tracked_status_sha256=hashlib.sha256(pre_gate_tracked_status).hexdigest(),
    pre_gate_tracked_status_bytes=len(pre_gate_tracked_status),
    pre_gate_index_diff_sha256=hashlib.sha256(pre_gate_index_diff).hexdigest(),
    pre_gate_index_diff_bytes=len(pre_gate_index_diff),
    pre_gate_worktree_diff_sha256=hashlib.sha256(pre_gate_worktree_diff).hexdigest(),
    pre_gate_worktree_diff_bytes=len(pre_gate_worktree_diff),
    post_gate_state_equal=True,
    all_commands_exit_zero=True,
)
write_canonical_once(Path("reports/phase9b/phase9b_implementation_gate_audit.json"), gate)
```

A fresh Codex Extra High reviewer receives `I`, the literal `implementation_bindings`, and the gate-audit path. The reviewer reads committed blobs at `I`, checks the five Review Focus tests, the full nine-case authority matrix at each owner, raw-byte cases, capital boundaries, no outer leakage, and canonical vocabulary, then writes `Phase9BImplementationReview(schema_version=1, implementation_candidate_commit=I, gate_audit_sha256, reviewed_blob_manifest=implementation_bindings, findings=tuple[Phase9BReviewFinding, ...], verdict)` to `reports/phase9b/phase9b_implementation_codex_review.json`. `verdict` is `APPROVE` only when no Critical or Important finding exists. The Task 14 `verify_implementation_review` implementation rejects duplicate keys, noncanonical bytes, a different `I`, a different gate digest/blob manifest, an invalid verdict, or blocking findings. Any Critical/Important finding requires a new implementation commit and a new `I`; never amend or relabel the old one.

```python
verified_implementation_review = verify_implementation_review(
    authority=custody_capability,
    authority_context=custody_authority.context,
    review_path=Path("reports/phase9b/phase9b_implementation_codex_review.json"),
    gate_path=Path("reports/phase9b/phase9b_implementation_gate_audit.json"),
    expected_candidate=I,
    expected_blob_manifest=implementation_bindings,
    read_bytes=Path.read_bytes,
)
assert verified_implementation_review.verdict == "APPROVE"
```

- [ ] **Step 5: Run GREEN authenticated review and milestone checks**

Run: `python -m pytest tests/backtest/test_phase9b_report.py -q && python -c "from pathlib import Path; assert all(Path(p).is_file() for p in ('reports/phase9b/phase9b_implementation_gate_audit.json','reports/phase9b/phase9b_implementation_codex_review.json'))"`

Expected: PASS. Do not commit these reports yet; Task 24 (Create predecessor-bound evidence and audit-ready commits) places them in evidence commit `E` after development evidence exists.

### Task 21: Request and record exact human development-execution authority

**Files:**
- Create request before the stop: `reports/phase9b/phase9b_development_data_authority_request.json`
- Create only after Mark's exact response: `reports/phase9b/phase9b_development_data_authority.json`
- Modify only after Mark's response: `automation/claude/phase9-state.json`, `PROJECT.md`

**Interfaces:**
- Request binds prior `I`, `I_TREE`, plan/policy/engine/dataset-manifest hashes, exact canonical input/output roots, allowed operations, custody attestation, and all withheld authorities.
- Authority bytes strict-parse as `Phase9BDevelopmentDataAuthority`; their SHA-256 becomes `expected_artifact_sha256` in `Phase9BDevelopmentDataCapability`.
- Produces authority-record commit `H` with `H^ == I`; `H` contains the execution request/authority and governance status only, with zero implementation or sealed-manifest drift.

- [ ] **Step 1: Prove authority is absent and all library boundaries fail closed**

Run: `python scripts/run_phase9b.py preflight --authority reports/phase9b/phase9b_development_data_authority.json --authority-sha256 0000000000000000000000000000000000000000000000000000000000000000 --policy config/phase9b_spy_redesign.yaml --dataset-manifest reports/phase9b/phase9b_development_dataset_manifest.json --input-root data/phase9b-spy-redesign-v1/input --output-root data/phase9b-spy-redesign-v1/runs --evidence-root reports/phase9b/development-v1`

Expected: FAIL with `BLOCKED_AUTHORITY` before the manifest or input root is opened.

- [ ] **Step 2: Write the exact request record**

```python
dataset_manifest_path = Path("reports/phase9b/phase9b_development_dataset_manifest.json")
dataset_manifest_bytes = dataset_manifest_path.read_bytes()
custody_authority_bytes = Path("reports/phase9b/phase9b_custody_preparation_authority.json").read_bytes()
custody_authority = Phase9BCustodyPreparationAuthority.model_validate(
    strict_json_loads(custody_authority_bytes)
)
plan_approval = load_verified_plan_approval(
    Path("reports/phase9b/phase9b_plan_approval.json"),
    expected_package_commit=manifest["baseline_commit"],
)
request = Phase9BDevelopmentDataAuthorityRequest(
    implementation_candidate_commit=I,
    implementation_candidate_tree=I_TREE,
    plan_package_commit=plan_approval.plan_package_commit,
    plan_sha256=gate.plan_sha256,
    policy_sha256=gate.policy_sha256,
    engine_sha256=gate.frozen_engine_identity,
    dataset_manifest_sha256=hashlib.sha256(dataset_manifest_bytes).hexdigest(),
    dataset_manifest_bytes=len(dataset_manifest_bytes),
    custody_authority_sha256=hashlib.sha256(custody_authority_bytes).hexdigest(),
    custody_manifest_commit=I,
    input_root=custody_authority.context.input_root,
    output_root="data/phase9b-spy-redesign-v1/runs",
    evidence_root="reports/phase9b/development-v1",
    allowed_operations=(
        "CUSTODY_PREFLIGHT", "CUSTODY_MANIFEST_VALIDATE", "PREFLIGHT", "SEAL",
        "RUN_INNER", "SEAL_SELECTIONS", "RUN_OUTER",
        "REPORT", "LEDGER_APPEND", "RECEIPT_READ", "RECEIPT_BOUND_FILES",
        "CACHE_READ", "RUN", "REVIEW_EVIDENCE",
    ),
    withheld=(
        "custody-scope-change", "network", "credentials", "broker",
        "consumed-holdout", "reserved-data", "Gate A", "Gate B", "paper", "live",
        "strategy-enablement",
    ),
)
write_canonical_once(Path("reports/phase9b/phase9b_development_data_authority_request.json"), request)
```

- [ ] **Step 3: Stop for Mark's exact response**

Ask Mark to authorize only the request's exact local development-execution operations and sealed bindings. Do not create an authority artifact, change state to authorized, reopen raw data, run a backtest, or continue to Task 22 (Execute the authorized development protocol exactly once) without his actual response. A refusal or changed scope produces a new request; silence is not approval.

- [ ] **Step 4: After actual approval, create and verify the typed authority record**

```python
def record_development_authority(
    *, request: Phase9BDevelopmentDataAuthorityRequest, user_reply_verbatim: str,
) -> Phase9BDevelopmentDataCapability:
    if user_reply_verbatim != "yes":
        raise Phase9BDataError("BLOCKED_AUTHORITY", "exact human authorization reply was not yes")
    authority = Phase9BDevelopmentDataAuthority.from_human_response(
        request=request, user_reply_verbatim=user_reply_verbatim, status="AUTHORIZED",
        gate_a=False, paper=False, live=False,
    )
    raw = canonical_phase9b_json(authority)
    write_once(Path("reports/phase9b/phase9b_development_data_authority.json"), raw)
    capability = Phase9BDevelopmentDataCapability(
        raw_authority_bytes=raw,
        expected_artifact_sha256=hashlib.sha256(raw).hexdigest(),
    )
    require_development_data_authority(capability, authority.context, Phase9BOperation.PREFLIGHT)
    return capability
```

`user_reply_verbatim` is the actual message received in Step 3 and is passed unchanged; it is not inferred from silence, plan approval, or the earlier specification reply.

- [ ] **Step 5: Run GREEN authority check and commit the human record**

Run:

```powershell
$AUTHORITY_SHA256 = (Get-FileHash -Algorithm SHA256 reports/phase9b/phase9b_development_data_authority.json).Hash.ToLowerInvariant()
python scripts/run_phase9b.py preflight --authority reports/phase9b/phase9b_development_data_authority.json --authority-sha256 $AUTHORITY_SHA256 --policy config/phase9b_spy_redesign.yaml --dataset-manifest reports/phase9b/phase9b_development_dataset_manifest.json --input-root data/phase9b-spy-redesign-v1/input --output-root data/phase9b-spy-redesign-v1/runs --evidence-root reports/phase9b/development-v1
```

Expected: PASS preflight only; zero strategy runs and zero output receipts.

```bash
git add reports/phase9b/phase9b_development_data_authority_request.json reports/phase9b/phase9b_development_data_authority.json automation/claude/phase9-state.json PROJECT.md
git commit -m "docs: record phase 9b development data authority"
$H = git rev-parse HEAD
if ((git rev-parse "$H^") -ne $I) { throw 'authority commit H must have implementation candidate I as parent' }
if (git diff --name-only $I $H -- src tests config scripts automation/manifests) { throw 'authority commit changed implementation paths' }
```

### Task 22: Execute the authorized development protocol exactly once

**Files:**
- Create local ignored run store: `data/phase9b-spy-redesign-v1/runs/{semantic_run_digest}/`, with every concrete digest/path enumerated in the sealed run index before the corresponding run.
- Create tracked fixed evidence: the 16 literal `reports/phase9b/development-v1/` paths enumerated in Task 14 and Task 17; no wildcard write permission exists.
- Append: authorized trial ledger and immutable attempt records named in the sealed run index

**Interfaces:**
- Consumes the exact execution capability/context from Task 21, sealed manifest from Task 19, and committed implementation candidate `I`; produces `Phase9BInnerSeal`, `Phase9BOuterEvidence`, `Phase9BResearchResult`, and fixed report bytes.

- [ ] **Step 1: Run RED ordering check before execution**

Run: `python scripts/run_phase9b.py report --authority reports/phase9b/phase9b_development_data_authority.json --authority-sha256 $AUTHORITY_SHA256 --policy config/phase9b_spy_redesign.yaml --dataset-manifest reports/phase9b/phase9b_development_dataset_manifest.json --input-root data/phase9b-spy-redesign-v1/input --output-root data/phase9b-spy-redesign-v1/runs --evidence-root reports/phase9b/development-v1`

Expected: FAIL with `INCOMPLETE_EXECUTION: inner selections are not sealed`; no report directory is created.

- [ ] **Step 2: Execute the six exact phases serially under one declared writer**

Run:

```powershell
$common = @('--authority','reports/phase9b/phase9b_development_data_authority.json','--authority-sha256',$AUTHORITY_SHA256,'--policy','config/phase9b_spy_redesign.yaml','--dataset-manifest','reports/phase9b/phase9b_development_dataset_manifest.json','--input-root','data/phase9b-spy-redesign-v1/input','--output-root','data/phase9b-spy-redesign-v1/runs','--evidence-root','reports/phase9b/development-v1')
python scripts/run_phase9b.py preflight @common
python scripts/run_phase9b.py seal @common
python scripts/run_phase9b.py run-inner @common
python scripts/run_phase9b.py seal-selections @common
python scripts/run_phase9b.py run-outer @common
python scripts/run_phase9b.py report @common
```

Expected: each command exits 0 once; all ten family/fold selections seal before the first outer request; every semantic slot is unique; 3x is diagnostic; failures and interruptions remain immutable evidence rather than triggering scope changes.

- [ ] **Step 3: Verify GREEN fixed evidence and exact run accounting**

Run: `python -c "from tradebot.backtest.phase9b_report import verify_published_phase9b_reports; verify_published_phase9b_reports(authority_path='reports/phase9b/phase9b_development_data_authority.json', authority_sha256='$AUTHORITY_SHA256', evidence_root='reports/phase9b/development-v1')"`

Expected: PASS with the exact 16 files, every run-index hash/byte count valid, registry count 19, semantic slots <=1,020, no missing attempted slot, and no raw bars in reports.

- [ ] **Step 4: Stop on interruption or scope mismatch**

Any crash, contamination, authority mismatch, unexpected path, or deterministic defect records `INCOMPLETE_EXECUTION` or the higher-priority class and stops. Do not retry a successful slot, add a candidate, alter parameters/folds/costs, or fabricate a completion marker. No evidence commit occurs until Task 23 (Independently review development evidence and classifications) completes.

### Task 23: Independently review development evidence and classifications

**Files:**
- Create: `reports/phase9b/phase9b_development_evidence_codex_review.json`
- Do not modify implementation or the 16 evidence files.

**Interfaces:**
- Consumes read-only frozen evidence and run store under the CW-A5-F1 audit lock; produces findings-first verdict `APPROVE`, `REVISE`, or `NEEDS_HUMAN` bound to exact hashes.

- [ ] **Step 1: Run RED check before independent review**

Run: `python -c "from pathlib import Path; assert Path('reports/phase9b/phase9b_development_evidence_codex_review.json').is_file()"`

Expected: FAIL with `AssertionError`; evidence is not self-approved.

- [ ] **Step 2: Perform the read-only review**

```python
development_evidence_paths = tuple(
    Path("reports/phase9b/development-v1") / name for name in (
        "authority.json", "protocol.json", "dataset-manifest.json", "candidate-registry.json",
        "trial-ledger-index.json", "folds.json", "inner-selections.json", "environment-closure.json",
        "code-config-closure.json", "run-index.json", "episode-fifo-reconciliation.json",
        "activity-risk-visibility.json", "metrics-neighbors.json", "classifications.json",
        "integrity-reproduction.json", "summary.json",
    )
)
review = independently_review_phase9b_evidence(
    authority=capability,
    authority_context=authority.context,
    implementation_candidate=I,
    authority_sha256=AUTHORITY_SHA256,
    evidence_paths=development_evidence_paths,
    checks=PHASE9B_EVIDENCE_CHECKS,
    read_bytes=Path.read_bytes,
)
write_canonical_once(Path("reports/phase9b/phase9b_development_evidence_codex_review.json"), review)
```

`independently_review_phase9b_evidence` is the read-only reviewer entry defined in Task 14: it strict-parses exactly the tuple above, verifies every declared hash/length and cross-binding, recomputes 19 candidates, 855/165/1,020 ceilings, ten pre-outer selections, per-cost 20/100 floors, PF/drawdown/net/neighbors, episode/FIFO reconciliation, canonical parameter names, and the unchanged historical 30/100 caveat, and returns a typed findings-first review. Its `rerun_commands` and `rerun_results` fields list the exact commands and exit codes actually executed; an empty tuple is explicit when none were rerun.

- [ ] **Step 3: Run GREEN review verification**

Run: `python -c "from pathlib import Path; from tradebot.backtest.phase9b_authority import load_execution_capability; from tradebot.backtest.phase9b_report import verify_development_review, DEVELOPMENT_EVIDENCE_PATHS; capability, context = load_execution_capability(Path('reports/phase9b/phase9b_development_data_authority.json')); verify_development_review(authority=capability, authority_context=context, review_path=Path('reports/phase9b/phase9b_development_evidence_codex_review.json'), evidence_paths=DEVELOPMENT_EVIDENCE_PATHS, expected_candidate='$I', expected_authority_sha256='$AUTHORITY_SHA256', read_bytes=Path.read_bytes)"`

Expected: PASS only for an APPROVE verdict with zero Critical/Important findings and exact evidence hashes. Otherwise stop at the finding owner; do not proceed or re-execute development data without new authority.

### Task 24: Create predecessor-bound evidence and audit-ready commits

**Files:**
- Create: `reports/phase9b/phase9b_evidence_seal.json`
- Include unchanged custody/governance artifacts from Tasks 18-21, the review from Task 23, and the 16 fixed development reports.
- Modify for audit-ready status: `PROJECT.md`, `README.md`, `automation/claude/phase9-state.json`

**Interfaces:**
- Produces evidence commit `E` whose first parent is authority-record commit `H`; `H` has parent implementation candidate `I`. The seal binds prior `I`/`I_TREE`, `H`, engine, policy, plan, authority, all evidence hashes/bytes, and implementation blob manifest.
- Produces audit-ready commit `A` whose first parent is `E`; state inside `A` names prior `I` and `E`, never `A`.

- [ ] **Step 1: Run RED seal verifier before the seal exists**

Run: `python -c "from pathlib import Path; assert Path('reports/phase9b/phase9b_evidence_seal.json').is_file()"`

Expected: FAIL with `AssertionError`.

- [ ] **Step 2: Build the non-self-referential evidence seal**

```python
evidence_paths = (
    Path("reports/phase9b/phase9b_plan_approval.json"),
    Path("reports/phase9b/phase9b_custody_preparation_authority_request.json"),
    Path("reports/phase9b/phase9b_custody_preparation_authority.json"),
    Path("reports/phase9b/phase9b_development_dataset_manifest.json"),
    Path("reports/phase9b/phase9b_implementation_gate_audit.json"),
    Path("reports/phase9b/phase9b_implementation_codex_review.json"),
    Path("reports/phase9b/phase9b_development_data_authority_request.json"),
    Path("reports/phase9b/phase9b_development_data_authority.json"),
    Path("reports/phase9b/phase9b_development_evidence_codex_review.json"),
    Path("reports/phase9b/development-v1/authority.json"),
    Path("reports/phase9b/development-v1/protocol.json"),
    Path("reports/phase9b/development-v1/dataset-manifest.json"),
    Path("reports/phase9b/development-v1/candidate-registry.json"),
    Path("reports/phase9b/development-v1/trial-ledger-index.json"),
    Path("reports/phase9b/development-v1/folds.json"),
    Path("reports/phase9b/development-v1/inner-selections.json"),
    Path("reports/phase9b/development-v1/environment-closure.json"),
    Path("reports/phase9b/development-v1/code-config-closure.json"),
    Path("reports/phase9b/development-v1/run-index.json"),
    Path("reports/phase9b/development-v1/episode-fifo-reconciliation.json"),
    Path("reports/phase9b/development-v1/activity-risk-visibility.json"),
    Path("reports/phase9b/development-v1/metrics-neighbors.json"),
    Path("reports/phase9b/development-v1/classifications.json"),
    Path("reports/phase9b/development-v1/integrity-reproduction.json"),
    Path("reports/phase9b/development-v1/summary.json"),
)
evidence_bindings = tuple(
    {"path": path.as_posix(), "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
    for path in evidence_paths
    for raw in (path.read_bytes(),)
)
seal = Phase9BEvidenceSeal(
    schema_version=1,
    implementation_candidate_commit=I,
    implementation_candidate_tree=I_TREE,
    authority_record_commit=H,
    implementation_blob_manifest=implementation_bindings,
    engine_sha256=gate.frozen_engine_identity,
    policy_sha256=gate.policy_sha256,
    plan_sha256=gate.plan_sha256,
    authority_sha256=AUTHORITY_SHA256,
    evidence_files=evidence_bindings,
    no_containing_commit_claim=True,
)
write_canonical_once("reports/phase9b/phase9b_evidence_seal.json", seal)
```

- [ ] **Step 3: Commit evidence as `E` and record its external identity**

```powershell
git add reports/phase9b/phase9b_implementation_gate_audit.json reports/phase9b/phase9b_implementation_codex_review.json reports/phase9b/phase9b_development_evidence_codex_review.json reports/phase9b/phase9b_evidence_seal.json reports/phase9b/development-v1/authority.json reports/phase9b/development-v1/protocol.json reports/phase9b/development-v1/dataset-manifest.json reports/phase9b/development-v1/candidate-registry.json reports/phase9b/development-v1/trial-ledger-index.json reports/phase9b/development-v1/folds.json reports/phase9b/development-v1/inner-selections.json reports/phase9b/development-v1/environment-closure.json reports/phase9b/development-v1/code-config-closure.json reports/phase9b/development-v1/run-index.json reports/phase9b/development-v1/episode-fifo-reconciliation.json reports/phase9b/development-v1/activity-risk-visibility.json reports/phase9b/development-v1/metrics-neighbors.json reports/phase9b/development-v1/classifications.json reports/phase9b/development-v1/integrity-reproduction.json reports/phase9b/development-v1/summary.json
git commit -m "docs: seal phase 9b development evidence"
$E = git rev-parse HEAD
$E_PARENT = git rev-parse "$E^"
```

Expected: `H^ == I`, `E_PARENT == H`, and `git diff --name-only $I $E -- src tests config scripts automation/manifests` is empty. `phase9b_evidence_seal.json` does not contain `E`.

- [ ] **Step 4: Assemble audit-ready state using only prior identities**

```python
state.phase9b.status = "ready_for_cowork_audit"
state.phase9b.implementation_candidate_commit = I
state.phase9b.implementation_candidate_tree = I_TREE
state.phase9b.authority_record_commit = H
state.phase9b.evidence_commit = E
evidence_seal_raw = Path("reports/phase9b/phase9b_evidence_seal.json").read_bytes()
evidence_seal_sha256 = hashlib.sha256(evidence_seal_raw).hexdigest()
state.phase9b.evidence_seal_sha256 = evidence_seal_sha256
state.phase9b.audit_candidate_identity_source = "external git HEAD supplied after commit"
state.authorizations.gate_a = False
state.authorizations.paper_trading = False
state.authorizations.live_trading = False
```

- [ ] **Step 5: Commit audit-ready governance as `A` and run the GREEN ancestry/no-drift verifier**

```powershell
git add PROJECT.md README.md automation/claude/phase9-state.json
git commit -m "docs: mark phase 9b ready for cowork audit"
$A = git rev-parse HEAD
if ((git rev-parse "$A^") -ne $E) { throw 'A must have E as its parent' }
if (git diff --name-only $I $A -- src tests config scripts automation/manifests) { throw 'post-I implementation drift' }
git diff --exit-code $E $A -- reports/phase9b
git diff --cached --quiet
if ($LASTEXITCODE -ne 0) { throw 'audit-ready index drift' }
git diff --quiet
if ($LASTEXITCODE -ne 0) { throw 'audit-ready working-tree drift' }
if (git status --porcelain=v1 --untracked-files=no) { throw 'audit-ready tracked status drift' }
```

Expected: PASS with `H^ == I`, `E^ == H`, `A^ == E`; implementation blobs at `A` equal `I`; evidence blobs at `A` equal `E`; only audit-ready docs/state differ from `E`; state contains `I`, `H`, and `E` but not `A`. Stop all commits after `A` until Cowork returns.

### Task 25: Request the consolidated Cowork audit and stop

**Files:**
- Cowork-owned future output: `reports/phase9b/phase9b_cowork_audit.json`
- No Codex-owned repository writes while Cowork audits `A`.

**Interfaces:**
- The external request supplies full `A`, `I`, `H`, `E`, seal/evidence hashes, exact comparison commands, and withheld authorities. It does not alter the candidate.

- [ ] **Step 1: Run RED check proving no Cowork verdict exists yet**

Run: `python -c "from pathlib import Path; assert Path('reports/phase9b/phase9b_cowork_audit.json').is_file()"`

Expected: FAIL with `AssertionError`; no verdict is fabricated or carried forward.

- [ ] **Step 2: Run GREEN audit-request readiness check against the exact candidate**

Run:

```powershell
if ((git rev-parse HEAD) -ne $A) { throw 'HEAD drifted after audit-ready commit' }
if ((git rev-parse 'HEAD^') -ne $E) { throw 'evidence parent mismatch' }
if ((git rev-parse "$E^") -ne $H) { throw 'authority parent mismatch' }
if ((git rev-parse "$H^") -ne $I) { throw 'implementation parent mismatch' }
git diff --exit-code $I $A -- src tests config scripts automation/manifests
git diff --exit-code $E $A -- reports/phase9b
git diff --cached --quiet
if ($LASTEXITCODE -ne 0) { throw 'Cowork boundary index drift' }
git diff --quiet
if ($LASTEXITCODE -ne 0) { throw 'Cowork boundary working-tree drift' }
if (git status --porcelain=v1 --untracked-files=no) { throw 'Cowork boundary tracked status drift' }
```

Expected: PASS with clean tracked state and no post-seal implementation/evidence drift.

- [ ] **Step 3: Send the exact Cowork request and stop for a real response**

Request Cowork to audit externally supplied candidate `A`, verify the exact `I -> H -> E -> A` ancestry and blob comparisons, inspect/re-execute gates as declared, and write an append-only verdict bound to `A`. Explicitly withhold future holdout, Gate A, Gate B, Phase 10, paper, live, credentials, network, broker/account/order endpoints, and strategy enablement. Do not create the verdict, change state, commit, or continue to Task 26 (Integrate the actual Cowork verdict and stop at disposition) until Cowork actually responds.

### Task 26: Integrate the actual Cowork verdict and stop at disposition

**Files:**
- Consume Cowork-written: `reports/phase9b/phase9b_cowork_audit.json`
- Modify after verification: `PROJECT.md`, `README.md`, `automation/claude/phase9-state.json`

**Interfaces:**
- Consumes a strict verdict bound to external `A`; produces terminal Phase 9B audit disposition only, never trading authority.

- [ ] **Step 1: Run RED verification until a real bound verdict exists**

Run: `python -c "from pathlib import Path; from tradebot.backtest.phase9b_authority import load_execution_capability; from tradebot.backtest.phase9b_report import verify_cowork_audit; capability, context = load_execution_capability(Path('reports/phase9b/phase9b_development_data_authority.json')); verify_cowork_audit(authority=capability, authority_context=context, audit_path=Path('reports/phase9b/phase9b_cowork_audit.json'), expected_candidate='$A', expected_seal_sha256='$evidence_seal_sha256', read_bytes=Path.read_bytes)"`

Expected before Cowork response: FAIL with missing artifact. Expected for wrong binding or malformed bytes: FAIL with candidate/hash mismatch. Stop in both cases.

- [ ] **Step 2: Verify and classify the actual verdict**

```python
audit = verify_cowork_audit(
    authority=capability, authority_context=authority.context,
    audit_path=Path("reports/phase9b/phase9b_cowork_audit.json"),
    expected_candidate=A, expected_seal_sha256=evidence_seal_sha256,
    read_bytes=Path.read_bytes,
)
if audit.verdict == "APPROVE":
    state.phase9b.status = "cowork_audit_approved_human_disposition_required"
elif audit.verdict in {"REJECT", "APPROVE_WITH_CONDITIONS"}:
    state.phase9b.status = "human_required"
    state.phase9b.next_task = audit.required_remediation_or_decision
else:
    raise Phase9BGovernanceError("unknown Cowork verdict")
state.authorizations.gate_a = False
state.authorizations.paper_trading = False
state.authorizations.live_trading = False
```

- [ ] **Step 3: Run GREEN documentation/state consistency check**

Run: `python -c "from pathlib import Path; from tradebot.backtest.phase9b_authority import load_execution_capability; from tradebot.backtest.phase9b_report import verify_post_audit_state; capability, context = load_execution_capability(Path('reports/phase9b/phase9b_development_data_authority.json')); verify_post_audit_state(authority=capability, authority_context=context, state_path=Path('automation/claude/phase9-state.json'), audit_path=Path('reports/phase9b/phase9b_cowork_audit.json'), expected_candidate='$A', read_bytes=Path.read_bytes)"`

Expected: PASS with the actual verdict, `A` binding, H1/H2 disposition, and every Gate/trading authorization false.

- [ ] **Step 4: Commit the verdict integration as a later commit `V`**

```bash
git add reports/phase9b/phase9b_cowork_audit.json PROJECT.md README.md automation/claude/phase9-state.json
git commit -m "docs: record phase 9b cowork audit verdict"
```

`V` is not the audited candidate; it records Cowork's verdict about prior `A`. An approved audit may report only: both hypotheses rejected and SPY parked; one family development-supported pending a future protocol; two separate supported findings pending a future protocol; or blocked/invalid/incomplete. Future holdout, Gate A, Phase 10, paper, live, strategy enablement, account/order endpoints, credentials, and network remain separate unauthorized decisions. Stop for the required human disposition.

## Plan self-review record

- Spec coverage: Tasks 1-26 map every normative section and traceability row in the approved design; no Phase 9B data or execution action occurs in this plan-writing package.
- Forbidden-marker scan: the implementation instructions contain no deferred blanks, unnamed error handling, or references to unspecified duplicate work.
- Interface consistency: every cross-task type or callable is produced before it is consumed; authority capability/context names are identical at custody, dataset, cache, runner, coordinator, reporter, CLI, and governance boundaries; H1/H2 use only `lifetime_bars`, `neutral_rearm_bars`, `window`, and `entry_threshold`; selectors consume metrics, never activity or outer payloads.
- Review Focus: all five risks are pinned to the exact named owning tests in Tasks 2, 3, 8, 10, 11, 13, 14, and 15; Tasks 20, 24, and 25 consume the already-tested audit boundary contract.
- Boundaries: implementation candidate `I`, authority-record commit `H`, development execution, evidence review/evidence commit `E`, audit-ready commit `A`, Cowork audit, post-audit disposition, Gate A, paper, Gate B, and live are distinct stops. The only canonical chain is `I -> H -> E -> A`; plan review alone authorizes none of those later actions.
