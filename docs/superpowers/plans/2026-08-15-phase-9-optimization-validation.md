# Phase 9 Optimization and Validation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use
> checkbox syntax for tracking.

**Goal:** Produce deterministic, auditable per-strategy walk-forward evidence and stop at
ready_for_cowork_audit without authorizing Gate A or paper/live trading.

**Architecture:** Extend the Phase 8 backtest package with strict validation models, dataset and fold
authority, asset-aware costs, and a process-isolated resumable scheduler. Every authoritative result
continues to use run_backtest and the shared event-driven risk/admission/execution path; bounded
baseline-first search reduces compute without consulting outer OOS or holdout evidence early.

**Tech Stack:** Python 3.11+, Pydantic v2, Decimal, YAML, pathlib, hashlib, concurrent.futures,
subprocess, pytest, Ruff, Black, Semgrep, canonical JSON/JSONL.

**Spec:** docs/superpowers/specs/2026-08-15-phase-9-optimization-validation-design.md

## Global Constraints

- Base commit is 469031ae2328eaf77cc0351dbf91196b6ccc4228 in the isolated phase-9 worktree.
- Only DataFeed and ExecutionHandler vary by mode; authoritative validation uses the existing shared
  EventDrivenEngine and AdmissionExecutionGateway.
- Strategies emit Signals only. Every simulated order passes RiskContextService.
- UTC and production session anchoring are preserved.
- Committed strategy YAML remains enabled: false.
- No .env read, credential access, broker mutation, paper/live endpoint, Gate A authorization, or
  Phase 10 transition.
- Every risk/ or execution/ change has same-commit tests.
- Claude Sonnet High is the implementation worker. Codex owns integration, exact review, and gates.
- Full-suite, Semgrep, and Cowork evidence sealing occur at meaningful integration/final boundaries,
  not after every internal step.

## File structure

- config/validation.yaml — frozen Phase 9 policy and finite parameter spaces.
- src/tradebot/backtest/validation_models.py — strict immutable validation DTOs.
- src/tradebot/backtest/dataset.py — dataset manifest construction and verification.
- src/tradebot/backtest/folds.py — deterministic calendar fold planning and scoring windows.
- src/tradebot/backtest/validation_costs.py — per-market cost scenarios.
- src/tradebot/backtest/artifact_reader.py — Phase 8 manifest/payload verification.
- src/tradebot/backtest/validation_runner.py — fold/candidate materialization and subprocess execution.
- src/tradebot/backtest/optimizer.py — baseline-first elimination and bounded selection.
- src/tradebot/backtest/validation_report.py — canonical Phase 9 evidence and verdicts.
- scripts/run_validation.py — local-only CLI.
- automation/manifests/phase-9-packet-a.json — created by Task 1; Claude worker packet for Tasks 2–4.
- automation/manifests/phase-9-packet-b.json — Claude packet for Tasks 5–7.
- automation/claude/phase9-state.json — durable Phase 9 progress.
- tests/backtest/test_validation_*.py — focused unit and integration coverage.
- tests/backtest/test_phase9_e2e.py — all-five synthetic acceptance.
- reports/phase9/*.json — tracked verification/review/verdict evidence.

---

### Task 1: Deterministic Claude packet preparation

**Files:**
- Modify: src/tradebot/automation/context.py
- Modify: src/tradebot/automation/cli.py
- Modify: src/tradebot/automation/supervisor.py
- Modify: src/tradebot/automation/model_runner.py
- Modify: tests/agent_loop/test_cli.py
- Modify: tests/agent_loop/test_model_runner.py
- Create: automation/manifests/phase-9-packet-a.json
- Create: automation/manifests/phase-9-packet-b.json
- Create: automation/claude/phase9-state.json

**Interfaces:**
- Consumes: build_context_packet(repo_root: Path, manifest: SliceManifest) from context.py.
- Produces: CLI prepare-context command and supervisor-owned immutable context packet before
  prepare_claude_call; ClaudeRunner environment always includes CONTEXT_PACKET_MODE=1.

- [x] **Step 1: Write failing CLI and runner tests**

    def test_prepare_context_writes_hash_bound_packet(tmp_path: Path) -> None:
        result = run_cli(tmp_path, "prepare-context", "--manifest", str(MANIFEST))
        assert result.exit_code == 0
        assert (
            tmp_path / ".agent-loop" / SLICE / "context" / MANIFEST_SHA256 / "context.json"
        ).is_file()

    def test_claude_runner_forces_context_packet_mode() -> None:
        env = captured_runner_environment()
        assert env["CONTEXT_PACKET_MODE"] == "1"

- [x] **Step 2: Run the focused tests and confirm they fail**

Run:

    ..\..\.venv\Scripts\python.exe -m pytest tests/agent_loop/test_cli.py tests/agent_loop/test_model_runner.py -q

Expected: failure because prepare-context and injected packet mode do not exist.

- [x] **Step 3: Wire packet preparation and environment injection**

Add prepare-context to the CLI using the existing manifest loader and build_context_packet. Make
supervisor preparation call the same function when the packet is absent and revalidate its manifest
and source hashes immediately before launch. Add exactly:

    child_env = scrub_broker_environment(os.environ)
    child_env["CONTEXT_PACKET_MODE"] = "1"

Do not add network, broker, or credential access.

- [x] **Step 4: Define the two Phase 9 manifests**

Packet A allows only Tasks 2–4 files and focused tests. Packet B allows only Tasks 5–7 files and
focused tests. Both forbid .env, broker SDK modules, paper/live scripts, committed strategy YAML
mutation, and reports outside reports/phase9. Use Claude Sonnet High with no local turn, dollar, or
call-count limit; provider quota is the sole Claude usage stop. Preserve hash-bound evidence,
deterministic gates, independent review, and repeated-identical-finding safety adjudication.

- [x] **Step 5: Verify and commit**

Run focused normal and optimized tests, Ruff, Black, and git diff check. Commit and push:

    git add src/tradebot/automation tests/agent_loop automation/manifests automation/claude/phase9-state.json
    git commit -m "feat(automation): prepare phase 9 context packets"
    git push -u origin codex/phase-9

---

### Task 2: Validation policy and immutable models

**Files:**
- Create: config/validation.yaml
- Create: src/tradebot/backtest/validation_models.py
- Create: tests/backtest/test_validation_models.py
- Modify: tests/test_architecture_boundaries.py

**Interfaces:**
- Produces:
  - load_validation_config(config_dir: Path) -> ValidationConfig
  - ValidationConfig
  - DatasetFileEvidence
  - DatasetManifest
  - ValidationFold
  - ParameterCandidate
  - ValidationRunKey
  - ValidationRunReceipt
  - StrategyTechnicalClassification
  - StrategyValidationVerdict

- [ ] **Step 1: Write strict model tests**

    def test_validation_config_loads_committed_policy() -> None:
        config = load_validation_config(CONFIG_DIR)
        assert config.minimum_training_months == 24
        assert config.minimum_oos_round_trips == 100
        assert config.required_cost_multipliers == (1, 2)

    @pytest.mark.parametrize("unsafe", [True, 1.0, "24", 0, -1])
    def test_training_months_rejects_coercion_and_nonpositive_values(unsafe: object) -> None:
        with pytest.raises(ValidationError):
            ValidationConfig.model_validate(valid_policy() | {"minimum_training_months": unsafe})

- [ ] **Step 2: Confirm RED**

Run:

    ..\..\.venv\Scripts\python.exe -m pytest tests/backtest/test_validation_models.py -q

Expected: import failure for tradebot.backtest.validation_models.

- [ ] **Step 3: Implement exact frozen models and YAML**

Use ConfigDict(frozen=True, extra="forbid"), strict integers/booleans/strings, exact Decimal parsing,
canonical UTC validation, sorted duplicate-free tuples, exact lowercase SHA-256 validation, and
bottom-up reconstruction at public boundaries. Encode the exact spec values and parameter lists.

- [ ] **Step 4: Add purity and optimized-mode tests**

Prove the module imports no broker, Alpaca, environment, network, SQLite, risk, or execution module.
Run the model tests normally and under python -O.

- [ ] **Step 5: Commit**

    git add config/validation.yaml src/tradebot/backtest/validation_models.py tests/backtest/test_validation_models.py tests/test_architecture_boundaries.py
    git commit -m "feat(backtest): define phase 9 validation policy"
    git push

---

### Task 3: Asset-aware costs

**Files:**
- Modify: src/tradebot/backtest/config.py
- Modify: src/tradebot/backtest/costs.py
- Create: src/tradebot/backtest/validation_costs.py
- Modify: tests/backtest/test_config.py
- Modify: tests/backtest/test_costs.py
- Create: tests/backtest/test_validation_costs.py

**Interfaces:**
- Extends CostConfig with commission_bps: CanonicalDecimal = Decimal("0").
- Extends CommissionSchedule to charge notional basis points pessimistically.
- Produces build_cost_scenario(strategy: StrategyConfig, multiplier: int,
  base: BacktestConfig) -> BacktestConfig.

- [ ] **Step 1: Write failing exact-cost tests**

    def test_crypto_low_volume_taker_fee_is_charged_per_side() -> None:
        config = CostConfig(commission_bps=Decimal("25"))
        model = CompositeCostModel.from_cost_config(config)
        assert model.commission(
            price=Decimal("10000"), quantity=Decimal("0.01")
        ) >= Decimal("0.25")

    def test_multiplier_never_reduces_any_cost() -> None:
        one = build_cost_scenario(BTC_CONFIG, 1, BASE)
        two = build_cost_scenario(BTC_CONFIG, 2, BASE)
        assert two.costs.commission_bps == one.costs.commission_bps * 2

- [ ] **Step 2: Confirm RED**

Run:

    ..\..\.venv\Scripts\python.exe -m pytest tests/backtest/test_config.py tests/backtest/test_costs.py tests/backtest/test_validation_costs.py -q

Expected: CostConfig rejects commission_bps and validation_costs is absent.

- [ ] **Step 3: Implement exact pessimistic fee arithmetic**

Reuse tuple/integer exact arithmetic and eight-place pessimistic quantization. Commission basis points
are calculated on executed notional and composed with existing flat/per-unit/minimum commission.
Default zero preserves every Phase 8 artifact and caller.

- [ ] **Step 4: Prove normal/optimized determinism and backward compatibility**

Run all cost/config tests in normal and optimized Python. Assert the committed backtest.yaml still
loads with commission_bps zero and pre-Phase-9 fixed examples remain byte/value identical.

- [ ] **Step 5: Obtain Codex High review, remediate, commit**

Review exact cost semantics and atomic simulator/ledger impact. Add RED/GREEN tests for every
Critical/Important finding, rerun focused gates, then:

    git add src/tradebot/backtest tests/backtest
    git commit -m "feat(backtest): model asset-aware trading fees"
    git push

---

### Task 4: Dataset authority and fold planner

**Files:**
- Create: src/tradebot/backtest/dataset.py
- Create: src/tradebot/backtest/folds.py
- Create: tests/backtest/test_dataset.py
- Create: tests/backtest/test_folds.py

**Interfaces:**
- Produces build_dataset_manifest(paths: tuple[Path, ...], metadata: DatasetMetadata)
  -> DatasetManifest.
- Produces verify_dataset_manifest(manifest: DatasetManifest) -> None.
- Produces plan_walk_forward_folds(manifest: DatasetManifest, config: ValidationConfig)
  -> tuple[ValidationFold, ...].

- [ ] **Step 1: Write failing dataset and fold tests**

    def test_holdout_is_latest_twelve_complete_months() -> None:
        folds = plan_walk_forward_folds(FIVE_YEAR_MANIFEST, VALIDATION_CONFIG)
        assert folds[-1].kind == "final_holdout"
        assert months_between(folds[-1].score_start, folds[-1].score_end) == 12

    def test_checksum_drift_fails_before_fold_planning(tmp_path: Path) -> None:
        manifest = build_manifest(tmp_path)
        mutate_one_byte(manifest.files[0].path)
        with pytest.raises(DatasetIntegrityError):
            verify_dataset_manifest(manifest)

- [ ] **Step 2: Confirm RED**

Run:

    ..\..\.venv\Scripts\python.exe -m pytest tests/backtest/test_dataset.py tests/backtest/test_folds.py -q

Expected: imports fail.

- [ ] **Step 3: Implement local dataset verification**

Read JSONL Bars through ordinary Bar validation. Verify canonical sorting, uniqueness, UTC, symbol,
timeframe, complete months, content hashes, source metadata, USO boundary, and sufficient history.
Never import Alpaca or read .env.

- [ ] **Step 4: Implement deterministic fold planning**

Use calendar-month arithmetic with half-open intervals. Create expanding outer folds only after
24 months and one final 12-month holdout. Prove no overlap, no gap, stable ordering, DST independence,
and identical output under different source paths.

- [ ] **Step 5: Verify and commit Packet A**

Run Tasks 2–4 tests normally and optimized, the backtest neighboring suite, Ruff, Black, and diff
checks. Update phase9-state.json. Commit and push:

    git add src/tradebot/backtest tests/backtest config/validation.yaml automation/claude/phase9-state.json
    git commit -m "feat(backtest): plan authoritative walk-forward datasets"
    git push

---

### Task 5: Artifact verification and resumable subprocess scheduler

**Files:**
- Create: src/tradebot/backtest/artifact_reader.py
- Create: src/tradebot/backtest/validation_runner.py
- Create: tests/backtest/test_artifact_reader.py
- Create: tests/backtest/test_validation_runner.py

**Interfaces:**
- Produces read_verified_backtest_artifacts(run_dir: Path) -> VerifiedBacktestArtifacts.
- Produces build_validation_run_key(...) -> ValidationRunKey.
- Produces ValidationRunner.run(requests: tuple[ValidationRunRequest, ...])
  -> tuple[ValidationRunReceipt, ...].

- [ ] **Step 1: Write failing corruption, cache, and ordering tests**

    def test_corrupted_cached_payload_is_never_reused(tmp_path: Path) -> None:
        receipt = execute_once(tmp_path)
        mutate_one_byte(receipt.run_dir / "metrics.json")
        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(receipt.run_dir)

    def test_completion_order_cannot_change_receipt_order(tmp_path: Path) -> None:
        receipts = runner_with_reversed_completion(tmp_path).run(REQUESTS)
        assert [r.run_key.digest for r in receipts] == sorted(r.run_key.digest for r in receipts)

- [ ] **Step 2: Confirm RED**

Run:

    ..\..\.venv\Scripts\python.exe -m pytest tests/backtest/test_artifact_reader.py tests/backtest/test_validation_runner.py -q

Expected: imports fail.

- [ ] **Step 3: Implement closed artifact verification**

Require the exact manifest schema and closed Phase 8 payload set. Rehash every file, parse with strict
models, reject symlinks/reparse escapes, and return canonical reconstructed values only.

- [ ] **Step 4: Implement process-isolated scheduling**

Materialize fold files and candidate runtime config once. Launch scripts/run_backtest.py with an
explicit scrubbed environment and no shell. Use bounded ProcessPoolExecutor workers. Atomically write
receipts; never retry semantic failures; reuse only fully verified matching run keys.

- [ ] **Step 5: Prove crash resume and commit**

Kill a test worker after one completed receipt, resume, and assert the verified run was not launched
again. Run normal/optimized tests, Ruff, Black, diff checks, then:

    git add src/tradebot/backtest tests/backtest
    git commit -m "feat(backtest): run resumable walk-forward jobs"
    git push

---

### Task 6: Baseline-first optimizer and technical verdicts

**Files:**
- Create: src/tradebot/backtest/optimizer.py
- Create: src/tradebot/backtest/validation_report.py
- Create: tests/backtest/test_optimizer.py
- Create: tests/backtest/test_validation_report.py

**Interfaces:**
- Produces build_one_factor_candidates(strategy: StrategyConfig, policy: ValidationConfig)
  -> tuple[ParameterCandidate, ...].
- Produces select_interaction_candidates(...) -> tuple[ParameterCandidate, ...].
- Produces classify_strategy(evidence: StrategyValidationEvidence) -> StrategyValidationVerdict.
- Produces write_phase9_reports(...) -> tuple[Path, ...].

- [ ] **Step 1: Write failing no-leakage and verdict tests**

    def test_outer_oos_metrics_never_affect_candidate_selection() -> None:
        left = select(research_evidence(outer_oos_profit=Decimal("-1")))
        right = select(research_evidence(outer_oos_profit=Decimal("999999")))
        assert left == right

    def test_eligible_requires_positive_holdout_at_two_times_cost() -> None:
        evidence = eligible_evidence(holdout_two_x_net_profit=Decimal("-0.01"))
        assert classify_strategy(evidence).classification is StrategyTechnicalClassification.PARK

- [ ] **Step 2: Confirm RED**

Run:

    ..\..\.venv\Scripts\python.exe -m pytest tests/backtest/test_optimizer.py tests/backtest/test_validation_report.py -q

Expected: imports fail.

- [ ] **Step 3: Implement bounded baseline-first selection**

Keep committed baseline; one-factor values come from ValidationConfig; choose two stable values per
field by inner-validation net profit, PF, drawdown, distance to baseline, then candidate hash. Cap the
interaction grid at 32. Early elimination cannot inspect outer OOS or holdout fields by type: use a
separate InnerValidationEvidence model that does not contain them.

- [ ] **Step 4: Implement exact classifications and canonical reports**

Apply every eligibility predicate from the spec with complete reason codes. Undefined PF, missing
folds, insufficient trades, risk-control activation, drawdown equality at 10%, or missing neighborhood
evidence cannot become eligible. Write canonical atomic JSON/JSONL sorted by stable identities.

- [ ] **Step 5: Verify and commit**

Run focused normal/optimized tests and property permutations that randomize input ordering. Commit:

    git add src/tradebot/backtest tests/backtest
    git commit -m "feat(backtest): select and classify validated strategies"
    git push

---

### Task 7: CLI and all-five synthetic proof

**Files:**
- Create: scripts/run_validation.py
- Create: tests/backtest/test_phase9_e2e.py
- Modify: tests/test_architecture_boundaries.py
- Modify: automation/claude/phase9-state.json

**Interfaces:**
- CLI:
  - --validation-config
  - --dataset-manifest
  - --runtime-config-dir
  - --backtest-config
  - --output
- Returns exit 0 with the Phase 9 evidence directory; input/integrity failure returns exit 1 with one
  stderr line and no traceback.

- [ ] **Step 1: Write failing synthetic all-five tests**

Build deterministic data where SPY is eligible, QQQ is parked for PF, BTC/USD is parked at 2x costs,
GLD is insufficient evidence, and USO is parked for drawdown. Assert every signal still traverses the
shared engine/risk/gateway path and every verdict reason is exact.

- [ ] **Step 2: Write determinism and refusal tests**

Run identical inputs in different directories and worker completion orders; assert byte-identical
evidence. Refuse URLs, .env, broker modules, paper/live flags, wrong dataset hashes, committed config
mutation, and an already-opened holdout with a changed policy hash.

- [ ] **Step 3: Implement the thin CLI**

Compose Tasks 2–6 only. Do not acquire data or import Alpaca. Print only the result directory.

- [ ] **Step 4: Run Packet B integration gates**

Run all Phase 9 tests normally and optimized, all tests/backtest, the engine/gateway/risk integration
selector, Ruff, Black, and diff checks. Use Claude remediation only for focused concrete failures.

- [ ] **Step 5: Independent Codex High review and commit**

Review no-leakage, cost, cache, subprocess environment, path containment, classification, and
determinism. Remediate Critical/Important findings with RED/GREEN tests. Commit and push:

    git add scripts/run_validation.py src/tradebot/backtest tests/backtest tests/test_architecture_boundaries.py automation/claude/phase9-state.json
    git commit -m "feat(backtest): validate all strategies walk-forward"
    git push

---

### Task 8: Historical execution and evidence sealing

**Files:**
- Create: reports/phase9/validation_protocol.json
- Create: reports/phase9/dataset_manifest.json
- Create: reports/phase9/fold_plan.json
- Create: reports/phase9/candidate_catalog.json
- Create: reports/phase9/run_receipts.jsonl
- Create: reports/phase9/selection_trace.jsonl
- Create: reports/phase9/spy_mean_reversion_verdict.json
- Create: reports/phase9/qqq_mean_reversion_verdict.json
- Create: reports/phase9/btc_momentum_breakout_verdict.json
- Create: reports/phase9/gld_trend_following_verdict.json
- Create: reports/phase9/uso_trend_following_verdict.json
- Create: reports/phase9/phase9_verification_summary.json
- Modify: automation/claude/phase9-state.json

**Interfaces:**
- Consumes only an explicitly authorized, frozen local dataset manifest.
- Produces frozen historical evidence for the final repository candidate.

- [ ] **Step 1: Obtain the human-only data authorization if required**

Present Mark one exact read-only historical-data command, its config/file paths, why credentials are
needed, and the expected manifest/row/date output. Do not proceed with credential access until Mark
confirms. No trading endpoint is used.

- [ ] **Step 2: Freeze and verify the dataset**

Build adjusted SIP equity data and exact-venue BTC data from 2021-01-04 through the last complete
calendar month permitted by the protocol. Verify hashes, gaps, aggregation, coverage, and the
12-month untouched holdout before any candidate run.

- [ ] **Step 3: Execute baseline-first historical validation**

Run all five baselines concurrently. Apply early insufficiency/falsification. Run bounded optimization
only for borderline strategies, 2x costs only for finalists, 3x diagnostic only for selected
candidates, then open the final holdout exactly once.

- [ ] **Step 4: Run final deterministic gates**

Run:

    ..\..\.venv\Scripts\python.exe -m pytest -q
    ..\..\.venv\Scripts\python.exe -O -m pytest <capital-sensitive-selector> -q
    ..\..\.venv\Scripts\ruff.exe check .
    ..\..\.venv\Scripts\black.exe --check .
    git diff --check

Run important-only Semgrep with partial-coverage limitations recorded. Record commands, commit, test
counts, durations, environment, and artifact hashes in phase9_verification_summary.json.

- [ ] **Step 5: Seal and push the historical evidence checkpoint**

Verify every receipt, artifact digest, selection trace, and verdict against the frozen protocol and
dataset manifest. Keep phase9-state.json in progress and commit only the green evidence checkpoint:

    git add automation/claude/phase9-state.json reports/phase9
    git commit -m "test(backtest): seal phase 9 validation evidence"
    git push

---

### Task 9: Repository documentation synchronization and audit-ready closure

**Files:**
- Modify: README.md
- Modify: AGENTS.md
- Modify: CLAUDE.md
- Modify: PROJECT.md
- Modify: SPEC.md (supersession pointer only)
- Modify: config/settings.yaml (data-authority comment only)
- Modify: config/risk.yaml (scope-accurate hypothesis comment only)
- Create: .claude/agents/phase9-implementer.md
- Create: .claude/skills/phase9-runner/SKILL.md
- Modify: .claude/agents/phase8-implementer.md (supersession pointer only)
- Modify: .claude/skills/phase8-runner/SKILL.md (supersession pointer only)
- Modify: docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md (archived-snapshot banner only)
- Modify: docs/architecture/phase7b/EXECUTABLE_PREFLIGHT.md (archived-snapshot banner only)
- Modify: automation/AUTONOMOUS_PROJECT_LOOP.md
- Modify or archive by explicit pointer: automation/claude/phase8-handoff.md
- Modify: automation/claude/phase9-state.json
- Create: reports/phase9/documentation_audit.json
- Create: reports/phase9/phase9_codex_review.json

**Interfaces:**
- Consumes the read-only tracked-document audit and the exact Phase 9 evidence checkpoint.
- Produces one internally consistent public repository and exact candidate ready for Cowork audit.

- [ ] **Step 1: Complete the tracked-document truth audit**

Compare README, contributor/agent guidance, setup and run commands, architecture summaries, current
phase/status claims, automation pointers, and generated-report documentation against the confirmed
Phase 8 head plus the final Phase 9 implementation and evidence. Record every inspected tracked file,
finding, correction, intentional historical document, and no-change decision in canonical
documentation_audit.json. Do not rewrite historical plans merely because they describe past work.

- [ ] **Step 2: Update every confirmed stale repository document**

Replace obsolete Phase 1/7/8-current claims, dead worktree and supervisor pointers, inaccurate model
budgets, missing install/test/backtest/validation commands, and outdated architecture/file-layout
summaries. Make the README an accurate current entry point. Add Phase 9 worker/runner assets, then
mark Phase 8 assets and retained architectural snapshots as superseded without rewriting hash-bound
history. Keep Gate A, paper, and live explicitly unauthorized.

- [ ] **Step 3: Verify all documented commands and references**

Execute non-trading quick-start, test, lint, backtest-help, and validation-help commands in the clean
worktree with its own src path. Resolve every local Markdown path and command target. Refuse any
command that would access credentials, a broker endpoint, paper trading, or live trading.

- [ ] **Step 4: Commit and push the documentation checkpoint**

Run focused documentation/reference checks, Ruff, Black, the affected tests, and git diff check.
Commit and push:

    git add README.md AGENTS.md CLAUDE.md PROJECT.md automation reports/phase9/documentation_audit.json
    git commit -m "docs: synchronize repository for phase 9"
    git push

- [ ] **Step 5: Obtain exact-candidate Codex Ultra approval**

Review the full phase-8-complete..candidate range, all tracked documentation, and every generated
evidence digest. Critical or Important findings return to focused TDD remediation and repeat affected
plus final gates. Write phase9_codex_review.json only after approval binds the exact commit/digest.

- [ ] **Step 6: Bind and push the audit candidate**

Update PROJECT.md status, roadmap, Phase 9 log, per-strategy technical classifications, data/cost
caveats, and explicit statements that Gate A/paper/live remain unauthorized. Set phase9-state.json to
ready_for_cowork_audit with no Cowork verdict file present. Commit and push the exact candidate.

- [ ] **Step 7: Fast-forward the confirmed stable GitHub history**

Before any stable-branch update, fetch origin and prove its current master is an ancestor of the
confirmed local target. Fast-forward confirmed Phase 8 history independently of Phase 9. Keep active
Phase 9 work on codex/phase-9 until Cowork has audited its exact candidate; never force-push.

- [ ] **Step 8: Stop at the genuine external boundary**

Report the exact audit candidate commit and Cowork handoff path. Do not create a Cowork verdict,
enable strategies, authorize Gate A, or begin paper trading. Cowork audit is the next action.

---

## Plan self-review

- Spec coverage: every scope item maps to Tasks 1–9.
- Architecture: authoritative runs only use run_backtest and the shared Phase 8 path.
- Type consistency: all produced public names are defined once and consumed by later tasks.
- Safety: data credentials, Cowork, Gate A, paper, and live are explicit external boundaries.
- Throughput: two Claude packets, baseline-first elimination, process parallelism, cached folds/configs,
  selective cost stress, a concurrent read-only documentation audit, and phase-boundary full gates
  minimize the critical path.
