# AstraQuant Trading Platform

AstraQuant (TradingBot) is a Python 3.11+ autonomous, multi-strategy trading platform using Alpaca
through a broker abstraction. It covers SPY, QQQ, BTC/USD, GLD, and USO.

## Status and safety boundary

Phase 8 remains complete at audited tag `phase-8-complete`
(`5d036f951f939801b6fdcce34221e776ccb16a92`). **Phase 9 and A-5 engineering/audit are complete,
but Gate A is blocked and no paper trading is authorized.** Phase 10 is not started.
The consolidated Phase 9 Cowork audit remains **APPROVED**, bound to candidate
`9979d0fc5422d3622e4a45140cbfa15ff542efde`; its artifact
`reports/phase9/phase9_cowork_audit.json` remains at commit
`f737bd4222d2d0b803d7d5f47c282bfb05bba04b`, SHA-256
`8904cc434a4a286a127f96895c9cd5d4cd094b2e0f7bdc22455056fbdce21fa6`.

Task 8 remains exactly **EXECUTED, EVIDENCE PRESERVED, RESULT INSUFFICIENT FOR GATE A**:
**30 scored round trips vs 100 minimum**, unchanged and unimproved. A-5 closure does not
improve, reinterpret or rescore this result. The 12 historical receipts and 3 terminal records
retain engine identity `f9f52f498e0ae03f8ec1af8a3f6d31ee6802e52f51c9f6d7cfd631e0dffcd174`.

A-5 is **CLOSED / MET / NOT_WAIVED** (`MET_NOT_WAIVED`). Cowork verdict **APPROVE**
binds code candidate `9fc8a09794be21dc1f8bd6fde682c8614d8bbfeb`, engine identity
`3f6dd377780a7874820aabe21421d35250e6e964059143fa9e306264404d54bb`,
evidence commit `c73accb431d2bc6ec0a50a6d7d0e6746eda15f9e` and adjudication commit
`0b893547e6f9d72ff301e0e60a9e76eeb2ad0381`. Adjudication:
`reports/phase9/a5_observability_cowork_adjudication.json`, SHA-256
`ae20894f5047051f7dd95898b63e750a8788a9b88b9dfd5aac4ea926a09dd07f`, 34,876 bytes.
There are 0 Blocking, 0 Critical, 0 Important, 1 Minor and 4 Observations.
The predecessor engine identity remains
`acddf79d8298aaa115874f76b143af4dc4157ce65195568ecc0779fb4eea2b9d`
at `7fbcb39ef3d248b7d75281d4c52c948ed54136b8`; artifact/run-ID schema 4/4 is distinct
from predecessor 3/3 and from historical holdout evidence.

**Phase 9B Task 17 establishes implementation governance before Tasks 1-16.** Mark's exact external
plan-review reply `yes` binds approved package `d8de0f4d5701b891cc504fbfd81a70b5cdd978ec` in
`reports/phase9b/phase9b_plan_approval.json`; the specification commit remains
`e5dfa8142e3bf2c5d4dec89bdd7002da910b186a`. Workflow status is `in_progress`; `next_task` is
`phase9b_synthetic_candidate_review`. Governance commit G must directly follow approved package P
before Tasks 1-16 start in numeric order, followed by Tasks 18-26. PROJECT.md section 101 governs
this milestone. Data access/execution, future holdout, Gate A, Gate B, Phase 10 and paper/live remain
unauthorized. This is not Cowork readiness. See
the [Phase 9B design](docs/superpowers/specs/2026-09-26-phase-9b-spy-redesign-validation-design.md)
and [remediated plan](docs/superpowers/plans/2026-09-26-phase-9b-spy-redesign-validation-plan.md).

The future Git custody chain is exactly `I -> H -> E -> A`: implementation candidate `I`, separate
authority-record commit `H`, evidence commit `E`, and audit-ready commit `A`. Each commit binds only
predecessors; no file claims its own containing commit. Cowork must receive all four identities and
verify `H^ == I`, `E^ == H`, `A^ == E`, zero implementation drift after `I`, and zero evidence
drift from `E` to `A`.

Before that canonical candidate chain, governance bootstrap `G` follows the committed approved-plan
package `P`; implementation Tasks 1-16 end at `S`; a separate human custody-preparation authority is
committed as `C` with `C^ == S`; and manifest-seal commit `M` has `M^ == C` and is designated `I`.
Custody authority permits only literal development-input inspection and manifest sealing. A later,
distinct human execution authority is required for `H`; no raw input opens before `C`, and no run
starts before `H`.

The policy accepts only the complete exact ordered candidate grid and exact ordered instrument
dispositions. One shared canonical constructor binds every excluded partial row identically during
seal and load to its normalized repository-relative path, exact source hash, one-based line and row
identity. Partial rows remain immutable exclusion evidence, never coverage, and every expected
eligible slot still requires a complete bar. Future Task 17 approval recording requires
the actual external response to equal `yes` before any write and records that received value.

The design limits future authorized research to local SPY development data in half-open
`[2021-01-04, 2025-08-01)`. The consumed `[2025-08-01, 2026-08-01)` year is permanently excluded
from training, warm-up, scoring, state reconstruction, calibration, debugging and provider
substitution. All data >=2026-08-01 remains untouched and inaccessible in Phase 9B. QQQ is frozen,
GLD/BTC parked and USO unchanged/disabled. Signal-episode rearming/lifetime and causal detrended
volatility-normalized displacement are separate bounded hypotheses. Neither is implemented here.
The shared engine, risk, sizing, protection and UTC/session contracts remain frozen.

Five chronological nested outer folds use inner-only selection. At each of 1x and 2x costs,
require >=100 completed entry-to-flat episodes per selected strategy procedure, >=20 per fold,
positive net, PF >=1.2, drawdown <10%, profitable neighboring parameters, and zero-inclusive
risk-control visibility with activation behavior proven by synthetic gates. Absence of natural
market-period activations is acceptable and must not incentivize parameter manipulation. 3x is
diagnostic. Existing completed FIFO round-trip reporting stays separate. A-5
counters are diagnostic only; never pool costs, instruments, candidate runs, partial fills or
overlapping folds to inflate the sample. If both bounded hypotheses fail, stop and park SPY.
No automatic combination, expansion, profitability claim or paper-trading date is promised.

Future confirmation requires its own seal, explicit Mark authorization, Cowork execution
adjudication and genuinely untouched data. That protocol must define fresh permitted warm-up and
state rebuilding without bridging the forbidden year. No future holdout access is authorized.
The existing 30 scored round trips vs 100 minimum result is unchanged; Gate A remains blocked.

The original `reports/phase9/a5_observability_gate_audit.json` **FAIL**
(SHA-256 `5f8305d923e046ab32301d3fddac3f99d234c3a2515356f08ae0121d15c25025`) and
`reports/phase9/a5_observability_gate_audit_correction.json`
(SHA-256 `5c96ed7e12007fe7ffea808a61710a50f5cdd52b130d0feec87894f87f40d713`,
`PASS_AFTER_CONCURRENT_EVIDENCE_RECONCILIATION`) must always be cited together.
The FAIL remains immutable and has not been withdrawn; the correction reran no gates.

**CW-A5-F1 (Minor):** Parallel evidence writers in one audited worktree tripped scope.
Future exact-candidate audits must use isolated worktrees or serialized evidence assembly/auditing,
or predeclare every exact concurrent output path. Apply this control before any future holdout
execution adjudication request; never tolerate unexpected paths in general. The prior human
reconciliation/waiver covers only two exact artifacts with bound hashes and byte counts, preserved
in PROJECT.md section 97 and the governance transition. It is not reusable authority or a blanket,
category or time-window exception.

**Cowork limitation:** Cowork did not rerun suites itself: no pytest, Ruff, Black or production
code. Acceptance of 3,143 passed / 3 skipped in both modes rests on the original audit/correction
pair, not Cowork execution. Historical RED/TDD ordering was not independently reproduced.
This governance transition runs no suites.

Option E authority is exhausted. The consumed `2025-08-01..2026-08-01` window cannot be reused
or assigned a new dataset or policy identity. No reuse, extension, reinterpretation, retry, resume,
retroactive completion marker or retrospective historical counters are authorized. A-5 closure
removes only one prerequisite; future holdout execution still requires fresh explicit Mark
authorization and separate Cowork execution adjudication. Any future request relying on this
adjudication must carry the unchanged 30 scored round trips vs 100 minimum result alongside it.
Gate A is blocked; Gate B, paper/live, Phase 10 entry, broker/account/order endpoints,
credentials/network, data access and strategy enablement remain unauthorized. Live trading
additionally requires Mark's explicit in-session confirmation. All strategies remain disabled.
No candidate, strategy, configuration, parameter, fold, window, cost, data or policy-semantic
change is authorized. All seals and historical evidence remain immutable.

Current Phase 9B governance is recorded in `reports/phase9b/phase9b_plan_approval.json`,
`automation/manifests/phase-9b-implementation.json` and PROJECT.md section 101. Earlier design and
plan-review records remain immutable history. A-5 closure remains recorded in
`reports/phase9/a5_observability_governance_transition.json` and section 97. The earlier `reports/phase9/phase9_governance_transition.json`
and historical milestones remain unchanged. This repository is development software, not financial
advice, and no command documented here places paper or live orders.

Claude Sonnet High is the primary programmer for the remaining approved roadmap; Codex owns
orchestration, independent capital/safety review, deterministic gates, and Git integration (see
`CLAUDE.md` and `AGENTS.md`). This role-boundary policy does not authorize Gate A, paper trading, or
live trading.

## Strategies and architecture

- SPY and QQQ mean reversion on 15-minute bars.
- BTC/USD momentum breakout on 1-hour bars.
- GLD and USO trend following on session-anchored 4-hour bars.
- One event-driven path serves backtest, paper, and live modes; only the data feed and execution
  handler implementations change.
- Strategies emit signals only. Every order passes the mandatory risk gate, and broker access is
  available only through `BrokerInterface`.
- The system reconciles broker positions at startup, uses deterministic backtests and artifacts,
  and keeps configuration in YAML with secrets isolated in `.env`.

The initial strategy parameters are hypotheses to validate, not claims of profitability. Phase 9 added historical optimization and validation tooling; its completed governance/evidence
deliverables do not authorize Gate A or enable a strategy.

## Local setup (Windows PowerShell)

From the repository root, create and activate a virtual environment, then install runtime,
development, and editable-package dependencies:

```powershell
git clone https://github.com/Swagson124/AstraQuant.git
Set-Location AstraQuant
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt -r requirements-dev.txt
python -m pip install -e .
```

These local checks and backtests do not require broker credentials. Never commit `.env`, API keys,
generated data, or logs.

## Safe verification

Run the non-trading verification gates from the repository root:

```powershell
python -m pytest -q
ruff check .
black --check .
```

## Local deterministic backtest

The backtest runner consumes local JSONL bar files and writes deterministic artifacts to a local
directory. It must not contact Alpaca or any broker.

```text
python scripts/run_backtest.py --config <backtest.yaml> --data <bars.jsonl> [more-bars.jsonl ...] --output <artifact-directory> [--runtime-config-dir <config-directory>]
```

Use only local paths for `--config`, `--data`, `--output`, and the optional
`--runtime-config-dir`. Paper and live command invocation is intentionally not documented because
neither mode is authorized.

## Local walk-forward validation (Phase 9)

`scripts/run_validation.py` composes the implemented Phase 9 library (dataset/fold planning,
asset-aware costs, the baseline-first optimizer, the resumable subprocess runner, and canonical
report/verdict writers) into a thin, local-only CLI. It never acquires historical data, imports a
broker SDK, reads `.env`, or accepts a paper/live flag; every input is a local path, and a
URL-shaped value is refused before anything is opened.

```text
python scripts/run_validation.py --validation-config <validation.yaml> --dataset-manifest <dataset_manifest.json> --runtime-config-dir <config-directory> --backtest-config <backtest.yaml> --output <evidence-directory>
```

This tooling is implemented, with historical verification recorded in the approved evidence.
Phase 9 governance/evidence deliverables are complete; Task 8 remains insufficient for Gate A.
Phase 9 and A-5 engineering/audit are complete. Mark approved the Phase 9B specification and plan;
Task 17 starts implementation governance, with Tasks 1-16 still pending. The 26 tasks require
authenticated authority at every data/execution/review boundary and use predecessor-only commits.
Task 8 remains 30 scored round trips vs 100 minimum. Raw development-data access remains
unauthorized. Gate A and Gate B remain blocked, Phase 10 has not started, and no paper or live
trading is authorized. Evidence assembly and audit stay serialized; future Claude packets must
be disjoint. The rich Task 17 manifest remains the immutable governance source.
`build_phase9b_slice_manifest(task_id)` derives generic `SliceManifest`-valid packets for Tasks 1-17,
with typed task-specific gates, closed paths and exactly the supervisor's two output artifacts.
Build at the current committed predecessor, freeze the canonical packet for review, and verify
it with `load_verified_phase9b_slice_manifest(path, task_id)` before dispatch. Changed sources,
paths, gates, authority or predecessor invalidate the packet. The generic schema is unchanged;
Tasks 18-26 and all human-only authority/evidence writes remain outside these implementation packets.
The rich source and approval record remain read-only even where the original Task 16/17 text
listed source updates. Packet construction itself grants no execution or data authority.

## Repository map and docs index

```text
config/         YAML settings, risk policy, strategy, and backtest configuration
src/tradebot/   Event-driven engine, feeds, strategies, risk, execution, and reporting
tests/          Pytest suite
scripts/        Local command-line runners, including run_backtest.py
reports/        Machine-readable generated artifacts for downstream review
```

- [`PROJECT.md`](PROJECT.md) — read first; authoritative status, architecture, risk policy, and
  roadmap.
- [`AGENTS.md`](AGENTS.md) — standing repository and automation instructions.
- [`CLAUDE.md`](CLAUDE.md) — provider-quota-only implementation-worker guidance.
- [`SPEC.md`](SPEC.md) — original requirements and strategy hypotheses.
- [`docs/superpowers/specs/2026-09-26-phase-9b-spy-redesign-validation-design.md`](docs/superpowers/specs/2026-09-26-phase-9b-spy-redesign-validation-design.md) — human-approved Phase 9B design.
- [`docs/superpowers/plans/2026-09-26-phase-9b-spy-redesign-validation-plan.md`](docs/superpowers/plans/2026-09-26-phase-9b-spy-redesign-validation-plan.md) — approved 26-task/130-action Phase 9B plan; implementation approval is separate from custody, data and execution authority.
- [`config/`](config/) — configuration files; secrets belong only in `.env`.
- [`src/tradebot/`](src/tradebot/) — application source.
- [`tests/`](tests/) — automated tests.
- [`scripts/`](scripts/) — local utilities and runners.
- [`reports/`](reports/) — generated, machine-readable reports and artifacts.
