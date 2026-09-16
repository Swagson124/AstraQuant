# AstraQuant Trading Platform

AstraQuant (TradingBot) is a Python 3.11+ autonomous, multi-strategy trading platform using Alpaca
through a broker abstraction. It covers SPY, QQQ, BTC/USD, GLD, and USO.

## Status and safety boundary

Phase 8, the deterministic backtesting framework, is complete. The audited tag
`phase-8-complete` points to `5d036f951f939801b6fdcce34221e776ccb16a92`; the post-audit head is
`469031ae2328eaf77cc0351dbf91196b6ccc4228`. Phase 9 Task 8 is closed at remediation commit
`7fbcb39ef3d248b7d75281d4c52c948ed54136b8` with engine identity
`acddf79d8298aaa115874f76b143af4dc4157ce65195568ecc0779fb4eea2b9d`. Cowork approved that
candidate subject to closure conditions C-A through C-G, and an independent exact-candidate audit
reproduced 2,036 passed and 1 skipped in both normal and optimized modes, with only the expected
optimized warning. Task 8's exact disposition is **EXECUTED, EVIDENCE PRESERVED, RESULT INSUFFICIENT FOR GATE A**. The 12 receipts and 3 terminal records remain bound to predecessor engine identity
`f9f52f498e0ae03f8ec1af8a3f6d31ee6802e52f51c9f6d7cfd631e0dffcd174`; no rerun is authorized.
Phase 9 governance/evidence deliverables are complete. The consolidated Cowork audit is
**APPROVED**, bound to candidate `9979d0fc5422d3622e4a45140cbfa15ff542efde`.
Approval artifact: `reports/phase9/phase9_cowork_audit.json`, at commit
`f737bd4222d2d0b803d7d5f47c282bfb05bba04b`, SHA-256
`8904cc434a4a286a127f96895c9cd5d4cd094b2e0f7bdc22455056fbdce21fa6`.
The result remains **30 scored round trips vs 100 required**; Gate A is not reached.

Mark's standing instruction to continue doing what is necessary to reach paper trading selects the bounded A-5 observability remediation path. The roadmap selection is resolved; it does not authorize Gate A, paper, live, broker/account/order endpoints, credentials/network, data access, holdout reuse/rerun, or future holdout execution.

A-5 is **OPEN and non-downgradeable**. Workflow status `in_progress` applies only to
`phase-9-a5-observability-remediation`, the sole remaining roadmap item through independent
Codex review and Cowork closure. Phase 9 itself is complete; Phase 10 is not started.
The synthetic-only remediation must separately count emitted signals, admitted entries, fills,
open-at-end positions and scored completed round trips, with exact SPY 1.5 sigma and QQQ 1.8 sigma
coverage, pre-score warm-up and a score boundary. A-5 blocks any future holdout execution
adjudication request. Closing it does not make the existing validation result sufficient.

Option E authority is exhausted; no reuse, extension, reinterpretation, retry, resume or retroactive
completion marker is authorized. Future holdout execution requires A-5 closure, fresh explicit Mark
authorization and separate Cowork adjudication. Gate A, paper and live remain **unauthorized**;
live additionally requires Mark's explicit in-session confirmation. No candidate, parameter, fold,
window, cost, data or policy-semantic change is authorized.

Cowork test-execution limitation: Cowork did not execute pytest, Ruff, Black or production code. Its acceptance of the 2,036 passed and 1 skipped normal and optimized results rests on the independent final gate audit at remediation commit 7fbcb39ef3d248b7d75281d4c52c948ed54136b8, with its append-only correction; this transition reruns none of those checks.
The approval and historical evidence remain immutable. Current governance is recorded in
`reports/phase9/phase9_governance_transition.json` and PROJECT.md section 96.
All committed strategies remain disabled. This repository is development software, not financial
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
The sole post-audit roadmap item is bounded A-5 observability remediation through independent
Codex review and Cowork closure. No holdout, Gate A, paper or live authority is created.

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
- [`config/`](config/) — configuration files; secrets belong only in `.env`.
- [`src/tradebot/`](src/tradebot/) — application source.
- [`tests/`](tests/) — automated tests.
- [`scripts/`](scripts/) — local utilities and runners.
- [`reports/`](reports/) — generated, machine-readable reports and artifacts.
