# AstraQuant Trading Platform

AstraQuant (TradingBot) is a Python 3.11+ autonomous, multi-strategy trading platform using Alpaca
through a broker abstraction. It covers SPY, QQQ, BTC/USD, GLD, and USO.

## Status and safety boundary

Phase 8, the deterministic backtesting framework, is complete. The audited tag
`phase-8-complete` points to `5d036f951f939801b6fdcce34221e776ccb16a92`; the post-audit head is
`469031ae2328eaf77cc0351dbf91196b6ccc4228`. Phase 9 Packet A/B implementation is green on
`codex/phase-9`, but the 2026-08-22 consolidated Cowork audit rejected the handoff, and Task 8's
real historical execution and frozen evidence remain incomplete. Since then, Option D capital-safety
remediation is complete and pushed at exact commit `bd30fde2e48b624535de39515eb6605ddbad6ac6` (see
`PROJECT.md` §84 for gates and reviews). Mark selected Option E after completed Option D and
authorized requesting Cowork adjudication of one append-only dual-authority supersession record
covering all 15 enumerated holdout run keys, bound to engine identity
`f9f52f498e0ae03f8ec1af8a3f6d31ee6802e52f51c9f6d7cfd631e0dffcd174` and `worker_count: 14` policy,
with no candidate, parameter, fold, window, policy-semantic, or cost changes — see
`reports/phase9/task8_option_e_mark_authorization.json`. Cowork has since independently adjudicated
that request (`reports/phase9/task8_option_e_cowork_adjudication.json`), verifying 10 of 11 required
checks and **rejecting** it on one remediable finding only: no governing artifact yet discloses the
engine-level contamination pathway from in-holdout-window debugging crashes (v6, v7, Option D
fixes). No code change, re-run, or new gate is required — only an evidence subsection and
resubmission; that evidence-only remediation is underway/pending. Supersession implementation and
execution remain unauthorized until Cowork approves the remediated record. Phase 9 is not
`ready_for_cowork_audit` — Cowork approval of the remediated Option E record remains outstanding
before Phase 9 can be resealed.

Gate A, paper trading, and live trading are **not authorized until Task 8 is complete and the Cowork audit is approved**.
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

The initial strategy parameters are hypotheses to validate, not claims of profitability. Phase 9
will add historical optimization and validation tooling; it does not authorize Gate A or enable a
strategy.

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

This tooling is implemented and unit/integration tested, but Task 8's real historical execution
and evidence sealing are not complete (see "Status and safety boundary" above) — no committed
`reports/phase9/` verdict represents a passed validation, and Phase 9 is not audit-ready.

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
