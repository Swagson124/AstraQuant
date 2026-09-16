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
The documentation/evidence payload is at the `ready_for_cowork_audit` boundary pending independent
Codex review and creation of one exact final candidate commit.

Gate A, paper trading, and live trading remain **unauthorized**. A-5 remains open and blocks any
future holdout execution adjudication until the required observability counters and threshold
coverage exist.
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

This tooling is implemented and verified. Task 8 evidence is preserved but insufficient for Gate A;
the Phase 9 documentation/evidence payload is prepared for exact-candidate independent review and
consolidated Cowork audit. This status creates no holdout, Gate A, paper, or live authority.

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
