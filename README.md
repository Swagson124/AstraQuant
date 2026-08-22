# AstraQuant Trading Platform

AstraQuant (TradingBot) is a Python 3.11+ autonomous, multi-strategy trading platform using Alpaca
through a broker abstraction. It covers SPY, QQQ, BTC/USD, GLD, and USO.

## Status and safety boundary

Phase 8, the deterministic backtesting framework, is complete. The audited tag
`phase-8-complete` points to `5d036f951f939801b6fdcce34221e776ccb16a92`; the post-audit head is
`469031ae2328eaf77cc0351dbf91196b6ccc4228`. Phase 9 Packet A/B implementation is green on
`codex/phase-9`, but the 2026-08-22 consolidated Cowork audit rejected the handoff. Task 8's real
historical execution and frozen evidence remain incomplete and require explicit read-only data
authorization plus an exact BTC venue before Phase 9 can be resealed.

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
directory. It must not contact Alpaca or any broker. The validation CLI will land in Phase 9;
`scripts/run_validation.py` does not exist yet.

```text
python scripts/run_backtest.py --config <backtest.yaml> --data <bars.jsonl> [more-bars.jsonl ...] --output <artifact-directory> [--runtime-config-dir <config-directory>]
```

Use only local paths for `--config`, `--data`, `--output`, and the optional
`--runtime-config-dir`. Paper and live command invocation is intentionally not documented because
neither mode is authorized.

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
