# Trading Platform

Autonomous, modular, multi-strategy quantitative trading platform. Python + Alpaca Markets.

**Status:** Phase 1 complete — architecture approved 2026-07-17. Next: Phase 2 (environment setup & project foundation). 13-phase roadmap in PROJECT.md.

**WARNING:** Trading involves real financial risk. This system runs in paper-trading mode until strategies pass explicit backtest and paper-trading gates, and live trading requires a documented go decision. Nothing in this repository is financial advice.

## What it does (when complete)

- Trades 5 instruments with 3 strategy types: mean reversion (SPY, QQQ · 15m), momentum breakout (BTC/USD · 1h), trend following (GLD, USO · 4h)
- Centralized risk engine: ATR position sizing, 1% risk per trade, exposure/correlation limits, daily loss limits, drawdown kill switch
- Event-driven engine with one code path for backtesting, paper, and live
- Runs 24/7 on a VPS with auto-restart, broker reconciliation, health monitoring
- Emits daily machine-readable reports consumed by Claude Cowork for morning/evening briefings

## Documentation

- `PROJECT.md` — permanent project memory: decisions, risk policy, roadmap, status. Read this first.
- `CLAUDE.md` — standing instructions for Claude Code (the AI developer).
- `SPEC.md` — full original requirements.

## Stack

Python 3.11+ · Alpaca API (paper first) · SQLite state · pytest · YAML config · systemd deployment (Ubuntu VPS)

Quick start arrives in Phase 2.
