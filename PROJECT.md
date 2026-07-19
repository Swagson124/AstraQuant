# PROJECT.md — Permanent Project Memory

> **Status:** ✅ Phase 5 (Strategy framework) COMPLETE — 2026-07-18. Signal model, Strategy ABC + isolation boundary, config-driven registry with typed parameters, DataFeed abstraction, and the reconciliation startup gate all built and integration-tested end to end. **Phase 6 architecture APPROVED — 2026-07-18** (see §13): exact formulas, indicator mathematics, bar-gating/dedup contract, typed config, and a 7-step implementation sequence for the 5 SPEC.md strategies. **Step 1 COMPLETE — 2026-07-18**: `strategies/errors.py` and `Strategy._advance()` (shared bar-gating gate). **Step 2 COMPLETE — 2026-07-18**: `strategies/indicators.py` (`RollingMeanStd`, `EMA`, `ATR`, `RollingHighLow`, `RollingVolumeAverage`). **Step 3A COMPLETE — 2026-07-18**: typed strategy-parameter validation (`MeanReversionParameters`/`MomentumBreakoutParameters`/`TrendFollowingParameters` field constraints), registration bootstrap deferred to Step 7. **Step 4 COMPLETE — 2026-07-18**: `strategies/mean_reversion.py` (`MeanReversionStrategy`, backs `spy_mean_reversion`/`qqq_mean_reversion`). **Step 5 COMPLETE — 2026-07-19**: `strategies/momentum_breakout.py` (`MomentumBreakoutStrategy`, backs `btc_momentum_breakout`). Step 6 (trend following) requires Mark's separate go-ahead per CLAUDE.md phase discipline.
> **Last updated:** 2026-07-19 (Phase 6 Step 5)
> Both Claude Code and Claude Cowork must read this file before working, and update it after major milestones.

## 1. Vision

An autonomous, modular, multi-strategy quantitative trading platform. Not a script — a professional system that monitors multiple markets, runs strategies suited to market behavior, manages risk automatically, runs 24/7 on a VPS, recovers from failures, and reports daily with minimal manual involvement. It preserves the original successful bot concept (see `SPEC.md`) inside an improved professional architecture.

Guiding principles: capital preservation first; nothing is assumed profitable until proven in backtests and paper trading; every component replaceable without rewriting the system.

## 2. Division of labor

| Who | Does |
|---|---|
| **Claude Code** (run inside this folder) | Architecture implementation, coding, debugging, testing, deployment, Git changes |
| **Claude Cowork** ("Trading Bot" project) | Monitoring, reports, analysis, recurring tasks, performance review, operational assistance, planning/doc updates |
| **Mark** | Decisions, approvals, account/keys management, go/no-go on live trading |

Litmus test: changes files in `src/` or `tests/` → Claude Code. Reads outputs and decides what they mean → Cowork.

## 3. Instruments & strategies

All parameters are **initial targets from the original bot** (full detail in `SPEC.md`) — implemented as YAML config defaults, validated in Phases 8–9, never assumed optimal.

| Symbol | Strategy | Timeframe | Initial parameters | Status |
|---|---|---|---|---|
| SPY | Mean reversion | 15 min | 20-MA, entry at 1.5σ, exit toward mean | Spec'd |
| QQQ | Mean reversion | 15 min | 20-MA, entry at 1.8σ, exit toward mean | Spec'd |
| BTC/USD | Momentum breakout | 1 hour | 20-period high/low, volume > 1.5x avg, 2x ATR trail | Spec'd |
| GLD | Trend following | 4 hour | 50/200 EMA cross, 3x ATR trail | Spec'd |
| USO | Trend following | 4 hour | 50/200 EMA cross, 3x ATR trail | Spec'd |

Implementation-critical notes:

- SPY and QQQ daily returns are ~0.9 correlated — effectively one bet; risk treats them as a combined unit.
- Equities trade ~6.5 regular-session hours/day; a "4-hour" bar on GLD/USO means ~2 session-anchored bars per day. Definition must be identical in backtest and live.
- USO holds oil futures and suffers roll drag (contango); trend results must be validated net of it.
- BTC/USD trades 24/7 via Alpaca Crypto (availability varies by US state — confirm before Phase 10).
- Intraday mean reversion is highly sensitive to spread/slippage; cost modeling is decisive.
- BTC volume confirmation will use Alpaca-venue volume — a small slice of global BTC volume. The signal may behave differently than a bot fed aggregate exchange data; validate, don't assume equivalence.

## 4. Architecture (approved 2026-07-17)

Event-driven pipeline. **One code path** for backtest, paper, and live — only the data feed and execution handler are swapped:

```
DataFeed → [Bar] → Strategies → [Signal] → RiskManager → [Order] → Execution → [Fill] → Portfolio
                                                                          ↘ logs / reports / alerts
```

Decision log:

- **D1 — Single engine for backtest and live.** Eliminates backtest/live divergence, the most common cause of "worked in backtest, failed live."
- **D2 — Strategies are plugins.** Subclass `Strategy`, implement `on_bar()`, emit Signals only. Strategies never size positions and never talk to the broker. New strategies = new file + YAML config, zero engine changes.
- **D3 — Risk is a mandatory gate.** Only the RiskManager converts Signals to sized Orders. It can veto anything. Includes the kill switch. No bypass path exists.
- **D4 — Broker abstraction.** All broker access through `BrokerInterface`; `AlpacaBroker` first, others (e.g. IBKR) addable later.
- **D5 — Crash-safe state.** Local SQLite journal + reconciliation against the broker on every startup. The broker is the source of truth for positions. Automated recovery = systemd auto-restart + reconciliation.
- **D6 — Time discipline.** UTC internally everywhere; market-calendar-aware clock (equities RTH, crypto 24/7).
- **D7 — Built for observation.** Structured JSON logs; a `reports/` directory of machine-readable daily outputs that Claude Cowork consumes to produce morning/evening reports.
- **D8 — Config-driven.** All parameters in YAML under `config/`; secrets only in `.env` (gitignored); nothing hardcoded.
- **D9 — Idempotent orders.** Deterministic client order IDs so retries after network errors can never double a position.

## 5. Target folder structure

```
Trading Bot/
├── CLAUDE.md  PROJECT.md  README.md  SPEC.md
├── .env                # secrets (never committed)
├── config/             # settings.yaml, risk.yaml, strategies/*.yaml
├── src/tradebot/
│   ├── core/           # event bus, clock, models: Bar, Signal, Order, Fill, Position
│   ├── data/           # historical + live feeds, bar aggregation, cache
│   ├── brokers/        # BrokerInterface + alpaca/
│   ├── strategies/     # base.py, mean_reversion.py, momentum_breakout.py, trend_following.py
│   ├── risk/           # sizing, limits, correlation, drawdown guard, kill switch
│   ├── execution/      # order manager, idempotency, reconciliation
│   ├── portfolio/      # positions, equity, P&L
│   ├── backtest/       # engine, cost models, metrics, walk-forward, optimizer
│   ├── analytics/      # Sharpe, Sortino, profit factor, drawdown, trade stats
│   ├── monitoring/     # health checks, heartbeat, alert triggers
│   └── reporting/      # daily report emitters → reports/
├── scripts/            # run_backtest.py, run_paper.py, run_live.py
├── tests/              # pytest; risk module coverage is mandatory
├── data/  logs/  reports/   # generated; gitignored except reports/ structure
└── deploy/             # systemd unit, VPS setup script, healthcheck config
```

## 6. Risk policy

Rows marked **(original)** come from the bot that inspired this project; unmarked values are Claude proposals. All are initial parameters to be validated in Phases 8–9; none are assumed optimal. The philosophy rows are hard rules regardless of tuning.

| Rule | Value |
|---|---|
| Risk per trade (ATR-based sizing) | ~1% of equity max **(original)** |
| Hard stop loss | Every position, always, placed with entry **(original)** — stops are **never removed** |
| Risk after losses | **Never increased** — no averaging down, no revenge sizing **(original)** |
| Risk after wins | Never scales up on winning streaks **(original)** |
| Trailing stops | Per strategy spec (ATR-based, see SPEC.md) **(original)** |
| Risk-on correlation rule | SPY and QQQ both long → **no additional risk-on exposure** (e.g., no new BTC longs) **(original)** |
| Max drawdown circuit breaker | ~10% from high-water mark → full shutdown; manual review required to restart **(original)** |
| Per-position notional | ≤ 25% of equity |
| Gross exposure | ≤ 100% of equity (no leverage) |
| SPY + QQQ combined open risk | ≤ 1.5% |
| Daily loss limit | −3% → flatten everything, halt until next session |
| Kill switch | Manual flag file/command stops all trading immediately |

Open design question for Phase 7: precisely define the "risk-on" instrument set (does it include GLD? USO?) so the correlation rule is testable, not vibes.

## 7. Testing gates (no skipping)

- **Gate A — validation → paper (end of Phase 9):** walk-forward, out-of-sample results positive net of pessimistic costs (spread + slippage + commission); ≥100 trades in sample; profit factor ≥ 1.2 OOS (proposed); drawdown within policy. Strategies that fail get parked, not pushed through.
- **Gate B — paper → live (evaluated in Phase 13):** ≥30 days paper trading; realized slippage within modeled bounds; zero unhandled crashes in final 14 days; daily reports generating reliably; Mark's explicit documented go decision.

## 8. Roadmap (13 phases)

| Phase | Deliverable | Owner | Done when |
|---|---|---|---|
| ✅ 1. Architecture & documentation | Plan, docs, approved architecture | Cowork + Mark | Done 2026-07-17 |
| ✅ 2. Environment setup & project foundation | Tools installed, git repo, package skeleton, config system, logging | Mark + Claude Code | Done 2026-07-17 — installs verified; skeleton imports; pytest green (12/12); ruff/black clean; 4 commits |
| ✅ 3. Market data system | Historical + live bars, aggregation, cache, calendar clock | Claude Code | Done 2026-07-17 — correct bars for all 5 symbols incl. session-anchored 4h; 94/94 tests green, ruff/black clean |
| ✅ 4. Broker abstraction, Alpaca integration & execution engine | BrokerInterface + AlpacaBroker (paper); order manager with idempotent client IDs; startup reconciliation | Claude Code | Done 2026-07-18 — paper smoke test passed: order placed, verified, canceled, reconciled end-to-end against the real paper account |
| ✅ 5. Strategy framework | Strategy base, registry, signal model | Claude Code | Done 2026-07-18 — dummy strategy built via the real registry from typed config, consumes historical data through DataFeed, and emits Signals only after the reconciliation gate passes (integration-tested end to end) |
| 6. Implement initial strategies | The 5 SPEC.md strategies as plugins | Claude Code | Architecture approved 2026-07-18 (§13); not started. `tests/test_phase6_integration.py` (§13.11) exercises all 5 real enabled configs end-to-end (YAML → typed `StrategyConfig` → registry bootstrap → `build_strategies_from_config()` → `HistoricalDataFeed` → each real `Strategy.on_bar()` → immutable Signals) against deterministic synthetic bar sequences, proving SPY/QQQ/BTC/GLD/USO each emit their expected entry and exit recommendations using their actual committed YAML parameters |
| 7. Risk management system | Sizing, limits, risk-on rule, circuit breaker, kill switch | Claude Code | All rules enforced + fully unit tested |
| 8. Backtesting framework | Engine, cost models, full metrics suite | Claude Code | End-to-end backtest runs for all strategies |
| 9. Optimization & validation | Walk-forward, parameter validation | Claude Code + Cowork | **Gate A verdict per strategy, documented here** |
| 10. Paper trading | Continuous paper operation | Claude Code + Cowork | Runs daily unattended; slippage tracked vs model |
| 11. Monitoring & Cowork integration | Health checks, report emitters, alerts | Claude Code + Cowork | Morning/evening briefings flow from reports/*.json |
| 12. VPS deployment | Ubuntu VPS, systemd, auto-restart, healthchecks | Claude Code | Survives reboot + network cut unattended |
| 13. Live trading preparation | Checklist, PDT/data/funding decisions | Mark + Cowork | **Gate B evaluated; documented go/no-go** |

## 9. Claude Workflow Strategy

### 9.1 Model selection

Switch models in Claude Code with `/model`. Names below are current as of July 2026 — pick by tier if names change.

| Tier | Model | Use for |
|---|---|---|
| Highest reasoning | Claude Opus 4.8 | Architecture decisions, strategy design, major debugging, security reviews, code reviews (especially `risk/` and `execution/`), system redesigns |
| Standard coding | Claude Sonnet 5 | The default: implementation, writing modules, refactoring, tests, documentation, bug fixes |
| Lightweight | Claude Haiku 4.5 | Simple edits, formatting, summaries, documentation cleanup, repetitive mechanical changes |

Rule of thumb: start on Sonnet. Escalate to Opus when the question is "decide or verify something important." Drop to Haiku when the task is mechanical. Opus on easy tasks wastes tokens; Haiku on risk-code review risks capital.

### 9.2 Session management

- **New Claude Code conversation:** each new phase; each independent feature or bug; after a milestone commit; whenever the loaded context no longer helps the next task.
- **Continue the existing one:** mid-task, while the files read and decisions made are still the working set.
- **Signs context is too large:** Claude re-reads files it already read, forgets earlier decisions, contradicts itself, answers get slower or vaguer, compaction messages appear.
- **Why these docs cut token usage:** CLAUDE.md auto-loads every session (kept lean on purpose); PROJECT.md and SPEC.md are read on demand. A fresh session recovers full project state from three files instead of replaying a long chat history.
- **Summarize and restart:** before abandoning a long session, have it append conclusions/decisions to the Log below, commit, then start fresh.

### 9.3 Claude Code vs Claude Cowork

- **Claude Code:** architecture, coding, debugging, testing, deployment, Git changes.
- **Claude Cowork:** monitoring, reports, analysis, recurring/scheduled tasks, performance review, operational assistance, planning and doc refinement.
- Litmus test in §2. When in doubt: building → Code; operating/deciding → Cowork.

### 9.4 Prompt engineering guidelines

- State the goal, constraints, and acceptance criteria; name exact files/paths.
- One feature per request. Break large tasks: ask for a plan first, approve it, then implement step by step.
- Always request planning before implementation when a change touches more than two modules or anything in `risk/` or `execution/`.
- Request code review (fresh session, Opus) before merging `risk/` or `execution/` changes.
- Request tests in the same prompt as the implementation, never "later."
- Debugging: paste the exact error output verbatim; state expected vs observed behavior.

### 9.5 Git workflow

- Commit at every green-test state; small commits.
- Conventional prefixes: `feat:` `fix:` `test:` `docs:` `refactor:` `chore:`.
- Checkpoint tag at each phase completion: e.g. `git tag phase-2-complete`.
- `main` stays stable and runnable. Short-lived branches for experimental or multi-session work (e.g. `strategy/btc-breakout-v2`); merge only with green tests.
- Review before merge is mandatory for `risk/` and `execution/`.
- Never commit `.env`, `data/`, `logs/`.
- Docs edited in Cowork are uncommitted changes on disk — Claude Code commits them (`docs:` prefix) at the start of its next session.
- **Continuous GitHub sync (standing policy, confirmed 2026-07-18):** after any meaningful change, push to `origin/master` automatically — Mark should not need to ask. Before every push: `git status`, review changed files, confirm no `.env`/API keys/credentials/tokens/journal DBs/logs/caches/`.venv` are staged, run the full test suite + ruff + black. Never push a broken or dirty-lint state — fix first, push only once green. This does not override stopping at planned phase/step review checkpoints or skipping architecture review before sensitive (`risk/`, `execution/`) milestones — sync happens at each approved checkpoint, not in place of it. After every push, report: commit hash, message, files changed, test status, confirmation `origin/master` matches local.

### 9.6 Coaching triggers (both Claudes enforce)

Tell Mark when: a different model tier fits the task; a session should restart (token waste); documentation is stale after a milestone; work sits uncommitted at a green-test state; a task should be split; a request belongs on the other Claude surface.

## 10. Open questions

- Live account size (affects position granularity and PDT rule — <$25k restricts equity day trades; 15-min mean reversion will day-trade).
- Alert channel preference: email / Telegram / other?
- Alpaca data tier: free (IEX) to start — upgrade to SIP before live?
- VPS provider preference (Phase 12).
- Alpaca Crypto availability in Mark's state.
- Precise definition of the "risk-on" instrument set for the correlation rule (Phase 7).
- ~~Indicator treatment of partial session bars~~ — RESOLVED 2026-07-18 (Phase 5 planning, Mark's decision): **Option B**. Partial bars (the 2.5h final GLD/USO bar) are still delivered to `Strategy.on_bar()` for visibility and logging, but excluded from indicator state updates (EMA, ATR, etc.) — only full bars move indicator state. Scope check: this affects only GLD/USO's 4h bars; SPY/QQQ's 15-min bars divide the 6.5h session evenly (never partial) and BTC/USD is calendar-anchored (never partial). Still a hypothesis to validate in Phases 8–9 like every other SPEC.md parameter, not assumed optimal — but the implementation direction for Phase 6's GLD/USO trend-following logic is now decided.
- ~~Price adjustment for equity bars~~ — RESOLVED 2026-07-18: `data.adjustment: all` (split+dividend) in `config/settings.yaml`, `DataConfig.adjustment`, threaded into `AlpacaHistoricalClient`'s `StockBarsRequest` (crypto has no adjustment concept, untouched). Verified live: unadjusted USO close on 2020-04-21 was 3.18, split-adjusted was 25.44 (ratio ≈8.0, matching the actual 1:8 reverse split). Cache implication accepted as a documented limitation, not solved generically: `data/cache/bars/` doesn't record which adjustment mode produced its contents, so changing `data.adjustment` requires manually clearing that directory.
- ~~Mean-reversion exit rule precision~~ — RESOLVED 2026-07-18 (Phase 6 architecture approval, §13): exit at touch of mean (`close >= mean`), no separate stop-loss parameter added — protective stops are Phase 7's job unless SPEC.md requires a strategy-level stop, which it doesn't here. Still a hypothesis to validate in Phases 8–9, not assumed optimal.
- ~~Shorting policy per strategy~~ — RESOLVED 2026-07-18 (Phase 6 architecture approval, §13): all 5 Phase 6 strategies are long-only. No strategy emits `ENTER_SHORT`/`EXIT_SHORT`.
- ~~"Trend confirmation" for GLD/USO needs a testable definition~~ — RESOLVED 2026-07-18 (Phase 6 architecture approval, §13): `fast_ema > slow_ema` AND `close > fast_ema` AND `close > slow_ema` — all three conditions required, exactly.
- ~~Repo location~~ — RESOLVED 2026-07-17: project moved to `C:\Projects\TradingBot`, outside OneDrive. Old Desktop folder retired.

## 11. Data source verification (Phase 3 — Alpaca market data)

Verified against Alpaca's official docs/forum 2026-07-17 (no live API keys exist yet — this is documentation-based verification; an empirical smoke check against real paper credentials is still an open TODO before Gate A).

- **Feed tier:** the free "Basic" plan (default for both paper and live accounts) gives IEX-only real-time equity data. SIP (all-exchange consolidated) requires an Algo Trader Plus subscription for real-time; SIP data **older than 15 minutes is accessible on all plans**, including free — relevant since backtesting only needs historical (non-realtime) data. Revisit before Gate A whether delayed-SIP is usable for backtesting instead of IEX.
- **IEX limitation:** IEX is a single exchange, ~2.5% of consolidated US equity volume. Alpaca's own FAQ example shows roughly 40x fewer trades on IEX vs full SIP for a liquid name. **This means free-tier historical bars for SPY/QQQ/GLD/USO will have materially understated volume and possible gaps relative to the true tape** — a real limitation for any future volume-based modeling, not just a theoretical one.
- **Available timeframes:** the historical bars endpoint accepts arbitrary `amount+unit` — `1-59Min`, `1-23Hour` (so `4Hour` is technically a valid request), `1Day`, `1Week`, `1-12Month`.
- **Critical gotcha — no session-hours filtering:** Alpaca confirmed (community forum, Alpaca staff reply) that multi-minute/hour bars are aligned to **wall-clock time, not market hours**, and **include extended-hours (pre/post-market) trades by default**. There is no query parameter to restrict to regular trading hours. This confirms our Phase 3 design is necessary, not just cautious: we must fetch 1-minute bars and build session-anchored 15-min/4h bars ourselves via `MarketCalendar`, rather than trusting Alpaca's native multi-hour bars for GLD/USO/SPY/QQQ.
- **Bar fields:** `t, o, h, l, c, v, n, vw` (timestamp, OHLC, volume, trade count, VWAP) — volume **is** included, for both stock and crypto bars.
- **Crypto (BTC/USD):** same field set; venue is selected via a `loc` parameter (`us`, `us-1`, `eu-1`, `us-2`, `bs-1`), confirming the existing §3 caveat that Alpaca crypto volume is venue-specific, not aggregated across global exchanges.
- **Pagination:** `next_page_token`, up to 10,000 records/page (default 1,000) — must be followed until null.
- **Rate limit:** 200 API calls/min on the free plan (1,000/min on the paid "unlimited" data add-on) — sets the backoff/retry target.
- **Historical depth:** ~5 years of IEX data available for free.
- Sources: [Historical bars reference](https://docs.alpaca.markets/reference/stockbars), [Market Data FAQ](https://docs.alpaca.markets/us/docs/market-data-faq), [Get bars for opening hours only (forum)](https://forum.alpaca.markets/t/get-bars-for-opening-hours-only-and-following-market-timing/7750), [Crypto bars reference](https://docs.alpaca.markets/reference/cryptobars-1), [About Market Data API](https://docs.alpaca.markets/us/docs/about-market-data-api).

### Live empirical verification (Phase 4 step 1, 2026-07-18)

Run via `scripts/verify_alpaca.py` (read-only; places no orders) against Mark's real paper account, using our own `MarketCalendar`/`AlpacaHistoricalClient`/`validate_bar_series` code, not fresh ad hoc SDK calls — this tested our actual data layer, not just Alpaca's API in the abstract.

- **Naive-ET calendar assumption: HELD.** Alpaca's raw `Calendar.open`/`.close` are confirmed naive datetimes representing exchange-local wall-clock time; `AlpacaCalendarBackend`'s zoneinfo conversion is correct as built.
- **Bug found and fixed — end-date exclusivity:** a bare `end` date is silently treated as midnight UTC of that date (an exclusive upper bound), contradicting Alpaca's own docs ("inclusive end of the interval"). Every historical fetch in Phase 3 had been silently dropping its requested end date's data. Fixed in `alpaca_historical.py._request_raw_bars` by converting `end` to `23:59:59.999999` UTC of that date before requesting; regression-tested (`test_request_end_is_end_of_day_not_a_bare_date`) so it's caught even without live API access in future runs.
- **Bug found and fixed — test cache pollution:** two tests in `test_calendar.py` (`test_session_for_date_returns_session`, `test_session_for_date_returns_none_on_closed_day`) constructed `MarketCalendar` without `cache_dir=tmp_path`, silently writing incomplete fake data into the real `data/cache/calendar/2026.json` on every full-suite run. This is what caused the first verification attempt to report June 15 as a closed market day. Fixed; confirmed the full suite no longer creates `data/cache/`.
- **Price adjustment implemented** — see §10 (RESOLVED). Verified live across USO's actual 2020 split.
- **Data availability boundary (USO):** IEX daily-bar history for USO is sparse right at the 2020 split (111 bars for all of 2020, starting abruptly 2020-04-21) and only becomes dense (~500 bars/year, full calendar) from **2021-01-04** onward. Actionable for Phase 8/9: don't trust signals generated from 2020 USO data; treat 2021 as the practical start of reliable adjusted history for the 200-EMA warm-up.
- **feed=iex acceptance: confirmed** — explicit `feed="iex"` requests succeed and return data.
- **Per-symbol IEX coverage/gaps, 5 trading days (2026-07-13 to 07-17), 1-minute bars, `validate_bar_series` gap counts:**

  | Symbol | Bars | Gap warnings | Note |
  |---|---|---|---|
  | SPY | 1974 | 23 | Densest, fewest gaps |
  | QQQ | 1978 | 81 | Dense, more gaps than SPY |
  | GLD | 1705 | 213 | Noticeably thinner + gappier |
  | USO | 1038 | 385 | **Thinnest by far** — confirms "watch USO" |
  | BTC/USD | 9797 (7 days, 24/7) | 234 | 73% of bars (7183/9797) have **zero volume** |

  Liquidity ranking (densest to thinnest) is SPY > QQQ > GLD > USO — consistent with each instrument's real trading volume. USO's gap density is a genuine backtesting-accuracy concern for its trend-following strategy (SPEC.md already flags USO roll-drag; data sparsity compounds it) — validate net of both in Phases 8–9.
- **BTC/USD volume sparsity:** 73% of 1-minute crypto bars have zero trades on Alpaca's venue. Directly relevant to the momentum breakout strategy's "volume > 1.5x average" confirmation rule (SPEC.md) — that signal will be noisy at 1-minute granularity; validate at the strategy's actual 1-hour timeframe in Phases 8–9, don't assume the 1-minute sparsity generalizes away.
- **Timestamps:** confirmed timezone-aware UTC (`zoneinfo.ZoneInfo('UTC')`) throughout, both equity and crypto, both raw SDK bars and our own `Bar` model — no naive-datetime surprises anywhere in the bar path (only the raw `Calendar` object is naive, as expected).
- **Order type support per asset class** (documentation-verified, not live-tested — placing an order would violate this step's read-only requirement):
  - Equity: market, limit, stop, stop_limit, trailing_stop, bracket, OCO, OTO; time_in_force day/gtc/opg/cls/ioc/fok.
  - Crypto: **market, limit, stop_limit only** — no plain `stop`, no `trailing_stop`; time_in_force gtc/ioc only.
  - **Confirms the expected finding:** BTC momentum breakout's 2x ATR trailing stop (SPEC.md) has no native crypto order type. The execution engine (Phase 4) must synthesize trailing-stop/stop-loss behavior for crypto via price monitoring + market/stop_limit order submission — this is engine-side logic Alpaca does not provide.
  - Sources: [Crypto orders](https://docs.alpaca.markets/docs/crypto-orders), [Placing orders](https://docs.alpaca.markets/us/docs/orders-at-alpaca).
- **Account status:** paper account ACTIVE, USD, $100,000 cash/equity, $400,000 buying power (4x margin, Alpaca paper default), not flagged as PDT, not trading-blocked.

### Phase 4 review hardening — empirical verification (2026-07-18)

Three safety items from Cowork's Phase 4 architecture review (§12 log), verified/implemented before Phase 5.

- **client_order_id reuse (step 1/2 of the review):** live-tested via `scripts/smoke_test_broker.py` against a real paper order — submitted, canceled, then a *second* `submit_order()` call deliberately reused the same (now-terminal) `client_order_id`. **Alpaca REJECTED it both times it was tested**, with `{"code":40010001,"message":"client_order_id must be unique"}` (and `42210000` on a repeat run — same message, different internal code). This **refines** the assumption in `execution/idempotency.py`'s original docstring ("cannot be used for another *active* order") — the rejection is actually **permanent**, not limited to active orders. The crash-window duplicate-position risk is real regardless (a crash between broker acceptance and journal write leaves no local trace) and is fixed at the `OrderManager` layer (PENDING_SUBMIT journaled before the broker call, broker consulted on recovery — see §12 log), not by relying on this rejection; this finding just means the rejection is an even stronger backstop than assumed if that recovery logic were ever bypassed.
- **Read-after-write consistency quirk (found incidentally during the above):** immediately following the *rejected* duplicate-ID submission, a `get_order()` read on the *original* (already-canceled) order transiently reported its prior `submitted` status before resolving to `canceled` on a later read a moment afterward. Reproduced once, not yet seen on a second attempt after the smoke script began polling-with-retry before its final reconciliation check. Not a bug in this system — a real Alpaca API read-path characteristic. `scripts/smoke_test_broker.py` now polls `get_order()` until terminal and re-syncs the journal before its final reconciliation pass specifically because of this. Worth remembering if a future reconciliation run ever reports a single-cycle transient mismatch that clears itself on retry.
- **Crypto symbol format (step 3 of the review):** confirmed via Alpaca's own support documentation (not a live position — the paper account currently holds none, and creating one wasn't explicitly authorized for this check): the positions endpoint reports crypto holdings **without** the trading-pair slash (`BTCUSD`), while orders and the asset catalog (`get_asset()`, live-checked, returned `symbol='BTC/USD'`) use the slash form. Source: [Why am I seeing BTCUSD after I bought BTC/USD?](https://alpaca.markets/support/symbology-positions-list) — quoted directly: "The Position list shows BTCUSD instead of BTC/USD... you submit an order to buy BTC/USD." Fixed in `AlpacaBroker.get_positions()` via a new `_normalize_alpaca_symbol()` helper (broker-boundary only, D4) that generically strips the slash-insertion for any USD-quoted no-slash symbol, not hardcoded to "BTCUSD" specifically. **Not yet live-verified against an actual owned BTC/USD position** — flagged as an open TODO for whenever this account first holds one (e.g. during Phase 10 paper trading), to confirm the documentation matches the real response exactly.

## 12. Log

- **2026-07-19** — **Phase 6 Step 5 COMPLETE** (Claude Code): `src/tradebot/strategies/momentum_breakout.py` — one concrete `MomentumBreakoutStrategy` (`@register_strategy("momentum_breakout")`) backing `btc_momentum_breakout` via typed `MomentumBreakoutParameters`, exactly to §13.4/§13.5. State is only the inherited `_advance()` gate, one instance-owned `RollingHighLow`, `RollingVolumeAverage`, `ATR`, `_long_signal_episode_active: bool`, and `_highest_high_since_signal_episode: float | None` — no position/order/fill/broker state anywhere, and the module imports nothing from `brokers`/`execution`/`portfolio`/`risk`. Every `on_bar()` call gates via `_advance()` first; ATR updates current-bar-inclusive before either branch runs; `RollingHighLow.high()`/`RollingVolumeAverage.average()` are read *before* their own `.update()` so the current bar can never contaminate its own breakout/volume threshold. Entry (`close > prior_high` AND `volume >= volume_multiple*prior_avg_volume`, both required) and the ATR-trailing-stop exit (`close <= highest_high_since_episode - atr_trail_multiple*atr`, inclusive) are mutually exclusive branches gated by `_long_signal_episode_active`; the peak ratchets from the entry bar's own high and only ever increases, and the stop is computed purely from observed bar highs and ATR — never an assumed entry or fill price. Each branch emits at most one immutable `Signal` (`ENTER_LONG`/`EXIT_LONG`, `decision_time=bar.end`, optional `reason`); no `ENTER_SHORT`/`EXIT_SHORT` ever emitted. 41 new tests in `tests/strategies/test_momentum_breakout.py` (test-first: RED confirmed via `ModuleNotFoundError` on the not-yet-built module) cover registration/identity, warm-up across three independently-sized indicators (`max(breakout_period+1, volume_period+1, atr_period)`, proven with deliberately different periods to expose accidental coupling), all four breakout/volume truth-table combinations, inclusive/exclusive boundaries on both the breakout close and the volume multiple, current-bar-contamination proofs for both the rolling high and the rolling volume average, no-duplicate-signal-within-episode, the no-fill-assumption contract, trailing-peak ratchet/no-decrease behavior, exact ATR-stop boundary behavior (strictly above/exactly at/below), an entry-price-independence proof (two episodes entered at different close prices but identical entry-bar high and prior bars converge to an identical trailing-stop close), full gate integration (duplicate/partial/wrong-context/conflicting/out-of-order bars all no-op or raise before mutation), determinism/isolation across fresh instances (including a future-suffix-cannot-alter-past-signals proof), and real parsed BTC YAML parameter compatibility. Full suite (521 tests), Ruff, and Black all pass. No registration bootstrap, other concrete strategy, risk, execution, or portfolio logic added — bootstrap remains deferred to Step 7 (§13.10). Commit `ee6f95a`, pushed to `origin/master`.

- **2026-07-18** — **Phase 6 Step 4 COMPLETE** (Claude Code): `src/tradebot/strategies/mean_reversion.py` — one concrete `MeanReversionStrategy` (`@register_strategy("mean_reversion")`) backing both `spy_mean_reversion` and `qqq_mean_reversion` via typed `MeanReversionParameters`, exactly to §13.4/§13.5. State is only the inherited `_advance()` gate, one instance-owned `RollingMeanStd`, and `_long_signal_episode_active: bool` — no position/order/fill/broker state anywhere, and the module imports nothing from `brokers`/`execution`/`portfolio`/`risk`. Every `on_bar()` call gates via `_advance()` first; on an accepted full bar, `RollingMeanStd.value()` is read *before* `.update()` so the current bar can never contaminate its own entry/exit threshold. Entry (`close <= mean - entry_threshold_sigma*std`, inclusive) and exit (`close >= mean`, inclusive) are mutually exclusive branches gated by `_long_signal_episode_active`, each emitting at most one immutable `Signal` (`ENTER_LONG`/`EXIT_LONG`, `decision_time=bar.end`, optional `reason`); no `ENTER_SHORT`/`EXIT_SHORT` ever emitted. 33 new tests in `tests/strategies/test_mean_reversion.py` (test-first: RED confirmed via `ModuleNotFoundError` on the not-yet-built module) cover registration/identity, SPY/QQQ instance isolation, warm-up boundaries (bars 1..N silent, N+1 first-eligible), current-bar-contamination proof (std=0 window that would never trigger if the current bar leaked in), window eviction order, inclusive entry/exit boundaries, no-duplicate-signal-within-episode, the no-fill-assumption contract, full gate integration (duplicate/partial/wrong-context/conflicting/out-of-order bars all no-op or raise before mutation), determinism/isolation across fresh instances (including a future-suffix-cannot-alter-past-signals proof), and real parsed SPY/QQQ YAML parameter compatibility. Fixed a pre-existing `clean_registry` fixture gap in `tests/test_strategy_base.py` and `tests/test_phase5_integration.py`: both fixtures previously only *restored* the registry after a test, so once `MeanReversionStrategy` was really registered under `"mean_reversion"` at import time, any test's own dummy `@register_strategy("mean_reversion")` collided with it (`ValueError: already registered`) or made the "unregistered strategy_type" test find a real class instead of raising; both fixtures now clear the registry before yielding, not just after. Full suite (480 tests), Ruff, and Black all pass. No registration bootstrap, other concrete strategy, risk, execution, or portfolio logic added — bootstrap remains deferred to Step 7 (§13.10). Commit `e79046d`, pushed to `origin/master`.

- **2026-07-18** — **Phase 6 Step 3A COMPLETE** (Claude Code): typed strategy-parameter validation, no registration bootstrap or concrete strategies touched (see the dependency-order correction in §13.10). `MeanReversionParameters` gained `Field(ge=2, strict=True)` on `moving_average_period` and `Field(gt=0)` on `entry_threshold_sigma`. `MomentumBreakoutParameters` gained `Field(ge=1, strict=True)`/`Field(gt=0)` constraints plus two new fields: `volume_period` (default 20, `ge=1`, independent of `breakout_period`) and `atr_period` (default 14, `ge=1`). `TrendFollowingParameters` gained `Field(ge=1, strict=True)` on both EMA periods, `atr_period` (default 14, `ge=1`), and a `model_validator(mode="after")` rejecting `slow_ema_period <= fast_ema_period` with both values in the error message. `extra="forbid"` and `frozen=True` unchanged on all three. `strict=True` on integer period fields specifically to reject booleans (pydantic v2 otherwise coerces `bool`→`int` in lax mode). `config/strategies/btc_momentum_breakout.yaml` now declares `volume_period: 20` and `atr_period: 14` explicitly; `gld_trend_following.yaml` and `uso_trend_following.yaml` each declare `atr_period: 14` explicitly — all values match the existing defaults, no target parameters changed. 23 new tests in `tests/test_config.py` (test-first: RED confirmed via `AttributeError`/`Failed: DID NOT RAISE` on the not-yet-built constraints, then implemented) cover every listed validation rule at its failing boundary, the `moving_average_period=2` and `breakout_period=1`/`volume_period=1`/`atr_period=1`/`fast_ema_period=1` accepted boundaries, `slow_ema_period == fast_ema_period + 1` accepted, boolean rejection on integer period fields, frozen-mutation rejection on all three parameter models, default-field availability when `volume_period`/`atr_period` are omitted from an isolated config, and that the real BTC/GLD/USO YAML produce the explicit new values. Full suite (447 tests), Ruff, and Black all pass. Commit `233324b`, pushed to `origin/master`.

- **2026-07-18** — **Phase 6 Step 2 COMPLETE** (Claude Code): `src/tradebot/strategies/indicators.py` — five pure, Bar-free, stdlib-only indicators built exactly to §13.3: `RollingMeanStd` (population stdev, `ddof=0`), `EMA` (SMA-seeded at `period`), `ATR` (Wilder-smoothed, SMA true-range seed, `high-low` for the first true range), `RollingHighLow`, `RollingVolumeAverage`. All constructors reject non-positive-int and boolean periods/windows via a shared `_validate_period()` helper; `period=1`/`window=1` supported throughout. 63 new tests in `tests/strategies/test_indicators.py` (test-first, watched fail on missing `strategies.indicators` module before implementation existed) cover exact warm-up boundaries, hand-calculated seed/recursive math for EMA and ATR, population-vs-sample stdev, per-instance state isolation, determinism, and an AST-based architecture-boundary check (no `Bar`/`Signal`/`Strategy`/broker/execution/portfolio/risk references, no disallowed imports). Full suite (416 tests), Ruff, and Black all pass. No configuration, YAML, registry, or concrete strategies touched — Step 3 (§13.10) is next and requires Mark's separate confirmation.

- **2026-07-18** — **Phase 6 Step 1 COMPLETE** (Claude Code): `src/tradebot/strategies/errors.py` (`StrategyInputError` and its three subclasses `BarContextMismatchError`, `ConflictingBarError`, `OutOfOrderBarError`) and `Strategy._advance()` built exactly to the approved §13.2 algorithm — context check first (including the very first bar), duplicate/conflict/out-of-order detection against only the immediately-previous accepted bar, forward gaps permitted, partial bars recorded without incrementing `_eligible_bars_seen`. `on_bar()` remains the sole abstract method (`Strategy.__abstractmethods__ == {"on_bar"}`, asserted directly). 16 new tests in `tests/strategies/test_bar_gating.py` (test-first, watched fail on missing `strategies.errors` before implementation existed) prove every path in §13.2 plus no-mutation-before-exception on every failing/duplicate case, independent per-instance gate state, and identical results across fresh instances given identical input sequences. Full suite (353 tests), Ruff, and Black all pass. No indicators or concrete strategies touched — Step 2 (§13.10) is next and requires Mark's separate confirmation.

- **2026-07-18** — **Phase 6 architecture APPROVED** (Mark + Claude Code), not yet implemented. Full design for the 5 SPEC.md strategies recorded in §13 after three rounds of review: a shared `Strategy._advance()` bar-gating algorithm (symbol/timeframe context validation, full-Bar-equality duplicate detection, `ConflictingBarError`/`OutOfOrderBarError` typed exceptions, forward gaps permitted); a pure indicator library (`RollingMeanStd` with population stdev, SMA-seeded `EMA`, Wilder `ATR` with an SMA true-range seed, `RollingHighLow`, `RollingVolumeAverage`) with exact warm-up boundaries; exact per-strategy entry/exit formulas (mean reversion: `close <= mean - entry_threshold_sigma*std` / exit `close >= mean`; momentum breakout: `close > prior_high` AND `volume >= volume_multiple*prior_avg_volume`, ATR-trail exit `close <= peak - atr_trail_multiple*atr`; trend following: `fast_ema > slow_ema` AND `close > fast_ema` AND `close > slow_ema`, same ATR-trail exit form); market-derived `_long_signal_episode_active`/`_highest_high_since_signal_episode` state that never assumes an order was filled or a position exists; typed config additions (`volume_period`, `atr_period`, strict Pydantic bounds); an explicit idempotent registration bootstrap (`strategies/registry_bootstrap.py`); and a fail-stop operating contract (an exception after `_advance()` accepts a bar is fatal to that run — no Phase 6 transactional rollback/recovery, future recovery rebuilds state from an authoritative source and replays). Resolves 3 long-standing §10 open questions (mean-reversion exit rule, shorting policy, GLD/USO trend-confirmation definition — see §10). Phase 6's own done-when criterion is `tests/test_phase6_integration.py` (§13.11), not yet written. Implementation is 7 steps (§13.10); Step 1 has not started and requires Mark's separate confirmation per CLAUDE.md phase discipline. Zero production code, tests, YAML, or tooling changed this session — documentation only.

- **2026-07-18** — **Phase 5 (Strategy framework) COMPLETE** (Claude Code): final integration step, satisfying the done-when criterion. New `tests/test_phase5_integration.py` proves, end to end, that a registered dummy strategy — built from typed `StrategyConfig` through the real `@register_strategy`/`build_strategies_from_config()` path — receives bars through `HistoricalDataFeed` and emits `Signal`s only after `Reconciler.run_or_raise()` succeeds. Every piece reused exactly as built in steps 1–5 (`Signal`, `Strategy`+registry, `DataFeed`, `run_or_raise()`); the only new code is `_run_pipeline()`, a private, narrowly-scoped test harness matching the one intended usage pattern (gate first, then drain the feed through the strategy) — explicitly not a general orchestration engine, which stays Phase 8/10's job. The dummy strategy lives only in `tests/`, never in `src/tradebot/strategies/`, so "no real strategies implemented" holds literally even at Phase 5's close.

  Hardened `Reconciler.run_or_raise()` along the way: added an `isinstance(report, ReconciliationReport)` check after a test proved a real gap — an object merely duck-typing `has_discrepancies=False` (not a genuine `ReconciliationReport`) would have sailed past the existing check and been returned as a false "clean" result. The test fails without the check and passes with it, per the standing "prove every safeguard with an intentional failure" philosophy.

  10 new tests cover: construction via the real registry with typed (not dict) parameters; zero feed/strategy activity before a *failing* gate, tested separately for a discrepancy, a broker communication exception (diagnostic `__cause__` chain confirmed intact), and a malformed `run()` result; deterministic bar order and valid immutable `Signal`s once the gate *passes*; clean, idempotent `HistoricalDataFeed` exhaustion; and — via `inspect.getsource()` on the dummy class specifically, complementing rather than replacing the package-wide scan in `test_architecture_boundaries.py` — confirmation the dummy strategy's own source references nothing from `brokers`/`execution`/`portfolio`/`risk`/journal/order-management. PROJECT.md §10's Option B (already resolved in step 1) got one more concrete demonstration: a minimal test showing a partial bar reaches `on_bar()` (recorded, visible) but never moves the dummy's `full_bars_seen` counter — the simplest possible indicator-state stand-in, with no real EMA/ATR framework built to test it, since that's Phase 6's job.

  337/337 tests green (10 new), ruff/black clean, 1 commit. No changes to `aggregation.py`, `LivePoller`, `AlpacaHistoricalClient`, broker submission, or order-management logic — confirmed via `git status` before committing.

  **Phase 5 done-when evidence:** `tests/test_phase5_integration.py::test_bars_reach_strategy_in_order_and_emit_valid_signals_after_gate_passes` is the direct proof — a dummy strategy, built through the real config-driven registry, consumes 3 historical bars via `DataFeed` in deterministic order and emits exactly the expected `Signal`s, immutable and correctly attributed, with zero risk sizing and zero real strategy logic anywhere in `src/`.

- **2026-07-18** — Phase 5 step 5 (reconciliation startup gate) complete (Claude Code). Built test-first: `tests/test_reconciliation.py`'s new `run_or_raise()` section written and confirmed failing (`ImportError: ReconciliationFailedError`) before either existed. New `Reconciler.run_or_raise()` — the one sanctioned way a trading loop, strategy processing, or live data consumption may begin (CLAUDE.md rule #5) — reuses `Reconciler.run()` entirely unchanged; no new broker interaction. Two fail-closed paths, both exceptions, never a return value that could be mistaken for "proceed anyway": reconciliation couldn't complete (`ReconciliationError`, already raised inside `run()`, let through completely unwrapped so its original `__cause__`/traceback survives) or it completed but found a discrepancy (new `ReconciliationFailedError`, carrying the full `ReconciliationReport` as `.report` so the failure stays diagnostically inspectable, not just "something was wrong"). Per the standing "prove every safeguard with an intentional failure" philosophy: a test monkeypatches `Reconciler.run()` to return `None` and confirms `run_or_raise()` never silently produces a clean pass regardless of what a malformed result looks like. The ordering guarantee itself — "nothing strategy- or data-related runs before the gate succeeds" — is proven using real `Strategy`/`DataFeed` subclasses (not duck-typed stand-ins): a counting strategy and counting feed both stay at zero calls when the gate fails, and both fire normally once it passes. Also documented (no logic change) in `data/feed.py`: `LivePoller` owns all polling cadence/waiting; `LiveDataFeed` owns only buffering and one-bar delivery — confirmed no sleep/timing logic was added there. `strategies/` remains fully unaware of `execution`/`reconciliation` — the isolation boundary from step 2 is untouched and still enforced; this step's tests live in `test_reconciliation.py`, never inside `strategies/`. 7 new tests, 327/327 total tests green, ruff/black clean, 1 commit. Only the dummy-strategy integration test (Phase 5's actual done-when criterion: a dummy strategy consuming historical data through `DataFeed` and emitting Signals) remains — stopping here for review before that step, per plan.

- **2026-07-18** — Phase 5 step 4 (DataFeed abstraction) complete (Claude Code). Built test-first: `tests/test_data_feed.py` written and confirmed failing (`ModuleNotFoundError`) before `data/feed.py` existed. New `DataFeed(ABC)` with the sole abstract method `next_bar() -> Bar | None` (D1) — the one interface backtest replay and live polling both implement, so a Strategy has no way to tell which produced a given Bar. `HistoricalDataFeed` and `LiveDataFeed` are thin adapters only: zero changes to `aggregate()`, `LivePoller`, or `AlpacaHistoricalClient` (confirmed via `git status` before committing — only new files). `HistoricalDataFeed` pre-fetches + aggregates `[start, end]` once at construction and replays chronologically, returning `None` once exhausted — tested as idempotent (every call after exhaustion keeps returning `None`, not just the first). `LiveDataFeed` wraps a `LivePoller`, buffering a multi-bar `wait_and_poll()` result (missed-poll backfill) and yielding one bar per `next_bar()` call; per the established philosophy, its "never returns `None`" contract is proven by an intentional-failure test — two consecutive empty polls (a real, documented `LivePoller` possibility) must not make `next_bar()` return `None` or raise, only keep retrying until a real bar exists. Both adapters are tested against the real `aggregate()`/buffering logic (fakes only at the historical-client/poller boundary), including the `SESSION_OPEN` equity path with a real `MarketCalendar`, not just the simpler `CALENDAR` crypto path. The `None`-on-exhaustion-only-for-historical asymmetry was kept exactly as approved, no extra abstraction added. 11 new tests, 320/320 total tests green, ruff/black clean, 1 commit. The reconciliation startup gate and the dummy-strategy integration test (Phase 5's actual done-when criterion) remain — stopping here for review before Step 5, per plan.

- **2026-07-18** — Phase 5 step 3 (strategy registry + typed parameters) complete (Claude Code). Built test-first: registry tests in `test_strategy_base.py` and dispatch tests in `test_config.py` written and confirmed failing (`ImportError`) before either existed. `StrategyConfig.parameters` tightened from a generic `dict[str, float|int|str]` to 3 typed models — `MeanReversionParameters` (spy/qqq), `MomentumBreakoutParameters` (btc), `TrendFollowingParameters` (gld/uso), all `extra="forbid"` — dispatched via a `model_validator(mode="before")` keyed explicitly on `strategy_type` (a dict lookup, never pydantic's union auto-detection, which could otherwise silently pick the wrong model if two shapes ever overlapped). All 5 real `config/strategies/*.yaml` files verified to parse unmodified into the correct type. New in `strategies/base.py`: `@register_strategy(type)` decorator populating a plain dict (no if/elif strategy-selection chain anywhere) and `build_strategies_from_config()`, which loads `StrategyConfig`s, looks up each one's registered class, cross-references `settings.yaml` for symbol→market_type to build a real `Timeframe`, and skips disabled strategies (all 5 real configs are still `enabled: false` — confirmed `build_strategies_from_config()` against the real config directory returns `[]` today, not an error). Per this session's stated philosophy, every new safeguard is proven by a test that intentionally violates it: duplicate-registration rejection, unregistered-strategy_type rejection, parameters-shaped-for-the-wrong-type rejection, and unknown/extra-field rejection are each tested by triggering the failure, not just by exercising the happy path. 12 new tests, 309/309 total tests green, ruff/black clean, 1 commit. `DataFeed` and the reconciliation gate remain — stopping here for review before Step 4, per plan.

- **2026-07-18** — Phase 5 step 2 (Strategy ABC) complete (Claude Code). Built test-first: `tests/test_strategy_base.py` written and confirmed failing (`ModuleNotFoundError`) before `strategies/base.py` existed. New `Strategy(ABC)`: constructor stores `strategy_id`/`symbol`/`timeframe`/`parameters`; `on_bar(bar: Bar) -> list[Signal]` is the sole abstract method, guarded by a regression test asserting `Strategy.__abstractmethods__ == frozenset({"on_bar"})` so a future second required override would fail loudly. New architecture test in `test_architecture_boundaries.py`: `strategies/` scanned for any `tradebot.brokers`/`tradebot.execution`/`tradebot.portfolio`/`tradebot.risk` reference — structural enforcement of D2/D3's isolation, not convention. Since the package currently has nothing to catch red-handed (the real scan passes vacuously), the detector helper itself is additionally proven against a synthetic offending file in `tmp_path`, so the check is verified to have teeth rather than just happening to pass. 9 new tests, 297/297 total tests green, ruff/black clean, 1 commit. Strategy registry (+ typed parameters), `DataFeed`, and the reconciliation gate remain — stopping here for review before Step 3, per plan.

- **2026-07-18** — Phase 5 planning approved + Step 1 (Signal model) complete (Claude Code). Mark approved the Phase 5 plan (signal model, Strategy ABC, strategy registry, DataFeed abstraction, reconciliation startup gate) with 3 adjustments: `Signal.reason` is optional (`str | None = None`, not required); PROJECT.md §10 resolved as Option B (partial GLD/USO bars reach `on_bar()` for visibility but are excluded from indicator state — see §10); `DataFeed.next_bar() -> Bar | None` kept exactly as proposed, no extra abstraction around the historical/live asymmetry. Also tagged `phase-4-complete` (annotated, on commit `82889ad`) and pushed, closing out the last Phase 4 housekeeping item. Built test-first (TDD): `Signal`/`SignalAction` tests in `test_models.py` written and confirmed failing (`ImportError`) before the models existed. New in `core/models.py`: `SignalAction` (`enter_long`/`exit_long`/`enter_short`/`exit_short` — short actions unused by any SPEC.md strategy but included since shorting policy is still an open question, not to preempt it) and `Signal` (frozen, `strategy_id`/`symbol`/`timeframe`/`action`/`decision_time`/optional `reason`) — deliberately has no field for quantity, price, order type, or stop distance; module docstring states this is structural (D2/D3), not a convention a strategy could work around. 11 new tests, 288/288 total tests green, ruff/black clean, 1 commit. Strategy ABC, registry, DataFeed, and the reconciliation gate remain — stopping here for review before Step 2, per plan.

- **2026-07-18** — Hardening commit 388e1f2 review (Cowork): all 3 safety items verified implemented correctly. Independently re-ran 277/277 green; two-phase PENDING_SUBMIT lifecycle read line-by-line (intent-before-submit, broker-consulted recovery, never guesses, correct on all three crash points); terminal client_order_id reuse empirically REJECTED by Alpaca (permanent — stronger than assumed); crypto symbol normalization confirmed against Alpaca's own support doc and correctly confined to the broker boundary (D4); architecture boundaries intact; zero Phase 5 scope creep. **Phase 4 OFFICIALLY CLOSED. Phase 5: GO.** Outstanding non-blockers carried forward: `phase-4-complete` tag (4th reminder), deferred minor items (page limit, paper-check derivation, schema-version table), reconciliation-as-startup-gate lands with the Phase 5 engine, BTCUSD normalization gets live confirmation when the account first holds crypto (Phase 10), Mark to confirm GitHub repo is Private.

- **2026-07-18** — Phase 4 review hardening complete (Claude Code): the 3 safety items from Cowork's Phase 4 architecture review (below), implemented and verified before Phase 5.

  **1. Crash-window duplicate-position fix.** `OrderManager.submit_order()` now journals a `PENDING_SUBMIT` intent row *before* calling `broker.submit_order()` (previously nothing was journaled until after a successful broker response — a crash between broker acceptance and journal write left zero local trace, and a naive retry's only safety net was hoping Alpaca would reject the duplicate ID). New `_recover_pending_submission()`: when `submit_order()` finds an existing `PENDING_SUBMIT` row for the same deterministic ID, it asks the broker (`get_order()`) rather than guessing — broker has it → adopt its state into the journal, no second submission, ever; broker has no record → the earlier attempt never reached it, safe to submit for real. This fires automatically on the same `submit_order()` call path whenever the identical decision recurs (including after a real process restart, since the ID re-derives identically), so no separate "run once at startup" method was needed — deliberately distinct from `Reconciler`, which stays read-only and never resubmits, by design. 3 new regression tests in `test_order_manager.py`: crash before the broker call (journal has the intent, broker has nothing → resubmits), crash after the broker call (broker already has it, journal stale → recovers, asserts `broker.submit_calls == []`, i.e. no duplicate position), and a literal restart simulation (fresh `OrderJournal` + `OrderManager` instances against the same DB file, mirroring `test_journal.py`'s existing restart-survival pattern). One existing test's assertion inverted intentionally (failed submission now *does* leave a journal row — a `PENDING_SUBMIT` one — where it previously asserted `None`; this is the fix, not a regression).

  **2. client_order_id reuse — empirically tested.** `scripts/smoke_test_broker.py` extended with a deliberate Step 7: after canceling its test order, it attempts to resubmit using the *same* (now-terminal) client_order_id directly via `BrokerInterface` (bypassing `OrderManager`, whose recovery logic would otherwise short-circuit before ever reaching the broker). Result and an incidentally-discovered read-consistency quirk: see PROJECT.md §11. `execution/idempotency.py`'s docstring corrected to reflect the stronger, now-verified guarantee (permanent rejection, not just "active orders").

  **3. Crypto symbol normalization.** New `_normalize_alpaca_symbol()` in `brokers/alpaca/broker.py`, wired into `AlpacaBroker.get_positions()` only — confirmed via Alpaca's own support docs (§11) that positions report crypto holdings without the trading-pair slash (`BTCUSD`) while orders use the slash form (`BTC/USD`). Generic USD-quote-suffix normalization, not hardcoded to "BTCUSD" specifically. `_to_order()` (order responses) was checked and found to already preserve the slash form correctly — not touched. 8 new regression tests (`test_alpaca_broker.py`): unit-level coverage of the helper (slash-present no-op, equity-symbol no-op, generalizes to a hypothetical `ETHUSD`, bare-`"USD"` edge case) plus integration-level coverage through `get_positions()` for both long and short crypto positions, and confirming equity positions pass through unchanged.

  Verification: 277/277 tests green (was 266 after the Phase 4 cleanup commit), ruff/black clean, `test_architecture_boundaries.py` still passing (no new Alpaca import outside `brokers/alpaca/`), 1 commit. Explicitly not addressed (out of scope for this pass, not requested): the review's "minor" items (`list_open_orders` page limit, `environment_is_paper` static-flag derivation, journal schema-version table, dormant fills table), the Phase 6 synthetic-crypto-stop identity-constraint note, and reconciliation-as-mandatory-startup-gate (that's an engine-integration decision for whenever Phase 5's event loop actually exists to gate).

- **2026-07-18** — Phase 4 architecture review (Cowork). Independently verified 266/266 tests; line-by-line read of models, idempotency, journal, order manager, reconciliation, broker base + AlpacaBroker. Verdict: APPROVED — strongest phase yet; the smoke test catching the mock-masked `get_order_by_client_id` bug and the reconciliation design (report-only, never adopts unknown state, fail-closed) are exactly right. Three safety items become Phase 5 step-1 pre-work: (1) **crash-window duplicate risk** — submit-succeeds→crash-before-journal leaves no local trace, and blind resubmit relies on Alpaca rejecting duplicate IDs, which its docs guarantee only for *active* orders; a market order that filled instantly may allow ID reuse → duplicate position. Fix: two-phase journaling (PENDING_SUBMIT intent row before submission — models/journal already support the status; resolve via get_order() on restart instead of blind resubmit) + empirically test terminal-ID reuse in the smoke script + reconciliation becomes a mandatory startup gate (halt on unexplained discrepancy) in the Phase 5 engine. (2) **Identity constraint documented**: one order per (strategy, symbol, side, bar-close) — fine for SPEC strategies, but the Phase 6 synthetic crypto trailing-stop cancel/replace flow must design around it. (3) **Suspected crypto symbol-format mismatch**: orders use "BTC/USD", Alpaca positions likely report "BTCUSD" → reconciliation would double-report; verify empirically, normalize at the AlpacaBroker boundary if confirmed. Minor: `list_open_orders` default page limit (50) — set explicit limit; `environment_is_paper` check is a static flag under client injection (derive from base URL in Phase 13 hardening); journal lacks a schema-version table (add before schema evolves); fills table dormant by design (positions derive from orders.filled_quantity) — keep consistent when fill polling arrives. `phase-4-complete` tag missing (again). Confirm the GitHub repo is Private. Phase 5: GO.

- **2026-07-17** — Phase 3 architecture review (Cowork). Independently re-ran full suite: 94/94 pass in sandbox (py3.10 + compat shim). Read every data-layer module line by line. Quality is high; credit to Claude Code for catching the unanchored-`.gitignore` bug my Phase 2 review missed, and for honestly flagging unverified Alpaca assumptions. APPROVED for Phase 4 with conditions: (1) empirical Alpaca verification is step 1 of Phase 4 — nothing has touched the real API yet (no `.env` keys exist; third reminder to Mark); verify calendar ET-naive assumption, end-date inclusivity, feed=iex acceptance, per-symbol IEX bar coverage (USO thinness), timestamp tz. (2) Price-adjustment decision required (see §10) — USO reverse split poisons unadjusted trend backtests. (3) Aggregation is pure-Python O(dates×bars) — fine live, benchmark before Phase 8 bulk backtests; don't optimize prematurely. (4) Tags STILL missing (phase-2-complete, phase-3-complete) — next prompt includes them as step 1. (5) Stale 0-byte `.git/index.lock` present (interrupted git op) — delete if git errors. Noted for Phase 5: a DataFeed interface unifying historical replay + LivePoller was correctly deferred; it becomes necessary when the engine arrives (D1).

- **2026-07-17** — Phase 2 architecture review (Cowork). Independently re-ran config + smoke tests (7/7 in sandbox; logging tests require py3.11+, verified 12/12 on Mark's machine). Config YAMLs match SPEC exactly; strategies disabled by default; hygiene clean (no secrets or caches tracked, honest stubs, conventional commits). APPROVED for Phase 3. Notes: add missing `phase-2-complete` tag; commit pending PROJECT.md diff; tighten `StrategyConfig.parameters` into per-type models in Phase 5; Phase 3 uses polling not websockets (shortest timeframe is 15m); document actual IEX free-tier data behavior per symbol.

- **2026-07-17** — Project kicked off in Cowork. Architecture, roadmap, risk policy drafted; docs created.
- **2026-07-17** — Mark approved the architecture. SPEC.md updated with original bot parameters (1.5σ/1.8σ thresholds, 1.5x volume, 2x/3x ATR trails, risk-on rule, ~10% circuit breaker) marked as to-be-validated. Roadmap restructured to 13 phases. Claude Workflow Strategy added. Phase 1 complete; Phase 2 next.
- **2026-07-17** — Pre-Phase-2 review checkpoint (Cowork). Fixed: execution engine had no roadmap home after the 13-phase restructure — now explicitly in Phase 4. Logged: mean-reversion exit/stop ambiguity, shorting policy, trend-confirmation definition, BTC venue-volume caveat, OneDrive/git contention risk. Confirmed unchanged: architecture D1–D9, strategy specs, risk policy, gates, Code/Cowork split, model strategy, Phase 2 plan.
- **2026-07-17** — Phase 2 complete (Claude Code). Git repo initialized (global identity configured for Mark), package skeleton built (`src/tradebot/` with all 11 subpackages + `brokers/alpaca`, `scripts/`, `tests/`, `pyproject.toml`, `requirements*.txt`), validated configuration system (`config/settings.yaml`, `config/risk.yaml`, 5 `config/strategies/*.yaml` files, `.env.example`, pydantic-validated loader in `src/tradebot/core/config.py`), and centralized structured JSON logging (`src/tradebot/core/logging_config.py` — console + rotating file handlers, both JSON, configurable via `settings.yaml`, extra-field passthrough for future monitoring/reporting). 12/12 tests green, ruff/black clean, 4 commits (`docs: initial project documentation`, `feat: add Phase 2 package skeleton`, `feat: add validated configuration system`, `feat: add structured JSON logging system + update PROJECT.md`). No trading logic, broker integration, or strategy logic implemented — none of that starts until Phase 3+.

- **2026-07-18** — Phase 4 step 5 complete (Claude Code): `AlpacaBroker` implementation. Implements all 6 `BrokerInterface` abstract methods (`health_check`, `get_account`, `get_positions`, `submit_order`, `cancel_order`, `get_order`, `list_open_orders`) over alpaca-py's `TradingClient`, hardcoded `paper=True` (no live-trading capability exists in code — CLAUDE.md rule #8). Every Alpaca `OrderStatus` enum member mapped explicitly to the internal `OrderStatus`; an unrecognized status raises `UnknownOrderStatusError` rather than guessing active/done. Added `BrokerCapabilities` (`brokers/base.py`) — per-asset-class flags (shorting/crypto/trailing-stop/stop-limit support) queryable up front via `AlpacaBroker.get_capabilities()`, not yet promoted to the `BrokerInterface` ABC (no second broker or caller needs it polymorphically yet). `TRAILING_STOP` order submission explicitly raises `NotImplementedError` — `core.models.Order` has no `trail_percent`/`trail_price` fields yet; add both together when a strategy needs it. 20 new tests in `tests/test_alpaca_broker.py` against a fake `TradingClient` built from alpaca-py's real enums/exceptions (not guessed stand-ins). Verified against `tests/test_architecture_boundaries.py` (pre-existing guard: only `brokers/alpaca/` may import the Alpaca SDK). 225/225 tests green, ruff/black clean, 1 commit (`feat: add AlpacaBroker implementation`). Still open before Phase 4 is done: reconciliation logic (`execution/` has only `idempotency.py` + `journal.py`, nothing reconciling the SQLite journal against broker-reported positions on startup — CLAUDE.md rule #5), an order manager wiring signals → sized orders → journal → broker, and the paper smoke test itself (place/cancel a real order end-to-end) — `scripts/verify_alpaca.py` from step 1 is explicitly read-only.

- **2026-07-18** — Phase 4 step 6 complete (Claude Code): `OrderManager` — the single execution path (CLAUDE.md rule #1) wiring the client-order-ID generator (step 3), the SQLite journal (step 4), and `BrokerInterface` (steps 2/5) into one flow. Built test-first (TDD): `tests/test_order_manager.py` and two new `tests/test_journal.py` cases were written and confirmed failing (`ModuleNotFoundError` / `AttributeError`) before any implementation code existed. New `src/tradebot/execution/order_manager.py`: `OrderRequest` (a validated, pydantic-checked trading decision — strategy_id/symbol/side/decision_time/quantity/order_type/time_in_force/prices — deliberately distinct from `core.models.Order`, which requires a `client_order_id` already assigned) and `OrderManager` with `submit_order()` and `sync_order_status()`. `submit_order()`: derives the deterministic `client_order_id` (execution/idempotency.py, untouched), checks the journal first and returns the existing row with no broker call if this exact decision was already submitted (fast-path duplicate prevention), otherwise submits through `BrokerInterface` and journals only the broker-confirmed result — a failed submission is never journaled, so a retry with the same decision safely re-attempts submission with the same ID, relying on the broker's own duplicate-client-order-id rejection as the backstop (the design idempotency.py's own docstring already specifies — not new policy). `sync_order_status()` re-fetches from the broker (source of truth, CLAUDE.md rule #5) and updates the journal; if the broker has no record of a journaled order, that discrepancy is logged and left for reconciliation, not resolved here. Added `OrderJournal.get_strategy_id()` (mirrors the existing `get_canonical_identity()`) so `sync_order_status()` can re-journal without losing the strategy attribution. Execution stays broker-agnostic by construction: `order_manager.py` imports only `brokers.base.BrokerInterface`, verified both by `tests/test_architecture_boundaries.py` (passing) and by testing against a fake `BrokerInterface` implementation, not Alpaca. 19 new tests (17 in `test_order_manager.py` + 2 in `test_journal.py`), 244/244 total tests green, ruff/black clean, 1 commit (`feat: add OrderManager for single-path order execution`). Explicitly out of scope, per plan: startup reconciliation against broker-reported state, strategy logic, risk sizing, portfolio management, live trading. Still open before Phase 4 is done: startup reconciliation (`execution/` still has no logic reconciling the journal against broker-reported positions on process start) and the paper smoke test itself (place/cancel a real order end-to-end via `OrderManager`).

- **2026-07-18** — Phase 4 step 7 complete (Claude Code): startup reconciliation (CLAUDE.md rule #5). Built test-first (TDD): `tests/test_reconciliation.py` (19 tests) written and confirmed failing (`ModuleNotFoundError`) before `reconciliation.py` existed. New `src/tradebot/execution/reconciliation.py`: `Reconciler.run()` compares the journal against `BrokerInterface` for both open orders and positions and returns a `ReconciliationReport` (never raises for discrepancies found — only for a broker communication failure, wrapped as `ReconciliationError`, fail-closed). Six discrepancy types: `ORDER_UNKNOWN_LOCALLY`, `ORDER_MISSING_AT_BROKER`, `ORDER_STATUS_MISMATCH`, `POSITION_UNKNOWN_LOCALLY`, `POSITION_MISSING_AT_BROKER`, `POSITION_QUANTITY_MISMATCH`. The only local write is for `ORDER_STATUS_MISMATCH`, via the existing `OrderManager.sync_order_status()` (broker-read + journal-write only, reused rather than duplicated); every other discrepancy is report-only — an order or position this system can't explain is never adopted into the journal or acted on at the broker. Reconciliation never calls `submit_order`/`cancel_order`, verified both by code (no such calls exist) and by a test whose fake broker raises if either is ever invoked. Mark's 4 review adjustments incorporated: (1) an order absent from `list_open_orders()` is never itself treated as missing — a terminal order legitimately disappears from that list the instant it settles; only `get_order()` (BrokerInterface's documented full-history lookup, per its own docstring, and consistent with how `AlpacaBroker.get_order()` already works via `get_order_by_client_order_id`) returning `None` counts as missing. This is documented in the module docstring as a trusted-but-not-independently-live-reverified assumption, with a dedicated regression test (`test_order_that_became_terminal_at_broker_is_status_mismatch_not_missing`) proving a SUBMITTED→FILLED transition is classified as a status mismatch, never as missing. (2) Position reconciliation computes the expected local position by summing journaled fills signed by side — no separate long/short code path exists, so a short falls out correctly from the sign alone (tested), and quantities are left as unrounded floats with a `1e-8` epsilon so fractional crypto (e.g. BTC/USD) reconciles correctly (tested, including a case beyond epsilon that must still be flagged). No strategy is expected to short yet (SPEC.md is long-only), but the computation itself assumes nothing about that. (3) Idempotency verified with two tests: an unresolved discrepancy type (unknown-locally) reproduces identically on a second `run()` with zero journal writes; a self-correcting status mismatch fixes itself on the first run and produces zero further changes (no duplicate journal rows) on the second. (4) No startup-gate/trading-halt logic was added — `ReconciliationReport` is returned for a future caller to act on; that policy decision is explicitly deferred. 19 new tests, 263/263 total tests green, ruff/black clean, 1 commit (`feat: add startup reconciliation for orders and positions`). Phase 4's "done when" criterion now has one item left: the paper smoke test (place/cancel a real order end-to-end against Mark's paper account).

- **2026-07-18** — Phase 4 step 8 complete (Claude Code): **paper smoke test — Phase 4 COMPLETE.** New `scripts/smoke_test_broker.py`: a manual, non-pytest script (excluded from the automated suite by design — hits the real network API and real paper-account state) that exercises the full execution path end-to-end against Mark's real Alpaca paper account. Gated by a `--confirm` flag — without it, only `health_check()` runs and the script exits; nothing in the project calls this script automatically. Flow: health-check gate (refuses to proceed on any failed check) → submit one 1-share SPY LIMIT BUY at $1.00 (guaranteed far below market, never a MARKET order) through `OrderManager` → verify the deterministic `client_order_id` independently, verify the order at Alpaca via a fresh `get_order()`, verify it in the journal via a fresh `OrderJournal` instance, verify resubmitting the identical decision creates no second order (idempotency proof against the *real* broker, not a fake) → cancel directly via `BrokerInterface` (`OrderManager` has no cancel method by Step 6's deliberate scope decision — not revisited here) → sync the journal via the existing `OrderManager.sync_order_status()` → run `Reconciler` and confirm the smoke-test order raises no discrepancy.

  **Real bug found and fixed:** the first `--confirm` run submitted an order successfully (visible at Alpaca, journaled correctly) but then crashed with `AttributeError: 'TradingClient' object has no attribute 'get_order_by_client_order_id'` — alpaca-py's actual method is `get_order_by_client_id` (confirmed via `dir(TradingClient)`). This method name had been wrong since Phase 4 step 5 (`AlpacaBroker.get_order()`), and the unit test's fake `TradingClient` had independently invented the same wrong name, so `test_alpaca_broker.py` gave false confidence — mocks matched the bug, not reality. This is exactly the class of error the smoke test exists to catch, and it caught it on the first real run. **Immediate action:** before touching anything else, the live open order was canceled directly via the correct SDK method (bypassing the broken `AlpacaBroker.get_order()`), confirmed `CANCELED` at Alpaca. **Fix:** `get_order_by_client_id` corrected in `brokers/alpaca/broker.py`, the fake `TradingClient`'s method renamed to match in `test_alpaca_broker.py` (two call sites), and `reconciliation.py`'s docstring (which cited the wrong method name as the basis for trusting `get_order()`'s full-history behavior) corrected and marked live-verified 2026-07-18. Full suite re-confirmed 263/263 green after the fix, then the smoke test was re-run clean end-to-end.

  **Bonus validation, unplanned:** the second (successful) run's `Reconciler.run()` found and corrected a real discrepancy — the *first* order's journal row was still `submitted` (the crash happened before it could be synced), while the direct-SDK cancellation had already made it `canceled` at Alpaca. Reconciliation detected this `ORDER_STATUS_MISMATCH` and auto-synced it via `OrderManager.sync_order_status()`, exactly as designed — a real-world proof of Step 7 working correctly, not just against unit-test fakes. Final state verified directly: zero open orders at the broker, both smoke-test orders (`tb-25621c83...`, `tb-96b48d96...`) `canceled` in both the broker and the journal.

  No strategy logic, risk changes, or live-trading pathway were added — `AlpacaBroker` still hardcodes `paper=True` with no override, exactly as before. 263/263 tests green (no new pytest tests added — the smoke script is intentionally excluded, per its own docstring, from the automated suite), ruff/black clean, 1 commit. **Phase 4 is now complete**: `BrokerInterface` + `AlpacaBroker`, idempotent client order IDs, the SQLite journal, `OrderManager`, startup reconciliation, and now an empirically-verified paper order lifecycle (submit → verify → idempotent-resubmit → cancel → reconcile), all proven against the real Alpaca paper API, not just mocks. Recommended (not actioned) follow-up for a future session: a lightweight contract test asserting the fake `TradingClient`'s method names actually exist on the real SDK class, so a renamed/misspelled SDK call fails fast in `pytest` instead of waiting for a live smoke test to find it.

- **2026-07-17** — Phase 3 complete (Claude Code). Verified Alpaca's actual free-tier data behavior against official docs/forum before building anything (§11) — no server-side RTH filter on multi-hour bars was the key finding, confirming the design. Built: extensible `Timeframe` (amount+unit+anchor, not a fixed enum of 3 shapes — anchor derives from the new `SymbolConfig.market_type`, so future instruments need no code change); `Bar` model with UTC/OHLC validation and preserved `is_partial`; `MarketCalendar` with DST-safe (zoneinfo-based) session lookup, disk-cached, backed by `AlpacaCalendarBackend` (ET->UTC conversion verified against alpaca-py's actual `Calendar` model source); `aggregation.py` as the single session-/calendar-anchored aggregation path used by both backtest and live (proven identical via a test running both call patterns over the same fixture); `validation.py` for series-level gap/ordering/duplicate checks; a deterministic Parquet `BarCache` with corruption detection; `AlpacaHistoricalClient` (pagination confirmed handled internally by alpaca-py's SDK, so not reimplemented; added its own exponential-backoff-with-jitter retry, verified against the real `APIError` contract); `LivePoller` (scheduled polling only, no websockets, self-healing via lookback+dedupe). Fixed a real pre-existing bug along the way: `.gitignore`'s unanchored `data/`/`logs/` rules had silently kept `src/tradebot/data/__init__.py` out of every commit since Phase 2 — anchored to `/data/`, `/logs/`, `/reports/*`. Final integration test proves correct bars (incl. the GLD/USO 6.5h-session -> 1 full 4h + 1 partial 2.5h bar split) for all 5 real configured symbols. 94/94 tests green, ruff/black clean, 8 commits. Scope held exactly to the 7 allowed items (models, calendar, aggregation, Alpaca retrieval, caching, validation, polling) — no `DataFeed` unifying interface added since it wasn't on the approved list; strategies/risk/execution/portfolio/brokers remain untouched Phase 2 stubs. Not yet empirically verified against a live Alpaca connection — no `.env` credentials exist yet; flagged for Phase 4.

## 13. Phase 6 architecture (approved 2026-07-18, not yet implemented)

Approved by Mark after three review rounds. This section is the durable record of the approved design; `SPEC.md`'s strategy parameters remain the initial-target hypotheses this implements — nothing here is assumed profitable before Phases 8–9. **Implementation has not started.** Step 1 (§13.10) requires Mark's separate go-ahead, per CLAUDE.md phase discipline.

### 13.1 Module architecture

```
strategies/
  errors.py              # StrategyInputError, BarContextMismatchError, ConflictingBarError, OutOfOrderBarError
  base.py                # Strategy ABC + shared _advance() gate + registry + build_strategies_from_config()
  registry_bootstrap.py  # bootstrap_strategy_registry() — the one place that imports all 3 concrete modules
  indicators.py           # RollingMeanStd, EMA, ATR, RollingHighLow, RollingVolumeAverage (pure, Bar-free)
  mean_reversion.py       # MeanReversionStrategy — spy_mean_reversion, qqq_mean_reversion
  momentum_breakout.py    # MomentumBreakoutStrategy — btc_momentum_breakout
  trend_following.py      # TrendFollowingStrategy — gld_trend_following, uso_trend_following (one class, two configs)
```

`on_bar()` remains the sole abstract method on `Strategy` (CLAUDE.md D2) — `_advance()` is a concrete helper subclasses call, not a second required override. `strategies/` continues to import only `core.models`/`core.timeframe`/`core.config` — `test_architecture_boundaries.py`'s existing `rglob` scan already covers every new file with zero test-infrastructure changes.

### 13.2 Shared bar validation/gating algorithm

`Strategy.__init__` adds `self._last_bar: Bar | None = None` and `self._eligible_bars_seen: int = 0`. `Strategy._advance(self, bar) -> bool`, called first inside every concrete `on_bar()`, in this exact order:

1. **Context check, always first, including the very first bar this instance ever sees:** `bar.symbol != self.symbol` or `bar.timeframe != self.timeframe` → raise `BarContextMismatchError`, before any comparison or mutation.
2. If no prior bar recorded (`self._last_bar is None`): nothing to compare against — go to step 4.
3. Else, compare `bar` to `self._last_bar`:
   - Same interval (`start`/`end` both equal) and full field equality (`bar == self._last_bar`, frozen-pydantic value equality) → **duplicate**: return `False`, zero mutation.
   - Same interval, any field differs (OHLCV, `is_partial`, etc.) → raise `ConflictingBarError`, before mutation.
   - `bar.start < self._last_bar.end` (older/overlapping, different interval) → raise `OutOfOrderBarError`, before mutation.
   - Else (`bar.start >= self._last_bar.end`) → forward, gap permitted, accept.
4. On accept: `self._last_bar = bar`. If `bar.is_partial`: return `False` (seen, nothing else mutates — Option B, §10). Else: `self._eligible_bars_seen += 1`; return `True`.

Deduplication compares only against the immediately-previous accepted bar (O(1) state) — matches Phase 5's `DataFeed` forward-only contract; not a full-history set.

### 13.3 Indicator mathematics and warm-up table

All five are pure (primitive floats in, no `Bar`/`Signal`/`Strategy` references), updated only with eligible (non-partial) bars.

- **`RollingMeanStd(window)`** — deque of eligible closes, `maxlen=window`. `value()` → `None` until `len==window`; else `(mean, population_stdev)` (`ddof=0`).
- **`RollingHighLow(window)`** — deque of `(high,low)`. `high()`/`low()` → `None` until `len==window`; else `max`/`min`.
- **`RollingVolumeAverage(window)`** — deque of volumes. `average()` → `None` until `len==window`; else mean.
- **`EMA(period)`** — `alpha = 2/(period+1)`, **SMA-seeded**: updates 1..period-1 buffer the close, `value()` is `None`; update `period` seeds `value = mean(first period closes)`; update `period+1`+ applies `value = alpha*close + (1-alpha)*value`.
- **`ATR(period)`** — Wilder. `TR_t = max(high-low, |high-prev_close|, |low-prev_close|)`; first eligible bar (no `prev_close`): `TR_1 = high_1-low_1`. Seed at update `period`: `value = mean(TR_1..TR_period)`. Update `period+1`+: `value = (value*(period-1)+TR_t)/period`.

| Indicator | Seed | First defined | Strategy-observed first usable read |
|---|---|---|---|
| `RollingMeanStd(N)` | none | update `#N` | eligible bar `N+1` (read-before-update) |
| `RollingHighLow(P)` | none | update `#P` | eligible bar `P+1` (read-before-update) |
| `RollingVolumeAverage(V)` | none | update `#V` | eligible bar `V+1` (read-before-update) |
| `EMA(T)` | SMA of first T | update `#T` | eligible bar `T` (update-before-read, current-bar-inclusive) |
| `ATR(T)` | SMA of first T TRs | update `#T` | eligible bar `T` (update-before-read, current-bar-inclusive) |

EMA and ATR are current-bar-inclusive by design (a "50 EMA"/"14-period ATR" conventionally includes today's bar — this is the indicator's definition, not contamination, unlike a fixed threshold a single bar could self-satisfy). Mean-reversion's stdev, momentum breakout's rolling high/low and volume average are strictly prior-bar-only (read before that bar's own update) to prevent an extreme current bar from validating itself against its own threshold.

### 13.4 Per-strategy formulas

Common: `_advance()` gates first (§13.2). Entry/exit are structurally mutually exclusive via `_long_signal_episode_active` (§13.5), so at most one `Signal` per bar is guaranteed by control flow.

**Mean reversion (SPY, QQQ), long-only.** State: `RollingMeanStd(moving_average_period)`.
- Entry (not in episode): `close <= mean - entry_threshold_sigma * population_std` → `ENTER_LONG`.
- Exit (in episode): `close >= mean` → `EXIT_LONG`.
- Update `rolling.update(close)` last. Upper band is intentionally unused (long-only). No stop-loss parameter (protective stops are Phase 7's job).

**Momentum breakout (BTC/USD), long-only.** State: `RollingHighLow(breakout_period)`, `RollingVolumeAverage(volume_period)`, `ATR(atr_period)`, `_highest_high_since_signal_episode`.
- `atr.update(...)` first (current-bar-inclusive).
- Entry (not in episode): `close > prior_rolling_high` AND `volume >= volume_multiple * prior_rolling_average_volume` → `ENTER_LONG`, seed peak `= bar.high`.
- Exit (in episode): peak ratchets to `max(peak, bar.high)`; `close <= peak - atr_trail_multiple * current_atr` → `EXIT_LONG`, reset peak.
- `rolling_high_low`/`rolling_volume.update(...)` last, after the entry read.

**Trend following (GLD, USO — one class, two configs), long-only.** State: `EMA(fast_ema_period)`, `EMA(slow_ema_period)`, `ATR(atr_period)`, `_highest_high_since_signal_episode`.
- `ema_fast`, `ema_slow`, `atr` all update first (current-bar-inclusive).
- Entry (not in episode) requires **all three**, exactly:
  - `fast_ema > slow_ema`
  - `close > fast_ema`
  - `close > slow_ema`
  → `ENTER_LONG`, seed peak `= bar.high`.
- Exit (in episode): peak ratchets to `max(peak, bar.high)`; `close <= peak - atr_trail_multiple * current_atr` → `EXIT_LONG`, reset peak. An EMA-relationship flip alone never exits — SPEC.md specifies only the ATR trail for GLD/USO; no second exit trigger is added.

### 13.5 Market-derived signal-episode semantics

`_long_signal_episode_active: bool` means only *"this strategy has already emitted `ENTER_LONG` during the current market-condition episode"* — set only by this strategy's own emissions, never by, or informed by, whether an order was accepted, filled, or reflects a real position. `_highest_high_since_signal_episode` means *"highest bar high since the entry-signal episode began"* — anchored to the strategy's own signal history, never a fill or entry price; the ATR-trail formula never references either. A rejected/never-filled `ENTER_LONG` can still legitimately produce a later spurious `EXIT_LONG` — intended, not a bug: a future portfolio-aware orchestration layer determines whether either recommendation is applicable to actual holdings, not the strategy itself.

### 13.6 Typed configuration & constraints

```python
class MeanReversionParameters(BaseModel):        # unchanged
    moving_average_period: int = Field(ge=2)
    entry_threshold_sigma: float = Field(gt=0)
    exit_target: Literal["mean"]

class MomentumBreakoutParameters(BaseModel):
    breakout_period: int = Field(ge=1)
    volume_multiple: float = Field(gt=0)
    volume_period: int = Field(default=20, ge=1)   # NEW, decoupled from breakout_period
    atr_trail_multiple: float = Field(gt=0)
    atr_period: int = Field(default=14, ge=1)      # NEW

class TrendFollowingParameters(BaseModel):
    fast_ema_period: int = Field(ge=1)
    slow_ema_period: int                            # must exceed fast_ema_period (cross-field validator)
    atr_trail_multiple: float = Field(gt=0)
    atr_period: int = Field(default=14, ge=1)      # NEW
```

`extra="forbid"` unchanged on all three. YAML additions still pending implementation: `btc_momentum_breakout.yaml` gains `volume_period: 20`, `atr_period: 14`; `gld_trend_following.yaml`/`uso_trend_following.yaml` each gain `atr_period: 14`; mean-reversion YAMLs unchanged.

### 13.7 Registration bootstrap

New `strategies/registry_bootstrap.py::bootstrap_strategy_registry()` imports the three concrete strategy modules (for their `@register_strategy` side effect) — the only place in the codebase that does. `build_strategies_from_config()` calls it via a function-local import (avoids a circular top-level import through `base.py`) before any registry lookup. Decorator-based registration and the existing duplicate-registration guard are unchanged — no if/elif dispatch anywhere. Idempotent via Python's module cache; adding a 4th strategy type means editing this one file's one line.

### 13.8 Fail-stop operating contract

- `_advance()` accepts and records a bar (§13.2 step 4) before concrete strategy processing completes.
- Any unexpected exception raised after an eligible bar has been accepted is **fatal to that strategy-processing run**.
- The caller must stop and must not retry the same bar against the same strategy instance.
- Future recovery must rebuild strategy state and replay eligible bars from an authoritative source (not attempted in Phase 6).
- **No transactional rollback or recovery machinery is built in Phase 6** — deliberately out of scope, deferred to whichever future phase owns crash recovery for the strategy layer.

### 13.9 Approved decisions

Long-only strategies · market-derived `_long_signal_episode_active` semantics · no assumed orders/fills/portfolio positions · shared symbol/timeframe + duplicate/conflict/order gate (§13.2) · full-Bar equality for duplicate detection · typed strategy-input exceptions (`BarContextMismatchError`/`ConflictingBarError`/`OutOfOrderBarError`, all `StrategyInputError`) · partial-bar Option B (bookkeeping only, PROJECT.md §10) · population standard deviation · SMA-seeded EMA · Wilder ATR with SMA true-range seed · exact indicator warm-up boundaries (§13.3 table) · prior-only mean-reversion/breakout/volume references · current-bar-inclusive EMA and ATR · exact comparison boundaries (§13.4) · highest market high since the `ENTER_LONG` signal episode as the ATR-trail anchor · strict Pydantic parameter constraints (§13.6) · explicit idempotent registration bootstrap (§13.7) · immediate-previous-bar deduplication scope · forward gaps permitted · same-interval changed payload treated as a conflict · mean-reversion upper band intentionally unused · ATR-trailing exits only for momentum breakout and trend following (mean reversion exits at the mean, no ATR involvement at all) · future portfolio-aware orchestration determines whether recommendations apply to actual holdings.

### 13.10 Seven-step implementation sequence

Each step: tests first → focused implementation → complete suite → Ruff → Black → secret/status check → feature/docs commits as appropriate → push → stop for review.

1. Strategy input exceptions and shared bar gate.
2. Complete indicator library.
3. Typed configuration and explicit YAML values only.
4. Mean-reversion strategy.
5. Momentum-breakout strategy.
6. Trend-following strategy.
7. Registration bootstrap (§13.7) and its fresh-process registration test, then cross-strategy integration, architecture verification, documentation close-out, and `phase-6-complete` tag.

**Dependency-order correction (2026-07-18):** Step 3 originally bundled the registration bootstrap with typed configuration. It was split out: `registry_bootstrap.py`, the bootstrap call inside `build_strategies_from_config()`, and the fresh-process registration test are deferred to Step 7, because the bootstrap module imports the three concrete strategy modules that Steps 4–6 create — it cannot be built or tested before they exist. Step 3 now covers typed parameter validation and explicit YAML values only.

### 13.11 Phase 6 done-when integration requirement

`tests/test_phase6_integration.py` (not yet written) is Phase 6's own done-when criterion, mirroring Phase 5's closing integration test. It must exercise all 5 real enabled configurations end-to-end through: real strategy YAML → typed `StrategyConfig` parsing → the production registry bootstrap (§13.7) → `build_strategies_from_config()` → `HistoricalDataFeed` → each real `Strategy.on_bar()` → immutable, broker-agnostic `Signal`s. It must use deterministic synthetic bar sequences and prove that SPY, QQQ, BTC/USD, GLD, and USO each emit their expected entry and exit recommendations using their actual committed YAML parameters — not mocked strategies, not hand-constructed signals.
