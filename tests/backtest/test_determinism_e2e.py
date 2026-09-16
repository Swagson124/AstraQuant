"""All-five-strategy determinism proof (Phase 8 Task 9, plan Task 9 packet
A): two fresh, differently-located output directories, built from the real
`run_backtest` composition over real fixture bars and the real committed
strategy classes, must produce the identical run ID and byte-identical
artifacts.

Drives the real committed `config/strategies/*.yaml` strategy classes --
never the committed files themselves, which stay `enabled: false` (Gate A
pending) -- from a fresh, local, temporary copy of that same committed
content with only that one local copy's own `enabled` flag flipped to
`true`. `tradebot.backtest.runner.run_backtest`'s own `runtime_config_dir`
parameter (this remediation's smallest explicit local composition seam) is
the real production entry point this uses -- never a global monkeypatch of
`build_strategies_from_config` standing in as if it were that seam (that
pattern remains reserved for `tests/backtest/test_runner.py`'s own narrower,
structural composition proofs).

This lane proves byte-identical determinism across fresh output
directories/temporary strategy-config copies *under real, nonzero-cost
accounting*: `_write_backtest_config`'s own explicit half-spread/slippage/
commission drive every one of the five streams to a real, filled, closed
round trip (`_assert_full_five_stream_accounting`), so determinism here is
proven over genuine commission/cost-impact-bearing artifact content, not
merely over an all-zero placeholder that would leave those fields
untested. `tests/backtest/test_all_strategies_e2e.py` remains the separate,
narrower proof that the shared engine/gateway/admission path itself is
wired correctly (real risk/protective-stop routing, order-type/TIF
assertions) -- this lane's own scope is byte-identical determinism of the
complete artifact set, including its cost-bearing fields.

`tests.backtest.fixtures` is imported at module scope, mirroring `tests/
backtest/test_all_strategies_e2e.py`'s own identical, already-established
convention: its own top-level `tradebot.backtest.feed` import transitively
reaches `tradebot.core.calendar`, uncollectible in this repository's
documented Windows/Python 3.14 tzdata-less test environment (see
`tests/backtest/test_runner.py`'s own module docstring) -- this file is
subject to that identical, pre-existing, environment-only gap.
"""

from __future__ import annotations

import hashlib
import json
import shutil
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from tests.backtest import fixtures as fx
from tradebot.backtest.config import BacktestConfig, CostConfig
from tradebot.backtest.runner import run_backtest
from tradebot.core.config import DEFAULT_CONFIG_DIR
from tradebot.execution.admission.risk_context_service import RiskContextService

_STARTING_CASH = Decimal("100000")

_EXPECTED_STRATEGY_SYMBOL_PAIRS = frozenset(
    {
        ("spy_mean_reversion", "SPY"),
        ("qqq_mean_reversion", "QQQ"),
        ("btc_momentum_breakout", "BTC/USD"),
        ("gld_trend_following", "GLD"),
        ("uso_trend_following", "USO"),
    }
)

EXPECTED_ARTIFACT_NAMES = frozenset(
    {
        "activity.json",
        "config.json",
        "control_activations.jsonl",
        "equity_curve.jsonl",
        "execution_results.jsonl",
        "metrics.json",
        "provenance.json",
        "round_trip_trades.jsonl",
        "strategy_comparison.json",
        "manifest.json",
    }
)


def _write_local_enabled_strategy_config_dir(tmp_path: Path) -> Path:
    """Copies the real committed `config/settings.yaml` and every real
    committed `config/strategies/*.yaml` file verbatim into a fresh local
    directory, flipping only each copy's own `enabled: false` line to
    `enabled: true` -- the committed files under `config/` are never opened
    for writing. `settings.yaml` (symbol -> market_type) is required
    alongside `strategies/` by `build_strategies_from_config`'s own
    `load_settings`/`load_strategy_configs` calls."""
    local_config_dir = tmp_path / "local-config"
    local_strategies_dir = local_config_dir / "strategies"
    local_strategies_dir.mkdir(parents=True)
    shutil.copyfile(DEFAULT_CONFIG_DIR / "settings.yaml", local_config_dir / "settings.yaml")
    shutil.copyfile(DEFAULT_CONFIG_DIR / "risk.yaml", local_config_dir / "risk.yaml")
    strategies_source_dir = DEFAULT_CONFIG_DIR / "strategies"
    for source_path in sorted(strategies_source_dir.glob("*.yaml")):
        payload = yaml.safe_load(source_path.read_text(encoding="utf-8"))
        assert payload["enabled"] is False, (
            f"{source_path.name}: expected the committed enabled: false (Gate A pending); "
            f"got {payload['enabled']!r} -- refusing to build a determinism proof against an "
            "unexpectedly already-enabled committed strategy"
        )
        payload["enabled"] = True
        (local_strategies_dir / source_path.name).write_text(
            yaml.safe_dump(payload, sort_keys=False), encoding="utf-8"
        )
    return local_config_dir


def _all_five_streams() -> tuple[fx.FixtureStream, ...]:
    return (
        fx.spy_mean_reversion_stream(),
        fx.qqq_mean_reversion_stream(),
        fx.btc_momentum_breakout_stream(),
        fx.gld_trend_following_stream(),
        fx.uso_trend_following_stream(),
    )


def _write_stream_data_files(tmp_path: Path, streams: tuple[fx.FixtureStream, ...]) -> list[Path]:
    import json

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    paths = []
    for stream in streams:
        path = data_dir / f"{stream.symbol.replace('/', '-').lower()}.jsonl"
        path.write_text(
            "\n".join(json.dumps(bar.model_dump(mode="json")) for bar in stream.bars) + "\n",
            encoding="utf-8",
        )
        paths.append(path)
    return paths


def _write_backtest_config(tmp_path: Path, name: str) -> Path:
    """Real, explicit nonzero half-spread/slippage/commission (Task 9
    remediation): this lane's own byte-identical-determinism claim must hold
    under genuine net-cost accounting, not only under a zero-cost model that
    would never actually exercise `BacktestArtifactWriter`'s own commission/
    cost-impact-bearing fields. Safe now because of two production fixes
    this same remediation put in place in `SimulatedExecutionHandler.
    _plan_fill_one` (`src/tradebot/backtest/execution.py`): re-quantizing a
    cost-adjusted fill price to the symbol's own `price_scale` (it was
    previously left at the cost model's own coarser internal scale), and
    capping a LIMIT order's cost-adjusted execution price at its own limit
    price (a nonzero cost could otherwise pessimistically push a BUY fill
    *above* its own limit, which the real protective-exit-handoff
    relationship-authority graph correctly rejects as incoherent parent-
    entry evidence). Neither fix existed the first time nonzero costs were
    ever combined with a real admission path in this repository's test
    history; both are exercised by every run this module drives."""
    path = tmp_path / name
    config = BacktestConfig(
        starting_cash=_STARTING_CASH,
        costs=CostConfig(
            half_spread_bps=Decimal("5"),
            slippage_bps=Decimal("3"),
            commission_per_order=Decimal("1.00"),
            commission_per_unit=Decimal("0.005"),
            commission_minimum=Decimal("1.00"),
        ),
    )
    path.write_text(yaml.safe_dump(config.model_dump(mode="json")), encoding="utf-8")
    return path


def _read_jsonl(path: Path) -> list[dict]:
    return [
        json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()
    ]


def _read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def _assert_full_five_stream_accounting(result_dir: Path) -> None:
    """Task 9 remediation (Important 4): a real `run_backtest` composition
    over all five fixture streams, driven by `_write_backtest_config`'s own
    nonzero costs, must produce exactly one round trip per stream -- both
    legs of every entry are filled and closed within this corpus's own
    settle bar/synchronous protective-stop fill (see `tests/backtest/
    fixtures.py`'s own mean-reversion settle-bar docstring) -- with real,
    nonzero commission on every one of the ten execution-result legs,
    ending flat (no open inventory: cash == equity on the final equity
    point) and exactly reconciled (cash == starting_cash + the sum of every
    round trip's own `realized_pnl`, and `metrics.trades.net_profit` --
    already net of both legs' commissions per `RoundTripTrade`'s own
    docstring -- agrees with that identical sum)."""
    execution_results = _read_jsonl(result_dir / "execution_results.jsonl")
    round_trip_trades = _read_jsonl(result_dir / "round_trip_trades.jsonl")
    metrics = _read_json(result_dir / "metrics.json")
    equity_curve = _read_jsonl(result_dir / "equity_curve.jsonl")

    assert len(execution_results) == 10, (
        f"expected exactly 10 execution results (5 streams x entry+exit fill), got "
        f"{len(execution_results)}: {[er['instruction_id'] for er in execution_results]}"
    )
    assert len(round_trip_trades) == 5, (
        f"expected exactly 5 round trips (one fully-closed entry per stream), got "
        f"{len(round_trip_trades)}"
    )
    assert metrics["trades"]["trade_count"] == 5

    strategy_symbol_pairs = {(rt["strategy_id"], rt["symbol"]) for rt in round_trip_trades}
    assert strategy_symbol_pairs == _EXPECTED_STRATEGY_SYMBOL_PAIRS

    assert all(
        Decimal(er["commission"]) > 0 for er in execution_results
    ), "every execution result must carry the real nonzero configured commission"
    assert all(
        Decimal(rt["entry_commission"]) > 0 and Decimal(rt["exit_commission"]) > 0
        for rt in round_trip_trades
    ), "every round trip must carry real nonzero commission on both legs"

    last_point = equity_curve[-1]
    ending_cash = Decimal(last_point["cash"])
    ending_equity = Decimal(last_point["equity"])
    assert ending_cash == ending_equity, (
        "ending position must be flat: no open inventory means no unrealized mark, so "
        "cash and equity must be exactly equal on the final equity point"
    )

    total_realized_pnl = sum((Decimal(rt["realized_pnl"]) for rt in round_trip_trades), Decimal(0))
    assert ending_cash == _STARTING_CASH + total_realized_pnl, (
        "ending cash must exactly reconcile to starting cash plus every round trip's own "
        "net-of-commission realized_pnl"
    )
    assert metrics["trades"]["net_profit"] == pytest.approx(float(total_realized_pnl))


def test_two_fresh_output_dirs_produce_the_identical_run_id_and_byte_identical_artifacts(
    tmp_path: Path,
) -> None:
    streams = _all_five_streams()
    data_paths = _write_stream_data_files(tmp_path, streams)

    dir_a_root = tmp_path / "a"
    dir_a_root.mkdir()
    strategy_config_dir_a = _write_local_enabled_strategy_config_dir(dir_a_root)
    backtest_config_path_a = _write_backtest_config(dir_a_root, "config.yaml")

    RiskContextService._reset_for_testing()
    try:
        result_a = run_backtest(
            backtest_config_path_a,
            data_paths,
            dir_a_root / "out",
            runtime_config_dir=strategy_config_dir_a,
        )
    finally:
        RiskContextService._reset_for_testing()

    # A second, entirely separate temporary root: its own copy of the
    # committed strategy config (byte-identical content, a different path),
    # its own copy of the backtest config, and its own fresh output
    # directory -- proving path independence, not merely output-dir
    # independence.
    dir_b_root = tmp_path / "somewhere" / "else" / "b"
    dir_b_root.mkdir(parents=True)
    strategy_config_dir_b = _write_local_enabled_strategy_config_dir(dir_b_root)
    backtest_config_path_b = _write_backtest_config(dir_b_root, "config.yaml")

    RiskContextService._reset_for_testing()
    try:
        result_b = run_backtest(
            backtest_config_path_b,
            data_paths,
            dir_b_root / "out",
            runtime_config_dir=strategy_config_dir_b,
        )
    finally:
        RiskContextService._reset_for_testing()

    assert result_a.name == result_b.name
    names_on_disk = {p.name for p in result_a.iterdir()}
    assert names_on_disk == EXPECTED_ARTIFACT_NAMES
    for name in EXPECTED_ARTIFACT_NAMES:
        content_a = (result_a / name).read_bytes()
        content_b = (result_b / name).read_bytes()
        assert content_a == content_b, f"{name} differs between fresh output directories"

    activity_digests = []
    for run_dir in (result_a, result_b):
        activity_bytes = (run_dir / "activity.json").read_bytes()
        assert activity_bytes == (
            json.dumps(
                json.loads(activity_bytes), sort_keys=True, separators=(",", ":"), allow_nan=False
            )
            + "\n"
        ).encode("utf-8")
        manifest = json.loads((run_dir / "manifest.json").read_bytes())
        entries = [entry for entry in manifest["files"] if entry["name"] == "activity.json"]
        assert len(entries) == 1
        assert entries[0]["sha256"] == hashlib.sha256(activity_bytes).hexdigest()
        activity_digests.append(entries[0]["sha256"])
    assert activity_digests[0] == activity_digests[1]

    _assert_full_five_stream_accounting(result_a)


def test_strategy_config_content_participates_in_run_identity(tmp_path: Path) -> None:
    """Task 9 remediation (Important 3): two runs over the identical
    data/BacktestConfig but genuinely different strategy-config content
    (here, a real parameter changed in the local copy only) must never
    collide on the same run ID -- `build_run_id`'s own pre-Task-9 identity
    never hashed strategy-config content at all, so introducing
    `strategy_config_dir` as a real composition input made that a genuine
    identity gap; this proves it is closed."""
    streams = _all_five_streams()
    data_paths = _write_stream_data_files(tmp_path, streams)

    baseline_root = tmp_path / "baseline"
    baseline_root.mkdir()
    baseline_strategy_dir = _write_local_enabled_strategy_config_dir(baseline_root)
    baseline_backtest_config = _write_backtest_config(baseline_root, "config.yaml")

    changed_root = tmp_path / "changed"
    changed_root.mkdir()
    changed_strategy_dir = _write_local_enabled_strategy_config_dir(changed_root)
    changed_backtest_config = _write_backtest_config(changed_root, "config.yaml")
    spy_config_path = changed_strategy_dir / "strategies" / "spy_mean_reversion.yaml"
    payload = yaml.safe_load(spy_config_path.read_text(encoding="utf-8"))
    payload["parameters"]["moving_average_period"] += 1
    spy_config_path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")

    RiskContextService._reset_for_testing()
    try:
        result_baseline = run_backtest(
            baseline_backtest_config,
            data_paths,
            baseline_root / "out",
            runtime_config_dir=baseline_strategy_dir,
        )
    finally:
        RiskContextService._reset_for_testing()

    RiskContextService._reset_for_testing()
    try:
        result_changed = run_backtest(
            changed_backtest_config,
            data_paths,
            changed_root / "out",
            runtime_config_dir=changed_strategy_dir,
        )
    finally:
        RiskContextService._reset_for_testing()

    assert result_baseline.name != result_changed.name


def test_risk_config_content_participates_in_run_identity(tmp_path: Path) -> None:
    """Task 9 remediation: `runtime_config_dir/risk.yaml` content must
    participate in run identity exactly like strategy-config content
    already does (see `test_strategy_config_content_participates_in_run_
    identity`) -- `BacktestRunProvenance.risk_config` is real, hashed
    `RiskConfig` content, never a placeholder or an unused field."""
    streams = _all_five_streams()
    data_paths = _write_stream_data_files(tmp_path, streams)

    baseline_root = tmp_path / "baseline"
    baseline_root.mkdir()
    baseline_strategy_dir = _write_local_enabled_strategy_config_dir(baseline_root)
    baseline_backtest_config = _write_backtest_config(baseline_root, "config.yaml")

    changed_root = tmp_path / "changed"
    changed_root.mkdir()
    changed_strategy_dir = _write_local_enabled_strategy_config_dir(changed_root)
    changed_backtest_config = _write_backtest_config(changed_root, "config.yaml")
    risk_path = changed_strategy_dir / "risk.yaml"
    payload = yaml.safe_load(risk_path.read_text(encoding="utf-8"))
    payload["max_drawdown_circuit_breaker_pct"] = (
        float(payload["max_drawdown_circuit_breaker_pct"]) + 0.5
    )
    risk_path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")

    RiskContextService._reset_for_testing()
    try:
        result_baseline = run_backtest(
            baseline_backtest_config,
            data_paths,
            baseline_root / "out",
            runtime_config_dir=baseline_strategy_dir,
        )
    finally:
        RiskContextService._reset_for_testing()

    RiskContextService._reset_for_testing()
    try:
        result_changed = run_backtest(
            changed_backtest_config,
            data_paths,
            changed_root / "out",
            runtime_config_dir=changed_strategy_dir,
        )
    finally:
        RiskContextService._reset_for_testing()

    assert result_baseline.name != result_changed.name


def test_settings_content_participates_in_run_identity(tmp_path: Path) -> None:
    """Task 9 remediation: `runtime_config_dir/settings.yaml` content must
    participate in run identity exactly like strategy-config content
    already does (see `test_strategy_config_content_participates_in_run_
    identity`) -- `BacktestRunProvenance.settings` is real, hashed
    `Settings` content, never a placeholder or an unused field."""
    streams = _all_five_streams()
    data_paths = _write_stream_data_files(tmp_path, streams)

    baseline_root = tmp_path / "baseline"
    baseline_root.mkdir()
    baseline_strategy_dir = _write_local_enabled_strategy_config_dir(baseline_root)
    baseline_backtest_config = _write_backtest_config(baseline_root, "config.yaml")

    changed_root = tmp_path / "changed"
    changed_root.mkdir()
    changed_strategy_dir = _write_local_enabled_strategy_config_dir(changed_root)
    changed_backtest_config = _write_backtest_config(changed_root, "config.yaml")
    settings_path = changed_strategy_dir / "settings.yaml"
    payload = yaml.safe_load(settings_path.read_text(encoding="utf-8"))
    payload["execution"]["crypto_protective_stop_limit_buffer_bps"] += 1
    settings_path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")

    RiskContextService._reset_for_testing()
    try:
        result_baseline = run_backtest(
            baseline_backtest_config,
            data_paths,
            baseline_root / "out",
            runtime_config_dir=baseline_strategy_dir,
        )
    finally:
        RiskContextService._reset_for_testing()

    RiskContextService._reset_for_testing()
    try:
        result_changed = run_backtest(
            changed_backtest_config,
            data_paths,
            changed_root / "out",
            runtime_config_dir=changed_strategy_dir,
        )
    finally:
        RiskContextService._reset_for_testing()

    assert result_baseline.name != result_changed.name
