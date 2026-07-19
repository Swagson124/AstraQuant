"""Registration bootstrap tests (PROJECT.md §13.7, Phase 6 Step 7).

Proves the production registration path works in a genuinely fresh
Python process — not just in-process with modules already imported by
earlier tests — since Python's module cache means importing an
already-imported strategy module a second time does not rerun its
`@register_strategy(...)` decorator. By the time any test in this suite
runs, pytest has already *collected* (imported) every test module,
including tests/strategies/test_mean_reversion.py etc., which means the
three concrete strategy modules are already permanently registered in
the live `_STRATEGY_REGISTRY` before this file's tests execute — so
in-process tests here deliberately never clear that registry and rely
on it, while the "starts from nothing" and "genuine conflict" guarantees
are proven in a real subprocess, which has no such prior import history.
"""

from __future__ import annotations

import json
import subprocess
import sys
import textwrap
from pathlib import Path

import yaml

from tradebot.strategies import base as strategy_base
from tradebot.strategies.base import build_strategies_from_config
from tradebot.strategies.mean_reversion import MeanReversionStrategy
from tradebot.strategies.momentum_breakout import MomentumBreakoutStrategy
from tradebot.strategies.registry_bootstrap import bootstrap_strategy_registry
from tradebot.strategies.trend_following import TrendFollowingStrategy

REPO_ROOT = Path(__file__).resolve().parents[2]


def _copy_real_config_dir(tmp_path: Path, *, enable_strategy_types: set[str]) -> Path:
    """Copies the real committed config/ directory into an isolated tmp_path,
    enabling only the given strategy_types in the copies (real production
    files under config/ are never modified)."""
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "strategies").mkdir()

    (config_dir / "settings.yaml").write_text(
        (REPO_ROOT / "config" / "settings.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    for source in sorted((REPO_ROOT / "config" / "strategies").glob("*.yaml")):
        data = yaml.safe_load(source.read_text(encoding="utf-8"))
        if data["strategy_type"] in enable_strategy_types:
            data["enabled"] = True
        (config_dir / "strategies" / source.name).write_text(yaml.safe_dump(data), encoding="utf-8")

    return config_dir


# --- In-process: the three built-in modules are already registered by the
# time this test runs (pytest collection already imported their test
# modules), so these tests prove idempotency and correct dispatch against
# that already-populated, undisturbed registry — never a cleared one. ---


def test_bootstrap_is_idempotent_when_called_twice_undisturbed():
    bootstrap_strategy_registry()
    bootstrap_strategy_registry()

    assert strategy_base._STRATEGY_REGISTRY["mean_reversion"] is MeanReversionStrategy
    assert strategy_base._STRATEGY_REGISTRY["momentum_breakout"] is MomentumBreakoutStrategy
    assert strategy_base._STRATEGY_REGISTRY["trend_following"] is TrendFollowingStrategy


def test_build_strategies_from_config_bootstraps_registry_itself(tmp_path):
    """build_strategies_from_config() must not require a caller to have
    called bootstrap_strategy_registry() first."""
    config_dir = _copy_real_config_dir(tmp_path, enable_strategy_types={"mean_reversion"})

    strategies = build_strategies_from_config(config_dir)

    assert len(strategies) == 2  # spy_mean_reversion, qqq_mean_reversion
    assert {s.strategy_id for s in strategies} == {"spy_mean_reversion", "qqq_mean_reversion"}
    assert {type(s) for s in strategies} == {MeanReversionStrategy}


# --- Fresh-process (subprocess) proof: no prior import history exists,
# so these are the only tests that can genuinely prove "starts from an
# empty registry" and "a real conflicting registration is not suppressed". ---

_BUILD_SCRIPT = textwrap.dedent("""
    import json
    import sys
    from pathlib import Path

    from tradebot.strategies.base import build_strategies_from_config

    config_dir = Path(sys.argv[1])
    strategies = build_strategies_from_config(config_dir)

    result = {
        "count": len(strategies),
        "ids": sorted(s.strategy_id for s in strategies),
        "classes": sorted({type(s).__name__ for s in strategies}),
        "registered_types": sorted(
            __import__(
                "tradebot.strategies.base", fromlist=["_STRATEGY_REGISTRY"]
            )._STRATEGY_REGISTRY
        ),
    }
    print(json.dumps(result))
    """)

_CONFLICT_SCRIPT = textwrap.dedent("""
    from tradebot.strategies.base import Strategy, register_strategy
    from tradebot.strategies.registry_bootstrap import bootstrap_strategy_registry

    @register_strategy("mean_reversion")
    class _Conflicting(Strategy):
        def on_bar(self, bar):
            return []

    bootstrap_strategy_registry()
    """)


def test_fresh_process_bootstrap_registers_and_builds_real_strategies(tmp_path):
    """A fresh process that imports only build_strategies_from_config (never
    the three concrete strategy modules directly) still ends up with all
    five real enabled strategies built, dispatched to the correct classes,
    and exactly the three built-in types registered — nothing else."""
    config_dir = _copy_real_config_dir(
        tmp_path,
        enable_strategy_types={"mean_reversion", "momentum_breakout", "trend_following"},
    )
    script = tmp_path / "run_build.py"
    script.write_text(_BUILD_SCRIPT, encoding="utf-8")

    completed = subprocess.run(
        [sys.executable, str(script), str(config_dir)],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )

    result = json.loads(completed.stdout.strip().splitlines()[-1])

    assert result["count"] == 5
    assert result["ids"] == [
        "btc_momentum_breakout",
        "gld_trend_following",
        "qqq_mean_reversion",
        "spy_mean_reversion",
        "uso_trend_following",
    ]
    assert set(result["classes"]) == {
        "MeanReversionStrategy",
        "MomentumBreakoutStrategy",
        "TrendFollowingStrategy",
    }
    assert result["registered_types"] == ["mean_reversion", "momentum_breakout", "trend_following"]


def test_fresh_process_bootstrap_does_not_suppress_genuine_conflict(tmp_path):
    """A real conflicting registration (a non-production class registered
    under an already-taken strategy_type) must still raise — the bootstrap
    must never catch or swallow that error."""
    script = tmp_path / "run_conflict.py"
    script.write_text(_CONFLICT_SCRIPT, encoding="utf-8")

    completed = subprocess.run(
        [sys.executable, str(script)],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode != 0
    assert "already registered" in completed.stderr
