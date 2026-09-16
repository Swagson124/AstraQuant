"""Synthetic A-5 evidence, exact inventory, boundary and integrity tests."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext

import pytest
import yaml

from tradebot.backtest import models
from tradebot.backtest.artifact_reader import (
    ArtifactIntegrityError,
    read_verified_backtest_artifacts,
)
from tradebot.backtest.artifacts import (
    ArtifactWriteError,
    BacktestArtifactWriter,
    BacktestRunProvenance,
)
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.metrics import compare_strategies, compute_metrics
from tradebot.backtest.models import BacktestResult, EquityPoint, ExecutionResult
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.backtest.runner import run_backtest
from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config, load_settings
from tradebot.core.models import Bar, Fill, OrderSide
from tradebot.core.timeframe import Timeframe
from tradebot.execution.admission.risk_context_service import RiskContextService

NOW = datetime(2026, 6, 15, 13, 30, tzinfo=UTC)
END = NOW + timedelta(minutes=5)


@pytest.fixture(autouse=True)
def _reset_service():
    yield
    RiskContextService._reset_for_testing()


def _route(
    minute=0, action="ENTER_LONG", outcome="ADMITTED", key="entry", symbol="SPY", strategy="s"
):
    return dict(
        at=NOW + timedelta(minutes=minute),
        symbol=symbol,
        strategy_id=strategy,
        action=action,
        outcome=outcome,
        trigger_key=key,
        entry_reservation_id=key if outcome == "ADMITTED" else None,
        parent_client_order_id=key if outcome == "ADMITTED" else None,
    )


def _evidence(
    fills=(), routes=None, *, scoped=True, last_minute=9, omitted_minutes=(), parents=None
):
    """Use the existing ledger as the independent FIFO/quantity oracle."""
    config = BacktestConfig()
    ledger = PortfolioLedger(config)
    executions = []
    default_routes = []
    seen = set()
    for fill_id, side, quantity, minute, symbol, strategy in fills:
        fill = Fill(
            fill_id=fill_id,
            client_order_id=(parents or {}).get(fill_id, fill_id),
            symbol=symbol,
            side=OrderSide[side],
            quantity=quantity,
            price=100.0,
            filled_at=NOW + timedelta(minutes=minute),
        )
        executions.append(
            ExecutionResult(instruction_id=fill_id, fill=fill, commission=Decimal("0"))
        )
        if fill_id not in seen:
            ledger.apply_fill(fill, strategy_id=strategy, commission=Decimal("0"))
            if side == "BUY":
                default_routes.append(_route(minute, key=fill_id, symbol=symbol, strategy=strategy))
        seen.add(fill_id)
    routes = default_routes if routes is None else routes
    symbols = sorted({f[4] for f in fills} | {r["symbol"] for r in routes} | {"SPY"})
    observations = []
    bars = []
    sequence = 0
    for minute in range(-2, last_minute + 1):
        if minute in omitted_minutes:
            continue
        at = NOW + timedelta(minutes=minute)
        for symbol in symbols:
            sequence += 1
            bars.append(dict(sequence=sequence, symbol=symbol, bar_end=at))
            for route in routes:
                if route["at"] == at and route["symbol"] == symbol:
                    sequence += 1
                    observations.append(dict(sequence=sequence, **route))
    trades = ledger.round_trip_trades
    result = BacktestResult(
        config=config,
        equity_curve=(),
        execution_results=tuple(executions),
        round_trip_trades=tuple(
            t for t in trades if not scoped or NOW <= t.entry_time <= t.exit_time < END
        ),
    )
    builder = getattr(models, "build_activity_evidence", None)
    assert callable(builder), "A-5 must derive evidence from successful observations"
    activity = builder(
        result=result,
        bar_observations=tuple(bars),
        route_observations=tuple(observations),
        replay_round_trip_trades=trades,
        score_start=NOW if scoped else None,
        score_end=END if scoped else None,
    )
    result = BacktestResult(**{**result.model_dump(mode="python"), "activity": activity})
    return result, ledger


def _counts(result, scope="in_score", symbol=None):
    return next(c for c in result.activity.counters if c.scope == scope and c.symbol == symbol)


def _five(result):
    c = _counts(result)
    return (
        c.emitted_signals,
        c.admitted_entries,
        c.fills,
        result.activity.open_positions,
        result.activity.completed_round_trips,
    )


@pytest.mark.parametrize(
    "outcome,expected",
    [(None, (0, 0, 0, 0, 0)), ("REJECTED", (1, 0, 0, 0, 0)), ("ADMITTED", (1, 1, 0, 0, 0))],
)
def test_zero_rejected_and_unfilled_are_distinct(outcome, expected):
    result, _ = _evidence(routes=[] if outcome is None else [_route(outcome=outcome)])
    assert _five(result) == expected


def test_complete_entry_exit_has_five_independent_counts():
    result, _ = _evidence(
        [("entry", "BUY", 1.0, 0, "SPY", "s"), ("exit", "SELL", 1.0, 2, "SPY", "s")],
        [_route(), _route(1, "EXIT_LONG", "HANDOFF_CONFIRMED", "exit")],
    )
    assert _five(result) == (2, 1, 2, 0, 1)
    assert (_counts(result).entry_signals, _counts(result).exit_signals) == (1, 1)
    assert (_counts(result).buy_fills, _counts(result).sell_fills) == (1, 1)


def test_admission_retry_is_deduplicated_before_time_scoping():
    result, _ = _evidence(routes=[_route(-1), _route(0)])
    assert _counts(result, "whole_replay").emitted_signals == 2
    assert _counts(result, "whole_replay").admitted_entries == 1
    assert _counts(result, "pre_score").admitted_entries == 1
    assert _counts(result).admitted_entries == 0


@pytest.mark.parametrize("field", ["trigger_key", "parent_client_order_id", "strategy_id"])
def test_conflicting_durable_admission_identity_fails_closed(field):
    duplicate = {**_route(1), field: "conflict"}
    with pytest.raises(ValueError, match="admission|identity"):
        _evidence(routes=[_route(), duplicate])


@pytest.mark.parametrize(
    "entry,exit_,open_,scored",
    [
        (-1, 2, 0, 0),
        (-1, None, 1, 0),
        (0, None, 1, 0),
        (0, 7, 1, 0),
        (0, 5, 1, 0),
        (5, None, 0, 0),
        (0, 4, 0, 1),
    ],
)
def test_scoring_boundary_inventory_uses_fill_time(entry, exit_, open_, scored):
    fills = [("entry", "BUY", 1.0, entry, "SPY", "s")]
    if exit_ is not None:
        fills.append(("exit", "SELL", 1.0, exit_, "SPY", "s"))
    result, _ = _evidence(fills)
    assert result.activity.open_positions == open_
    assert result.activity.completed_round_trips == scored
    assert compute_metrics(result).trades.trade_count == scored
    assert result.activity.inventory_boundary == "score_end_minus"
    for name in ("emitted_signals", "admitted_entries", "fills", "buy_fills", "sell_fills"):
        assert getattr(_counts(result, "whole_replay"), name) == sum(
            getattr(_counts(result, scope), name)
            for scope in ("pre_score", "in_score", "post_score")
        )


def test_pre_score_admission_and_in_score_fill_have_separate_times():
    result, _ = _evidence([("entry", "BUY", 1.0, 0, "SPY", "s")], [_route(-1)])
    assert _counts(result, "pre_score").admitted_entries == 1
    assert _counts(result).admitted_entries == 0
    assert _counts(result).buy_fills == 1


def test_partial_fills_preserve_exact_residual_and_fifo_portions():
    result, ledger = _evidence(
        [
            ("one", "BUY", 0.1, 0, "SPY", "s"),
            ("two", "BUY", 0.2, 1, "SPY", "s"),
            ("exit", "SELL", 0.2, 2, "SPY", "s"),
        ]
    )
    assert _counts(result).fills == 3
    assert result.activity.completed_round_trips == 2
    assert result.activity.inventory[0].quantity == Decimal("0.1")
    assert ledger.positions()[0].quantity == 0.1
    with localcontext() as context:
        context.prec = 1
        for signal in context.traps:
            context.traps[signal] = True
        canonical = BacktestResult.model_validate(result.model_dump(mode="python"))
    assert canonical.activity == result.activity


def test_identical_fill_repeat_counts_once():
    fill = ("entry", "BUY", 1.0, 0, "SPY", "s")
    result, _ = _evidence([fill, fill])
    assert _counts(result).fills == 1
    assert result.activity.inventory[0].quantity == Decimal("1")


def test_conflicting_fill_repeat_fails_closed():
    with pytest.raises(ValueError, match="fill|identity"):
        _evidence([("entry", "BUY", 1.0, 0, "SPY", "s"), ("entry", "BUY", 2.0, 0, "SPY", "s")])


def test_multiple_strategies_same_symbol_are_one_position():
    result, ledger = _evidence(
        [
            ("one", "BUY", 1.0, 0, "SPY", "a"),
            ("two", "BUY", 2.0, 0, "SPY", "b"),
            ("three", "BUY", 3.0, 0, "QQQ", "c"),
        ]
    )
    assert result.activity.open_positions == len(ledger.positions()) == 2
    assert {p.symbol: p.quantity for p in result.activity.inventory} == {
        "SPY": Decimal("3"),
        "QQQ": Decimal("3"),
    }
    assert _counts(result, symbol="SPY").buy_fills == 2


def test_early_truncation_never_claims_boundary_coverage():
    result, _ = _evidence([("entry", "BUY", 1.0, 0, "SPY", "s")], last_minute=3)
    coverage = result.activity.coverage[0]
    assert coverage.last_bar_end == NOW + timedelta(minutes=3)
    assert coverage.boundary_reached is False
    assert coverage.exact_end_bar is False
    assert result.activity.open_positions == 1


def test_unscoped_terminal_inventory_is_labelled_replay_end():
    result, _ = _evidence(
        [("entry", "BUY", 1.0, 0, "SPY", "s"), ("exit", "SELL", 1.0, 7, "SPY", "s")], scoped=False
    )
    assert result.activity.inventory_boundary == "replay_end"
    assert result.activity.score_start is result.activity.score_end is None
    assert result.activity.open_positions == 0
    assert result.activity.completed_round_trips == 1
    assert {c.scope for c in result.activity.counters} == {"whole_replay"}


@pytest.mark.parametrize("bad", [-1, 1.5, True, "1"])
def test_strict_counters_reject_coercion_and_unsafe_copies(bad):
    result, _ = _evidence()
    counter = result.activity.counters[0].model_copy(update={"fills": bad})
    activity = result.activity.model_copy(
        update={"counters": (counter,) + result.activity.counters[1:]}
    )
    with pytest.raises(ValueError):
        BacktestResult(**{**result.model_dump(mode="python"), "activity": activity})


@pytest.mark.parametrize(
    "changes",
    [
        {"score_start": END},
        {"score_end": None},
        {"score_start": NOW.replace(tzinfo=None)},
        {"bar_observations": ({"sequence": True},)},
        {"open_positions": 9},
        {"completed_round_trips": 9},
    ],
)
def test_malformed_or_inconsistent_evidence_fails_closed(changes):
    result, _ = _evidence()
    hostile = result.activity.model_copy(update=changes)
    with pytest.raises(ValueError):
        BacktestResult(**{**result.model_dump(mode="python"), "activity": hostile})


def _write(result, root, *, metrics=None):
    metrics = compute_metrics(result) if metrics is None else metrics
    provenance = BacktestRunProvenance(
        settings=load_settings(DEFAULT_CONFIG_DIR),
        risk_config=load_risk_config(DEFAULT_CONFIG_DIR),
        strategy_configs=(),
    )
    BacktestArtifactWriter(root).write(
        run_id="a" * 64,
        result=result,
        metrics=metrics,
        comparison=compare_strategies(metrics),
        provenance=provenance,
    )
    return root / ("a" * 64)


@pytest.mark.parametrize(
    "tamper",
    ["missing", "checksum", "count_rehash", "fill_rehash", "scored_rehash", "admission_rehash"],
)
def test_activity_artifact_integrity_rejects_rehashed_inconsistency(tmp_path, tamper):
    result, _ = _evidence(
        [("entry", "BUY", 1.0, 0, "SPY", "s"), ("exit", "SELL", 1.0, 2, "SPY", "s")]
    )
    run_dir = _write(result, tmp_path)
    target = run_dir / "activity.json"
    assert target.is_file()
    if tamper == "missing":
        target.unlink()
    elif tamper == "checksum":
        target.write_bytes(target.read_bytes() + b" ")
    else:
        payload = json.loads(target.read_bytes())
        if tamper == "count_rehash":
            payload["counters"][0]["emitted_signals"] += 1
        elif tamper == "fill_rehash":
            target = run_dir / "execution_results.jsonl"
            records = [json.loads(line) for line in target.read_text().splitlines()]
            records[0]["fill"]["quantity"] = 2.0
            target.write_text("\n".join(json.dumps(record) for record in records) + "\n")
        elif tamper == "scored_rehash":
            payload["replay_round_trip_trades"] = []
        else:
            payload["route_observations"][0]["parent_client_order_id"] = "unrelated"
        if tamper != "fill_rehash":
            target.write_text(json.dumps(payload))
        manifest = json.loads((run_dir / "manifest.json").read_bytes())
        for entry in manifest["files"]:
            if entry["name"] == target.name:
                entry["sha256"] = hashlib.sha256(target.read_bytes()).hexdigest()
        (run_dir / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ArtifactIntegrityError):
        read_verified_backtest_artifacts(run_dir)


def test_writer_rejects_unsafe_activity_before_manifest(tmp_path):
    result, _ = _evidence()
    unsafe = result.model_copy(
        update={"activity": result.activity.model_copy(update={"open_positions": True})}
    )
    with pytest.raises(ArtifactWriteError):
        _write(unsafe, tmp_path, metrics=compute_metrics(result))
    assert not list(tmp_path.rglob("manifest.json"))


def _pipeline(tmp_path, symbol="SPY", *, end_index=23):
    runtime = tmp_path / "runtime"
    (runtime / "strategies").mkdir(parents=True)
    for name in ("settings.yaml", "risk.yaml"):
        (runtime / name).write_bytes((DEFAULT_CONFIG_DIR / name).read_bytes())
    name = f"{symbol.lower()}_mean_reversion.yaml"
    strategy = yaml.safe_load((DEFAULT_CONFIG_DIR / "strategies" / name).read_bytes())
    strategy["enabled"] = True
    (runtime / "strategies" / name).write_text(yaml.safe_dump(strategy))
    (tmp_path / "config.yaml").write_text("{}\n")
    timeframe = Timeframe.from_config("15min", "equity")
    closes = [99.0, 101.0] * 10 + [98.5 if symbol == "SPY" else 98.2, 98.4, 101.0, 101.0]
    bars = [
        Bar(
            symbol=symbol,
            timeframe=timeframe,
            start=NOW + timedelta(minutes=15 * i),
            end=NOW + timedelta(minutes=15 * (i + 1)),
            open=close,
            high=max(close, 102.0),
            low=min(close, 97.0),
            close=close,
            volume=100000.0,
        )
        for i, close in enumerate(closes)
    ]
    data = tmp_path / "synthetic.jsonl"
    data.write_text("\n".join(bar.model_dump_json() for bar in bars) + "\n")
    return run_backtest(
        tmp_path / "config.yaml",
        [data],
        tmp_path / "out",
        runtime_config_dir=runtime,
        score_start=bars[20].end,
        score_end=NOW + timedelta(minutes=15 * end_index),
    )


@pytest.mark.parametrize("symbol", ["SPY", "QQQ"])
def test_real_threshold_shared_engine_to_verified_activity(tmp_path, symbol):
    run_dir = _pipeline(tmp_path, symbol)
    assert (run_dir / "activity.json").is_file(), "successful real replay must publish A-5 evidence"
    verified = read_verified_backtest_artifacts(run_dir)
    result = verified.result
    assert result.activity.availability == "complete"
    whole = _counts(result, "whole_replay")
    assert whole.emitted_signals == 2
    assert whole.admitted_entries == 1
    assert whole.buy_fills >= 1
    assert result.activity.open_positions == 1
    assert result.activity.completed_round_trips == verified.metrics.trades.trade_count == 0
    assert _counts(result, "pre_score").emitted_signals == 0


def test_engine_failure_never_writes_complete_manifest(tmp_path, monkeypatch):
    from tradebot.core.engine import EventDrivenEngine

    def fail(self):
        raise RuntimeError("synthetic mid-route failure")

    monkeypatch.setattr(EventDrivenEngine, "run", fail)
    with pytest.raises(RuntimeError, match="mid-route"):
        _pipeline(tmp_path)
    assert not list(tmp_path.rglob("manifest.json"))


def test_mid_write_failure_leaves_no_complete_manifest(tmp_path, monkeypatch):
    from tradebot.backtest import artifacts

    result, _ = _evidence()
    original = artifacts._atomic_write

    def fail(path, data):
        if path.name == "activity.json":
            raise OSError("synthetic observation write failure")
        return original(path, data)

    monkeypatch.setattr(artifacts, "_atomic_write", fail)
    with pytest.raises(OSError, match="observation"):
        _write(result, tmp_path)
    assert not list(tmp_path.rglob("manifest.json"))


def test_per_symbol_completed_round_trips_remain_explicit():
    result, _ = _evidence(
        [
            ("one", "BUY", 1.0, 0, "SPY", "a"),
            ("two", "BUY", 1.0, 0, "QQQ", "b"),
            ("exit", "SELL", 1.0, 1, "SPY", "a"),
        ]
    )
    assert "round_trip_counts" in type(result.activity).model_fields
    assert {c.symbol: c.completed_round_trips for c in result.activity.round_trip_counts} == {
        "QQQ": 0,
        "SPY": 1,
    }


def test_no_exact_end_bar_retains_suffix_and_boundary_inventory():
    result, _ = _evidence(
        [
            ("entry", "BUY", 1.0, 0, "SPY", "s"),
            ("exit", "SELL", 1.0, 7, "SPY", "s"),
        ],
        omitted_minutes=(5,),
    )
    assert result.activity.coverage[0].boundary_reached is True
    assert result.activity.coverage[0].exact_end_bar is False
    assert result.activity.open_positions == 1
    assert result.activity.completed_round_trips == 0


def test_observation_failure_does_not_rerun_engine_or_publish(tmp_path, monkeypatch):
    from tradebot.backtest import runner
    from tradebot.core.engine import EventDrivenEngine

    calls = []
    original = EventDrivenEngine.run

    def run(self):
        calls.append("run")
        return original(self)

    def fail(**kwargs):
        raise ValueError("synthetic activity extraction failure")

    monkeypatch.setattr(EventDrivenEngine, "run", run)
    monkeypatch.setattr(runner, "build_activity_evidence", fail)
    with pytest.raises(ValueError, match="extraction"):
        _pipeline(tmp_path)
    assert calls == ["run"]
    assert not list(tmp_path.rglob("manifest.json"))


def test_scoping_retains_existing_successful_activity():
    from tradebot.backtest.runner import _scope_result_to_scoring_window

    result, _ = _evidence(
        [
            ("entry", "BUY", 1.0, 0, "SPY", "s"),
            ("exit", "SELL", 1.0, 7, "SPY", "s"),
        ],
        scoped=False,
    )
    scoped = _scope_result_to_scoring_window(result, NOW, END)
    assert scoped.activity.route_observations == result.activity.route_observations
    assert scoped.activity.bar_observations == result.activity.bar_observations
    assert scoped.execution_results == result.execution_results
    assert scoped.activity.open_positions == 1
    assert scoped.activity.completed_round_trips == 0


@pytest.mark.parametrize("field,value", [("quantity", 2.0), ("fill_id", "different")])
def test_unsafe_execution_copies_cannot_self_authenticate(field, value):
    result, _ = _evidence([("entry", "BUY", 1.0, 0, "SPY", "s")])
    execution = result.execution_results[0]
    corrupt = execution.model_copy(
        update={"fill": execution.fill.model_copy(update={field: value})}
    )
    with pytest.raises(ValueError):
        BacktestResult(**{**result.model_dump(mode="python"), "execution_results": (corrupt,)})


@pytest.mark.parametrize("field", ["schema_version", "availability"])
def test_missing_activity_header_is_not_inferred_complete(tmp_path, field):
    result, _ = _evidence()
    run_dir = _write(result, tmp_path)
    payload = json.loads((run_dir / "activity.json").read_bytes())
    del payload[field]
    raw = json.dumps(payload).encode("utf-8")
    (run_dir / "activity.json").write_bytes(raw)
    manifest = json.loads((run_dir / "manifest.json").read_bytes())
    for item in manifest["files"]:
        if item["name"] == "activity.json":
            item["sha256"] = hashlib.sha256(raw).hexdigest()
    (run_dir / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ArtifactIntegrityError):
        read_verified_backtest_artifacts(run_dir)


def test_activity_bounds_cannot_relabel_an_outside_equity_mark():
    from tradebot.backtest.models import EquityPoint

    result, _ = _evidence()
    point = EquityPoint(at=NOW, cash=Decimal("100000"), equity=Decimal("100000"))
    activity = result.activity.model_copy(update={"score_start": NOW + timedelta(minutes=1)})
    with pytest.raises(ValueError, match="scor|bound|equity"):
        BacktestResult(
            **{**result.model_dump(mode="python"), "activity": activity, "equity_curve": (point,)}
        )


def test_one_admission_multiple_partial_fills_and_partial_exit():
    result, _ = _evidence(
        [
            ("one", "BUY", 0.1, 0, "SPY", "s"),
            ("two", "BUY", 0.2, 1, "SPY", "s"),
            ("exit", "SELL", 0.2, 2, "SPY", "s"),
        ],
        [_route(key="entry")],
        parents={"one": "entry", "two": "entry"},
    )
    assert _five(result) == (1, 1, 3, 1, 2)
    assert result.activity.inventory[0].quantity == Decimal("0.1")


def test_model_construct_does_not_bypass_nested_activity_validation():
    result, _ = _evidence()
    counter = result.activity.counters[0]
    corrupt = type(counter).model_construct(**{**counter.model_dump(), "fills": True})
    activity = type(result.activity).model_construct(
        **{**result.activity.model_dump(), "counters": (corrupt,) + result.activity.counters[1:]}
    )
    with pytest.raises(ValueError):
        BacktestResult(**{**result.model_dump(mode="python"), "activity": activity})


def test_result_instance_revalidation_does_not_trust_unsafe_copy():
    result, _ = _evidence()
    unsafe = result.model_copy(
        update={"activity": result.activity.model_copy(update={"open_positions": False})}
    )
    with pytest.raises(ValueError):
        BacktestResult.model_validate(unsafe)


def test_negative_accepted_inventory_fails_closed():
    result, _ = _evidence([("entry", "BUY", 1.0, 0, "SPY", "s")])
    sell = ExecutionResult(
        instruction_id="exit",
        commission=Decimal("0"),
        fill=Fill(
            fill_id="exit",
            client_order_id="exit",
            symbol="SPY",
            side=OrderSide.SELL,
            quantity=2.0,
            price=100.0,
            filled_at=NOW + timedelta(minutes=1),
        ),
    )
    with pytest.raises(ValueError, match="negative"):
        BacktestResult(
            **{
                **result.model_dump(mode="python"),
                "execution_results": (*result.execution_results, sell),
            }
        )


@pytest.mark.parametrize("field", ["quantity", "price"])
def test_boolean_fill_fields_cannot_cross_writer_validation(tmp_path, field):
    result, _ = _evidence([("entry", "BUY", 1.0, 0, "SPY", "s")])
    execution = result.execution_results[0]
    corrupt = execution.model_copy(update={"fill": execution.fill.model_copy(update={field: True})})
    unsafe = result.model_copy(update={"execution_results": (corrupt,)})
    with pytest.raises(ArtifactWriteError):
        _write(unsafe, tmp_path, metrics=compute_metrics(result))
    assert not list(tmp_path.rglob("manifest.json"))


@pytest.mark.parametrize("field", ["quantity", "price"])
def test_boolean_fill_fields_with_updated_hash_are_rejected(tmp_path, field):
    result, _ = _evidence([("entry", "BUY", 1.0, 0, "SPY", "s")])
    run_dir = _write(result, tmp_path)
    record = json.loads((run_dir / "execution_results.jsonl").read_bytes())
    record["fill"][field] = True
    raw = (json.dumps(record) + "\n").encode("utf-8")
    (run_dir / "execution_results.jsonl").write_bytes(raw)
    manifest = json.loads((run_dir / "manifest.json").read_bytes())
    for item in manifest["files"]:
        if item["name"] == "execution_results.jsonl":
            item["sha256"] = hashlib.sha256(raw).hexdigest()
    (run_dir / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ArtifactIntegrityError):
        read_verified_backtest_artifacts(run_dir)


def _round1_result_with_retained_equity(*, scoped):
    result, _ = _evidence(scoped=scoped, last_minute=3)
    point = EquityPoint(
        at=NOW + timedelta(minutes=2), cash=Decimal("100000"), equity=Decimal("100000")
    )
    return BacktestResult(**{**result.model_dump(mode="python"), "equity_curve": (point,)})


def _round1_activity_missing_equity_bar(kind, *, scoped):
    # Each replacement is internally consistent for an empty equity curve.
    # Its observed bars do not support the separately retained mark at NOW+2.
    kwargs = {
        "empty_trace": {"last_minute": -3},
        "truncated_trace": {"last_minute": 1},
        "interior_gap": {"last_minute": 3, "omitted_minutes": (2,)},
    }[kind]
    replacement, _ = _evidence(scoped=scoped, **kwargs)
    return replacement.activity


@pytest.mark.parametrize("scoped", [True, False])
@pytest.mark.parametrize("kind", ["empty_trace", "truncated_trace", "interior_gap"])
def test_round1_model_rejects_equity_without_observed_bar(kind, scoped):
    result = _round1_result_with_retained_equity(scoped=scoped)
    activity = _round1_activity_missing_equity_bar(kind, scoped=scoped)
    with pytest.raises(ValueError, match="activity.*equity"):
        BacktestResult(**{**result.model_dump(mode="python"), "activity": activity})


@pytest.mark.parametrize("scoped", [True, False])
@pytest.mark.parametrize("kind", ["empty_trace", "truncated_trace", "interior_gap"])
def test_round1_writer_rejects_equity_without_observed_bar(tmp_path, kind, scoped):
    result = _round1_result_with_retained_equity(scoped=scoped)
    activity = _round1_activity_missing_equity_bar(kind, scoped=scoped)
    unsafe = result.model_copy(update={"activity": activity})
    with pytest.raises(ArtifactWriteError, match="activity.*equity"):
        _write(unsafe, tmp_path, metrics=compute_metrics(result))
    assert not list(tmp_path.rglob("manifest.json"))


@pytest.mark.parametrize("scoped", [True, False])
@pytest.mark.parametrize("kind", ["empty_trace", "truncated_trace", "interior_gap"])
def test_round1_reader_rejects_rehashed_activity_without_equity_bar(tmp_path, kind, scoped):
    result = _round1_result_with_retained_equity(scoped=scoped)
    run_dir = _write(result, tmp_path)
    equity_bytes = (run_dir / "equity_curve.jsonl").read_bytes()
    activity = _round1_activity_missing_equity_bar(kind, scoped=scoped)
    raw = (
        json.dumps(activity.model_dump(mode="json"), sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")
    (run_dir / "activity.json").write_bytes(raw)
    manifest = json.loads((run_dir / "manifest.json").read_bytes())
    for item in manifest["files"]:
        if item["name"] == "activity.json":
            item["sha256"] = hashlib.sha256(raw).hexdigest()
    (run_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    assert (run_dir / "equity_curve.jsonl").read_bytes() == equity_bytes
    with pytest.raises(ArtifactIntegrityError, match="activity.*equity"):
        read_verified_backtest_artifacts(run_dir)


@pytest.mark.parametrize("scoped", [True, False])
def test_round1_coherent_equity_without_signals_remains_complete(tmp_path, scoped):
    result = _round1_result_with_retained_equity(scoped=scoped)
    verified = read_verified_backtest_artifacts(_write(result, tmp_path))
    assert verified.result.equity_curve == result.equity_curve
    assert len(verified.result.equity_curve) == 1
    assert verified.result.activity.availability == "complete"
    assert verified.result.activity.coverage[0].last_bar_end == NOW + timedelta(minutes=3)
    counts = _counts(verified.result, "whole_replay")
    assert (
        counts.emitted_signals,
        counts.admitted_entries,
        counts.fills,
        verified.result.activity.open_positions,
        verified.result.activity.completed_round_trips,
    ) == (0, 0, 0, 0, 0)


def _round2_result_with_two_simultaneous_symbol_streams(*, scoped):
    result, _ = _evidence(
        routes=[_route(2, outcome="REJECTED", key="qqq-rejected", symbol="QQQ")],
        scoped=scoped,
    )
    point = EquityPoint(
        at=NOW + timedelta(minutes=2), cash=Decimal("100000"), equity=Decimal("100000")
    )
    return BacktestResult(**{**result.model_dump(mode="python"), "equity_curve": (point, point)})


def _round2_activity_with_qqq_stream_dropped(result):
    bars = tuple(
        {**bar.model_dump(mode="python"), "sequence": sequence}
        for sequence, bar in enumerate(
            (bar for bar in result.activity.bar_observations if bar.symbol == "SPY"), 1
        )
    )
    source = BacktestResult(
        config=result.config,
        equity_curve=(),
        execution_results=result.execution_results,
        round_trip_trades=result.round_trip_trades,
        control_activations=result.control_activations,
    )
    return models.build_activity_evidence(
        result=source,
        bar_observations=bars,
        route_observations=(),
        replay_round_trip_trades=result.activity.replay_round_trip_trades,
        score_start=result.activity.score_start,
        score_end=result.activity.score_end,
    )


@pytest.mark.parametrize("scoped", [True, False])
def test_round2_model_rejects_dropped_simultaneous_symbol_stream(scoped):
    result = _round2_result_with_two_simultaneous_symbol_streams(scoped=scoped)
    activity = _round2_activity_with_qqq_stream_dropped(result)
    assert len(result.activity.bar_observations) == 24
    assert len(activity.bar_observations) == 12
    assert _counts(result, "whole_replay").emitted_signals == 1
    assert (
        next(
            counter
            for counter in activity.counters
            if counter.scope == "whole_replay" and counter.symbol is None
        ).emitted_signals
        == 0
    )
    with pytest.raises(ValueError, match="activity.*equity"):
        BacktestResult(**{**result.model_dump(mode="python"), "activity": activity})


@pytest.mark.parametrize("scoped", [True, False])
def test_round2_writer_rejects_dropped_simultaneous_symbol_stream(tmp_path, scoped):
    result = _round2_result_with_two_simultaneous_symbol_streams(scoped=scoped)
    activity = _round2_activity_with_qqq_stream_dropped(result)
    unsafe = result.model_copy(update={"activity": activity})
    with pytest.raises(ArtifactWriteError, match="activity.*equity"):
        _write(unsafe, tmp_path, metrics=compute_metrics(result))
    assert not list(tmp_path.rglob("manifest.json"))


@pytest.mark.parametrize("scoped", [True, False])
def test_round2_reader_rejects_rehashed_dropped_simultaneous_symbol_stream(tmp_path, scoped):
    result = _round2_result_with_two_simultaneous_symbol_streams(scoped=scoped)
    run_dir = _write(result, tmp_path)
    preserved = {
        name: (run_dir / name).read_bytes()
        for name in (
            "equity_curve.jsonl",
            "execution_results.jsonl",
            "round_trip_trades.jsonl",
            "metrics.json",
        )
    }
    activity = _round2_activity_with_qqq_stream_dropped(result)
    raw = (
        json.dumps(activity.model_dump(mode="json"), sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")
    (run_dir / "activity.json").write_bytes(raw)
    manifest = json.loads((run_dir / "manifest.json").read_bytes())
    for item in manifest["files"]:
        if item["name"] == "activity.json":
            item["sha256"] = hashlib.sha256(raw).hexdigest()
    (run_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    assert {name: (run_dir / name).read_bytes() for name in preserved} == preserved
    with pytest.raises(ArtifactIntegrityError, match="activity.*equity"):
        read_verified_backtest_artifacts(run_dir)


def _round2_zero_signal_result(*, symbols, scoped):
    result, _ = _evidence(routes=[], scoped=scoped)
    sequence = 0
    bars = []
    for source_bar in result.activity.bar_observations:
        for symbol in symbols:
            sequence += 1
            bars.append({"sequence": sequence, "symbol": symbol, "bar_end": source_bar.bar_end})
    source = BacktestResult(
        config=result.config,
        equity_curve=(),
        execution_results=(),
        round_trip_trades=(),
    )
    activity = models.build_activity_evidence(
        result=source,
        bar_observations=tuple(bars),
        route_observations=(),
        replay_round_trip_trades=(),
        score_start=result.activity.score_start,
        score_end=result.activity.score_end,
    )
    equity_curve = tuple(
        EquityPoint(
            at=NOW + timedelta(minutes=2),
            cash=Decimal("100000"),
            equity=Decimal("100000"),
        )
        for _ in symbols
    )
    return BacktestResult(
        config=result.config,
        equity_curve=equity_curve,
        execution_results=(),
        round_trip_trades=(),
        activity=activity,
    )


@pytest.mark.parametrize("scoped", [True, False])
@pytest.mark.parametrize("symbols", [("SPY",), ("SPY", "QQQ")])
def test_round2_single_and_multi_symbol_zero_signal_runs_remain_complete(tmp_path, symbols, scoped):
    result = _round2_zero_signal_result(symbols=symbols, scoped=scoped)
    verified = read_verified_backtest_artifacts(_write(result, tmp_path))
    counts = _counts(verified.result, "whole_replay")
    assert len(verified.result.equity_curve) == len(symbols)
    assert {item.symbol for item in verified.result.activity.coverage} == set(symbols)
    assert (
        counts.emitted_signals,
        counts.admitted_entries,
        counts.fills,
        verified.result.activity.open_positions,
        verified.result.activity.completed_round_trips,
    ) == (0, 0, 0, 0, 0)
