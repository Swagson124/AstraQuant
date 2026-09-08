"""Focused TDD coverage for the runner.py capital-safety candidate
falsification (module docstring addendum, "Capital-safety candidate
falsification"): `CapitalSafetyIneligibilityEvidence`,
`RunBacktestCapitalSafetyIneligibleError`, and the authentication helper
`_authenticate_capital_safety_ineligibility` that converts an unambiguously
proven narrow `ProtectiveExitHandoffRelationshipMismatchError` shape into a
structured, non-crash outcome -- and re-raises every other shape unchanged.

The golden-path fixture (`_reproduce_real_defect`) drives the exact real
production admission stack (`AdmissionExecutionGateway`/`RiskContextService`/
`SimulatedExecutionHandler`/`AdmissionStore`, the same composition
`run_backtest` itself uses) through a genuine organic reproduction of the
real defect this module falsifies: a fully-filled ENTER whose position
closes via a real protective-stop fill, followed by a second ENTER for the
same strategy/symbol that only partially fills (its own bar-volume capacity
capped below the order quantity, exactly like `tests/backtest/test_execution.
py`'s own `test_partial_fill_accumulates_across_bars`), followed by a fresh
EXIT_LONG signal -- which genuinely raises `ProtectiveExitHandoffRelationship
MismatchError` from `find_protective_fill_closed_episode`'s own intervening-
trigger causal-chain check. No SQL row in this fixture is ever hand-inserted
via raw INSERT -- every row is produced by real code, organically
reproducing the same *structural* shape independently captured in
`reports/phase9/task8_v9_btc_partial_fill_graph.json` (a real multi-year
BTC/USD validation run) -- but driven entirely through the SPY equity
strategy/gateway composition (`_STRATEGY_NAME`/`_SYMBOL` below), never
BTC/USD's own real identity, quantity-scale, or crypto GTC/STOP_LIMIT
protective terms (independent-review remediation, Finding 5: this module
previously overclaimed a literal BTC/USD identity nowhere actually
exercised here; `TestOrdinaryResolvedRoundTripBtcCoverage` below is this
module's one genuine BTC/USD-identity regression coverage, for the
'ordinary resolved round trip' shape `_authenticate_resolved_intervening_
round_trip` authenticates)."""

from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

import tradebot.backtest.runner as runner
import tradebot.execution.admission.signal_authority_index as signal_authority_index
from tradebot.backtest.runner import (
    CapitalSafetyIneligibilityEvidence,
    RunBacktestCapitalSafetyIneligibleError,
    _authenticate_capital_safety_ineligibility,
    run_backtest,
)
from tradebot.core.config import (
    DEFAULT_CONFIG_DIR,
    load_risk_config,
    load_settings,
    load_strategy_configs,
)
from tradebot.core.engine import EventDrivenEngine
from tradebot.core.identity import build_admission_verdict_id, build_trigger_key_for_signal
from tradebot.core.models import Bar, OrderSide, Signal, SignalAction
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import Timeframe
from tradebot.execution.admission.phase8_execution_schema import (
    register_phase8_execution_sql_functions,
)
from tradebot.execution.admission.protective_exit_handoff_models import (
    InterveningStrategySignalCausalOrigin,
    ProtectiveExitHandoffInterveningStrategySignalMismatchError,
)
from tradebot.execution.admission.risk_context_service import (
    QUANTITY_SCALE,
    GuardFinding,
    RiskContextService,
    _build_canonical_verdict_content,
)
from tradebot.execution.admission.signal_authority_index import _exact_epoch_microseconds
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.risk.policy_authority import (
    POLICY_CONTENT_SCHEMA_VERSION_V1,
    SUPPORTED_RISK_EVALUATOR_VERSION,
    build_canonical_policy,
)

_STRATEGY_NAME = "spy_mean_reversion"
_SYMBOL = "SPY"


@contextmanager
def _bypass_triggers(conn, trigger_names: tuple[str, ...]):
    """Drops exactly the named triggers, yields for a caller to construct a
    corrupted-at-rest row the immutable production schema would otherwise
    correctly reject at write time, then reinstalls each trigger from its
    own captured `sqlite_master` source and verifies the restored
    definition is byte-identical -- the schema's own immutability authority
    is never weakened, only temporarily suspended to construct fixture
    input no sanctioned write API can produce."""
    originals: dict[str, str] = {}
    try:
        for name in trigger_names:
            row = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?", (name,)
            ).fetchone()
            if row is None:
                raise AssertionError(f"expected trigger {name!r} to exist before bypassing it")
            sql = row["sql"]
            conn.execute(f"DROP TRIGGER {name}")
            # Only recorded once the DROP itself succeeds -- restoration
            # below must never attempt to re-CREATE a trigger that was
            # never actually dropped.
            originals[name] = sql
        yield
    finally:
        for name, sql in originals.items():
            conn.execute(sql)
        for name, sql in originals.items():
            restored = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?", (name,)
            ).fetchone()
            if restored is None or restored["sql"] != sql:
                raise AssertionError(
                    f"trigger {name!r} did not restore to its exact original definition"
                )


def _spy_strategy_and_timeframe():
    configs = {config.symbol: config for config in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    strategy = configs[_SYMBOL]
    market_types = {
        item.symbol: item.market_type for item in load_settings(DEFAULT_CONFIG_DIR).symbols
    }
    timeframe = Timeframe.from_config(strategy.timeframe, market_types[_SYMBOL])
    return strategy, timeframe


def _symbol_strategy_and_timeframe(symbol: str):
    """Generalizes `_spy_strategy_and_timeframe` to an arbitrary configured
    symbol -- independent-review remediation (Finding 5) support for
    genuine BTC/USD ('crypto' market_type) coverage, never touching the
    committed default this module's other SPY-only fixtures already rely
    on."""
    configs = {config.symbol: config for config in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    strategy = configs[symbol]
    market_types = {
        item.symbol: item.market_type for item in load_settings(DEFAULT_CONFIG_DIR).symbols
    }
    timeframe = Timeframe.from_config(strategy.timeframe, market_types[symbol])
    return strategy, timeframe


def _write_runtime_config_dir_for_strategy(root: Path, strategy_filename: str) -> Path:
    """Generalizes `_write_runtime_config_dir` (SPY-only) to enable an
    arbitrary committed strategy YAML in a temp runtime copy -- never
    editing the committed `config/strategies/*.yaml` (Gate A has not
    passed), mirroring that helper's own convention exactly."""
    runtime_config_dir = root / "runtime"
    (runtime_config_dir / "strategies").mkdir(parents=True)
    (runtime_config_dir / "settings.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "settings.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    risk_text = (DEFAULT_CONFIG_DIR / "risk.yaml").read_text(encoding="utf-8")
    risk_text = risk_text.replace("per_position_max_pct: 25.0", "per_position_max_pct: 90.0")
    (runtime_config_dir / "risk.yaml").write_text(risk_text, encoding="utf-8")
    strategy_text = (
        (DEFAULT_CONFIG_DIR / "strategies" / strategy_filename)
        .read_text(encoding="utf-8")
        .replace("enabled: false", "enabled: true")
    )
    (runtime_config_dir / "strategies" / strategy_filename).write_text(
        strategy_text, encoding="utf-8"
    )
    return runtime_config_dir


def _write_minimal_data_file_for(
    root: Path, *, symbol: str, timeframe: Timeframe, anchor: datetime, filename: str
) -> Path:
    data_path = root / filename
    row = {
        "symbol": symbol,
        "timeframe": timeframe.model_dump(mode="json"),
        "start": (anchor - timeframe.nominal_duration).isoformat(),
        "end": anchor.isoformat(),
        "open": 100.0,
        "high": 101.0,
        "low": 99.0,
        "close": 100.0,
        "volume": 10_000.0,
        "is_partial": False,
    }
    data_path.write_text(json.dumps(row) + "\n", encoding="utf-8")
    return data_path


def _bar_for(
    *,
    symbol: str,
    timeframe: Timeframe,
    start: datetime,
    end: datetime,
    price: float,
    volume: float,
    spread: float = 1.0,
) -> Bar:
    return Bar(
        symbol=symbol,
        timeframe=timeframe,
        start=start,
        end=end,
        open=price,
        high=price + spread,
        low=price - spread,
        close=price,
        volume=volume,
        is_partial=False,
    )


def _signal_for(
    *,
    strategy_id: str,
    symbol: str,
    timeframe: Timeframe,
    decision_time: datetime,
    action: SignalAction,
) -> Signal:
    return Signal(
        strategy_id=strategy_id,
        symbol=symbol,
        timeframe=timeframe,
        action=action,
        decision_time=decision_time,
        reason="capital-safety focused test",
    )


def _seed_atr_history_for(
    atr_provider,
    *,
    symbol: str,
    timeframe: Timeframe,
    before: datetime,
    count: int = 20,
    price: float = 100.0,
    spread: float = 1.0,
) -> None:
    for i in range(count):
        end = before - (count - i) * timeframe.nominal_duration
        start = end - timeframe.nominal_duration
        atr_provider.observe_bar(
            _bar_for(
                symbol=symbol,
                timeframe=timeframe,
                start=start,
                end=end,
                price=price,
                volume=10_000.0,
                spread=spread,
            )
        )


def _bar(*, timeframe: Timeframe, start: datetime, end: datetime, price: float, volume: float):
    return Bar(
        symbol=_SYMBOL,
        timeframe=timeframe,
        start=start,
        end=end,
        open=price,
        high=price + 1.0,
        low=price - 1.0,
        close=price,
        volume=volume,
        is_partial=False,
    )


def _signal(timeframe: Timeframe, decision_time: datetime, action: SignalAction) -> Signal:
    return Signal(
        strategy_id=_STRATEGY_NAME,
        symbol=_SYMBOL,
        timeframe=timeframe,
        action=action,
        decision_time=decision_time,
        reason="capital-safety focused test",
    )


def _write_runtime_config_dir(root: Path) -> Path:
    runtime_config_dir = root / "runtime"
    (runtime_config_dir / "strategies").mkdir(parents=True)
    (runtime_config_dir / "settings.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "settings.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    # per_position_max_pct is widened (25.0 -> 90.0) only in this fixture's own
    # copy: the committed default puts cycle 2's real ATR-sized candidate
    # notional within fractions of a cent of the cap once cycle 1's realized
    # stop-loss has shrunk account equity, so the fixture would otherwise be
    # flaky against harmless float/Decimal rounding rather than testing this
    # module's own capital-safety authentication logic.
    risk_text = (DEFAULT_CONFIG_DIR / "risk.yaml").read_text(encoding="utf-8")
    risk_text = risk_text.replace("per_position_max_pct: 25.0", "per_position_max_pct: 90.0")
    (runtime_config_dir / "risk.yaml").write_text(risk_text, encoding="utf-8")
    strategy_text = (
        (DEFAULT_CONFIG_DIR / "strategies" / "spy_mean_reversion.yaml")
        .read_text(encoding="utf-8")
        .replace("enabled: false", "enabled: true")
    )
    (runtime_config_dir / "strategies" / "spy_mean_reversion.yaml").write_text(
        strategy_text, encoding="utf-8"
    )
    return runtime_config_dir


def _write_minimal_data_file(root: Path, timeframe: Timeframe, anchor: datetime) -> Path:
    data_path = root / "spy.jsonl"
    row = {
        "symbol": _SYMBOL,
        "timeframe": timeframe.model_dump(mode="json"),
        "start": (anchor - timeframe.nominal_duration).isoformat(),
        "end": anchor.isoformat(),
        "open": 100.0,
        "high": 101.0,
        "low": 99.0,
        "close": 100.0,
        "volume": 10_000.0,
        "is_partial": False,
    }
    data_path.write_text(json.dumps(row) + "\n", encoding="utf-8")
    return data_path


def _seed_atr_history(atr_provider, *, timeframe: Timeframe, before: datetime, count: int = 20):
    price = 100.0
    for i in range(count):
        end = before - (count - i) * timeframe.nominal_duration
        start = end - timeframe.nominal_duration
        atr_provider.observe_bar(
            _bar(timeframe=timeframe, start=start, end=end, price=price, volume=10_000.0)
        )


def _insert_synthetic_exit_envelope(
    conn,
    *,
    template_trigger_key: str,
    new_decision_time: datetime,
    strategy_id: str,
    symbol: str,
    timeframe: Timeframe,
) -> str:
    """Constructs a second, fully self-verifying EXIT_LONG trigger+envelope
    at `new_decision_time` -- reusing the exact production identity/payload
    construction `phase7b_signal_intake_store._create` itself uses
    (`build_trigger_key_for_signal`, canonical compact-sorted payload_json/
    SHA-256 hash) -- rather than mutating a real envelope's decision_time at
    rest, which `SignalEnvelopeAdapter`'s own self-verification would then
    correctly reject as tampered. A plain `INSERT` of a brand-new row, never
    an `UPDATE` of an existing one -- no immutability trigger to bypass."""
    template = conn.execute(
        "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?", (template_trigger_key,)
    ).fetchone()
    new_trigger_key = build_trigger_key_for_signal(
        strategy_id, symbol, SignalAction.EXIT_LONG.value, new_decision_time
    )
    payload_obj = {
        "schema_version": template["schema_version"],
        "strategy_id": strategy_id,
        "symbol": symbol,
        "timeframe": {
            "amount": timeframe.amount,
            "unit": timeframe.unit.value,
            "anchor": timeframe.anchor.value,
        },
        "action": SignalAction.EXIT_LONG.value,
        "decision_time": new_decision_time.isoformat(),
        "reason": "synthetic boundary fixture",
    }
    payload_json = json.dumps(payload_obj, sort_keys=True, separators=(",", ":"), allow_nan=False)
    payload_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
    economic_expiry_at = new_decision_time + timedelta(hours=1)
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, source_signal_key, "
        "control_epoch_id, liquidation_batch_id, created_at) "
        "VALUES (?, ?, 'strategy_signal', NULL, NULL, NULL, ?)",
        (f"trg-id-{new_trigger_key}", new_trigger_key, template["recorded_at"]),
    )
    conn.execute(
        "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
        "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
        "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            new_trigger_key,
            template["schema_version"],
            strategy_id,
            symbol,
            SignalAction.EXIT_LONG.value,
            new_decision_time.isoformat(),
            template["timeframe"],
            template["source_bar_identity"],
            payload_json,
            payload_hash,
            template["policy_hash"],
            economic_expiry_at.isoformat(),
            template["recorded_at"],
        ),
    )
    conn.commit()
    return new_trigger_key


def _insert_synthetic_signal_envelope(
    conn,
    *,
    action: SignalAction,
    new_decision_time: datetime,
    strategy_id: str,
    symbol: str,
    timeframe: Timeframe,
    template_trigger_key: str,
) -> str:
    """Generalizes `_insert_synthetic_exit_envelope` to an arbitrary
    `action` -- used to construct a genuinely broker-inert ENTER_LONG/
    EXIT_LONG occupant: a real, fully self-verifying `triggers`/`trigger_
    signal_envelopes` row (the identical production identity/payload
    construction `phase7b_signal_intake_store._create` itself uses) that
    intentionally never touches any other table -- reproducing the exact
    structural shape a real strategy re-dispatching the identical signal
    every bar while the admission pipeline never even reaches it (e.g.
    suppressed while a wholly different position is already open) leaves
    behind. A plain `INSERT` of a brand-new row, never an `UPDATE` of an
    existing one."""
    template = conn.execute(
        "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?", (template_trigger_key,)
    ).fetchone()
    new_trigger_key = build_trigger_key_for_signal(
        strategy_id, symbol, action.value, new_decision_time
    )
    payload_obj = {
        "schema_version": template["schema_version"],
        "strategy_id": strategy_id,
        "symbol": symbol,
        "timeframe": {
            "amount": timeframe.amount,
            "unit": timeframe.unit.value,
            "anchor": timeframe.anchor.value,
        },
        "action": action.value,
        "decision_time": new_decision_time.isoformat(),
        "reason": "synthetic broker-inert fixture",
    }
    payload_json = json.dumps(payload_obj, sort_keys=True, separators=(",", ":"), allow_nan=False)
    payload_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
    economic_expiry_at = new_decision_time + timedelta(hours=1)
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, source_signal_key, "
        "control_epoch_id, liquidation_batch_id, created_at) "
        "VALUES (?, ?, 'strategy_signal', NULL, NULL, NULL, ?)",
        (f"trg-id-{new_trigger_key}", new_trigger_key, template["recorded_at"]),
    )
    conn.execute(
        "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
        "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
        "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            new_trigger_key,
            template["schema_version"],
            strategy_id,
            symbol,
            action.value,
            new_decision_time.isoformat(),
            template["timeframe"],
            template["source_bar_identity"],
            payload_json,
            payload_hash,
            template["policy_hash"],
            economic_expiry_at.isoformat(),
            template["recorded_at"],
        ),
    )
    conn.commit()
    return new_trigger_key


class _ScriptedEngineRun:
    """Replaces `EventDrivenEngine.run()`'s own strategy-dispatch loop with
    an explicit, hand-scripted signal sequence, driven directly against
    `self._gateway` -- the exact real `AdmissionExecutionGateway`/
    `RiskContextService`/`SimulatedExecutionHandler`/`AdmissionStore` stack
    `run_backtest` itself constructed for this run. Every ledger row this
    produces is written by real production code (`gateway.advance`/
    `gateway.route`); only the *scheduling* of which bar/signal happens
    when is replaced, so a real strategy's own indicator timing never has
    to be reverse-engineered to hit this exact narrow admission-layer
    shape. `run_backtest`'s own input handling, snapshotting, run_id
    computation, and (crucially) the `except ProtectiveExitHandoffRelation
    shipMismatchError` wiring around `engine.run()` all still run for
    real -- only this one inner call is substituted."""

    def __init__(
        self,
        *,
        break_after_cycle1: bool = False,
        with_historical_exit: bool = False,
        resolved_round_trips: int = 0,
    ) -> None:
        self.break_after_cycle1 = break_after_cycle1
        # Organically reproduces the same *structural* shape as the real
        # multi-year BTC graph (reports/phase9/task8_v9_btc_partial_fill_
        # graph.json) -- driven through the SPY equity strategy/gateway
        # composition here, never BTC/USD's own real identity (see
        # `TestOrdinaryResolvedRoundTripBtcCoverage` for that coverage): a
        # genuine
        # EXIT_LONG signal ("x") dispatched on the exact same bar the
        # protective stop itself fills and closes cycle 1's episode --
        # historical/equality-time, `decision_time == closure_event_at`.
        # Real production code resolves x itself as ALREADY_RESOLVED (no
        # raise) via the identical stale-closure fallback, but x's own
        # envelope durably persists and later becomes the exact intervening
        # occupant `find_protective_fill_closed_episode` raises over for
        # cycle 2's fresh partial-fill EXIT -- never the fresh partial
        # ENTER itself.
        self.with_historical_exit = with_historical_exit
        self.historical_exit_trigger_key: str | None = None
        # Same structural shape as the real multi-year BTC replay
        # (task8_v9_btc_partial_fill_graph.json), driven through the SPY
        # equity composition: the causal window between the stale closure
        # and the fresh
        # EXIT can hold many entirely unrelated, already fully-resolved
        # round trips. Each one here is a genuine ENTER -> full FILL ->
        # technical EXIT_LONG -> `AdmissionExecutionGateway._route_exit_
        # long`'s own real `HANDOFF_CONFIRMED` replace-protection path ->
        # MARKET-replacement fill -> CLOSED episode, entirely through real
        # production admission calls (never a hand-inserted row).
        self.resolved_round_trips = resolved_round_trips
        self.resolved_round_trip_trigger_keys: list[tuple[str, str]] = []

    def __call__(self, engine_self: EventDrivenEngine) -> None:
        gateway = engine_self._gateway
        service = gateway._risk_context_service
        handler = gateway._handler
        _strategy, timeframe = _spy_strategy_and_timeframe()

        anchor = datetime.now(UTC) - timedelta(days=10)
        _seed_atr_history(service._atr_provider, timeframe=timeframe, before=anchor)

        def _advance(bar: Bar) -> None:
            service._clock.advance(bar.end)
            gateway.advance(bar)

        # Cycle 1: full ENTER -> FILL -> PROTECTIVE STOP FILL -> CLOSED episode.
        entry1_decision = anchor
        entry1_bar = _bar(
            timeframe=timeframe,
            start=entry1_decision - timeframe.nominal_duration,
            end=entry1_decision,
            price=100.0,
            volume=10_000.0,
        )
        _advance(entry1_bar)
        receipt1 = gateway.route(
            signal=_signal(timeframe, entry1_decision, SignalAction.ENTER_LONG),
            source_bar=entry1_bar,
            evaluated_at=entry1_decision,
            ownership_token="owner-1",
        )
        assert receipt1.outcome == "ADMITTED", receipt1
        parent1 = handler.get_order(receipt1.parent_client_order_id)

        fill1_end = entry1_decision + timeframe.nominal_duration
        fill1_bar = _bar(
            timeframe=timeframe,
            start=entry1_decision,
            end=fill1_end,
            price=parent1.limit_price,
            volume=10_000.0,
        )
        _advance(fill1_bar)
        assert handler.get_order(receipt1.parent_client_order_id).status.value == "filled"

        protective_client_order_id = f"{receipt1.parent_client_order_id}-oto-stop"
        protective_stop = handler.get_order(protective_client_order_id)
        stop_bar_end = fill1_end + timeframe.nominal_duration
        stop_bar = _bar(
            timeframe=timeframe,
            start=fill1_end,
            end=stop_bar_end,
            price=protective_stop.stop_price,
            volume=10_000.0,
        )
        _advance(stop_bar)
        assert handler.get_order(protective_client_order_id).status.value == "filled"

        if self.break_after_cycle1:
            return

        if self.with_historical_exit:
            # x: a genuine EXIT_LONG signal dispatched on this exact same
            # bar -- real production resolves it cleanly (ALREADY_RESOLVED,
            # never raising) via the identical stale-closure fallback.
            historical_exit_receipt = gateway.route(
                signal=_signal(timeframe, stop_bar_end, SignalAction.EXIT_LONG),
                source_bar=stop_bar,
                evaluated_at=stop_bar_end,
            )
            assert historical_exit_receipt.outcome == "ALREADY_RESOLVED", historical_exit_receipt
            self.historical_exit_trigger_key = historical_exit_receipt.trigger_key

        cursor = stop_bar_end
        for i in range(self.resolved_round_trips):
            # An entirely unrelated, already fully-resolved round trip:
            # ENTER -> full FILL -> a genuine technical EXIT_LONG dispatched
            # while the protective stop is still live (`status == "submitted"`,
            # zero fill) -- the exact real precondition `ProtectiveExitHandoff
            # Store.prepare()` requires -- which real production resolves as
            # `HANDOFF_CONFIRMED` (`_route_exit_long`'s own replace-protection
            # path), replacing the stop with a MARKET SELL close order that
            # then fills on the very next bar, CLOSING the episode via a real
            # `strategy_exit` close_reservation -- never a protective_stop one.
            rt_entry_decision = cursor + timeframe.nominal_duration
            rt_entry_bar = _bar(
                timeframe=timeframe,
                start=cursor,
                end=rt_entry_decision,
                price=100.0,
                volume=10_000.0,
            )
            _advance(rt_entry_bar)
            rt_entry_receipt = gateway.route(
                signal=_signal(timeframe, rt_entry_decision, SignalAction.ENTER_LONG),
                source_bar=rt_entry_bar,
                evaluated_at=rt_entry_decision,
                ownership_token=f"owner-resolved-round-trip-{i}",
            )
            assert rt_entry_receipt.outcome == "ADMITTED", rt_entry_receipt
            rt_parent = handler.get_order(rt_entry_receipt.parent_client_order_id)

            rt_fill_end = rt_entry_decision + timeframe.nominal_duration
            rt_fill_bar = _bar(
                timeframe=timeframe,
                start=rt_entry_decision,
                end=rt_fill_end,
                price=rt_parent.limit_price,
                volume=10_000.0,
            )
            _advance(rt_fill_bar)
            assert (
                handler.get_order(rt_entry_receipt.parent_client_order_id).status.value == "filled"
            )

            rt_exit_decision = rt_fill_end
            rt_exit_receipt = gateway.route(
                signal=_signal(timeframe, rt_exit_decision, SignalAction.EXIT_LONG),
                source_bar=rt_fill_bar,
                evaluated_at=rt_exit_decision,
            )
            assert rt_exit_receipt.outcome == "HANDOFF_CONFIRMED", rt_exit_receipt

            rt_close_end = rt_exit_decision + timeframe.nominal_duration
            rt_close_bar = _bar(
                timeframe=timeframe,
                start=rt_exit_decision,
                end=rt_close_end,
                price=100.0,
                volume=10_000.0,
            )
            _advance(rt_close_bar)
            self.resolved_round_trip_trigger_keys.append(
                (rt_entry_receipt.trigger_key, rt_exit_receipt.trigger_key)
            )
            cursor = rt_close_end

        # Cycle 2: partial-fill ENTER, no episode, then a fresh EXIT.
        entry2_decision = cursor + timeframe.nominal_duration
        entry2_bar = _bar(
            timeframe=timeframe,
            start=cursor,
            end=entry2_decision,
            price=100.0,
            volume=10_000.0,
        )
        _advance(entry2_bar)
        receipt2 = gateway.route(
            signal=_signal(timeframe, entry2_decision, SignalAction.ENTER_LONG),
            source_bar=entry2_bar,
            evaluated_at=entry2_decision,
            ownership_token="owner-2",
        )
        assert receipt2.outcome == "ADMITTED", receipt2.rejection_reason
        parent2 = handler.get_order(receipt2.parent_client_order_id)

        fill2_end = entry2_decision + timeframe.nominal_duration
        partial_fill2_bar = _bar(
            timeframe=timeframe,
            start=entry2_decision,
            end=fill2_end,
            price=parent2.limit_price,
            volume=parent2.quantity * 0.2,
        )
        # Requirement 3 (independent re-review remediation): the current
        # EXIT `y` is dispatched against this exact same bar whose own
        # advance() call just ingested the fresh partial fill -- proving
        # advance-before-dispatch on one bar, never a later, separate bar.
        _advance(partial_fill2_bar)
        assert handler.get_order(receipt2.parent_client_order_id).status.value == "partially_filled"

        exit2_decision = fill2_end
        gateway.route(
            signal=_signal(timeframe, exit2_decision, SignalAction.EXIT_LONG),
            source_bar=partial_fill2_bar,
            evaluated_at=exit2_decision,
        )


def _run_backtest_with_scripted_engine(
    tmp_path: Path, *, scripted_run: _ScriptedEngineRun
) -> tuple:
    _strategy, timeframe = _spy_strategy_and_timeframe()
    runtime_config_dir = _write_runtime_config_dir(tmp_path)
    data_path = _write_minimal_data_file(
        tmp_path, timeframe, datetime.now(UTC) - timedelta(days=11)
    )
    config_path = tmp_path / "backtest.yaml"
    config_path.write_text(
        (DEFAULT_CONFIG_DIR / "backtest.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    output_dir = tmp_path / "output"

    def _run(engine_self: EventDrivenEngine) -> None:
        return scripted_run(engine_self)

    RiskContextService._reset_for_testing()
    try:
        with patch.object(EventDrivenEngine, "run", _run):
            result = run_backtest(
                config_path, [data_path], output_dir, runtime_config_dir=runtime_config_dir
            )
        return result, output_dir
    finally:
        RiskContextService._reset_for_testing()


class _BtcResolvedRoundTripScriptedRun:
    """Minimal scripted sequence reproducing exactly one genuine, entirely
    ordinary ENTER -> full FILL -> technical EXIT_LONG ->
    `AdmissionExecutionGateway._route_exit_long`'s own real
    `HANDOFF_CONFIRMED` replace-protection path -> MARKET-replacement fill
    -> CLOSED episode round trip, driven against a real BTC/USD ('crypto'
    market_type -- GTC/STOP_LIMIT protective terms) strategy/gateway
    composition -- independent-review remediation (Finding 5): every other
    'ordinary resolved round trip' fixture in this module reuses the
    SPY-only `_ScriptedEngineRun`/`_spy_strategy_and_timeframe`, so this is
    the one genuine BTC/USD identity/quantity-scale/crypto-terms
    regression coverage for `_authenticate_resolved_intervening_round_
    trip`. No SQL row is ever hand-inserted -- every row is produced by
    real production code, exactly like every other fixture in this
    module."""

    def __init__(self, *, preserve_dir: Path) -> None:
        # `run_backtest`'s own ephemeral db is deleted on cleanup once
        # `engine.run()` (this callable) returns and the run itself
        # completes successfully -- unlike the exception-path fixtures
        # elsewhere in this module, there is no later
        # `RunBacktestCapitalSafetyIneligibleError` moment to intercept, so
        # the live db is copied here, while it still exists, before this
        # callable returns.
        self._preserve_dir = preserve_dir
        self.db_path: Path | None = None
        self.enter_trigger_key: str | None = None
        self.exit_trigger_key: str | None = None
        self.enter_decision_time: datetime | None = None
        self.closed_at: datetime | None = None

    def __call__(self, engine_self: EventDrivenEngine) -> None:
        gateway = engine_self._gateway
        service = gateway._risk_context_service
        handler = gateway._handler
        strategy, timeframe = _symbol_strategy_and_timeframe("BTC/USD")

        anchor = datetime.now(UTC) - timedelta(days=10)
        _seed_atr_history_for(
            service._atr_provider,
            symbol="BTC/USD",
            timeframe=timeframe,
            before=anchor,
            price=30_000.0,
            spread=300.0,
        )

        def _advance(bar: Bar) -> None:
            service._clock.advance(bar.end)
            gateway.advance(bar)

        entry_decision = anchor
        entry_bar = _bar_for(
            symbol="BTC/USD",
            timeframe=timeframe,
            start=entry_decision - timeframe.nominal_duration,
            end=entry_decision,
            price=30_000.0,
            volume=10_000.0,
        )
        _advance(entry_bar)
        entry_receipt = gateway.route(
            signal=_signal_for(
                strategy_id=strategy.name,
                symbol="BTC/USD",
                timeframe=timeframe,
                decision_time=entry_decision,
                action=SignalAction.ENTER_LONG,
            ),
            source_bar=entry_bar,
            evaluated_at=entry_decision,
            ownership_token="owner-btc-resolved-round-trip",
        )
        assert entry_receipt.outcome == "ADMITTED", entry_receipt
        parent = handler.get_order(entry_receipt.parent_client_order_id)

        fill_end = entry_decision + timeframe.nominal_duration
        fill_bar = _bar_for(
            symbol="BTC/USD",
            timeframe=timeframe,
            start=entry_decision,
            end=fill_end,
            price=parent.limit_price,
            volume=10_000.0,
        )
        _advance(fill_bar)
        assert handler.get_order(entry_receipt.parent_client_order_id).status.value == "filled"

        exit_decision = fill_end
        exit_receipt = gateway.route(
            signal=_signal_for(
                strategy_id=strategy.name,
                symbol="BTC/USD",
                timeframe=timeframe,
                decision_time=exit_decision,
                action=SignalAction.EXIT_LONG,
            ),
            source_bar=fill_bar,
            evaluated_at=exit_decision,
        )
        assert exit_receipt.outcome == "HANDOFF_CONFIRMED", exit_receipt

        close_end = exit_decision + timeframe.nominal_duration
        close_bar = _bar_for(
            symbol="BTC/USD",
            timeframe=timeframe,
            start=exit_decision,
            end=close_end,
            price=30_000.0,
            volume=10_000.0,
        )
        _advance(close_bar)

        self.enter_trigger_key = entry_receipt.trigger_key
        self.exit_trigger_key = exit_receipt.trigger_key
        self.enter_decision_time = entry_decision
        self.closed_at = close_end

        import shutil

        live_db_path = service._db_path
        preserved = self._preserve_dir / "preserved.sqlite3"
        shutil.copy(live_db_path, preserved)
        for suffix in ("-wal", "-shm"):
            candidate = Path(str(live_db_path) + suffix)
            if candidate.exists():
                shutil.copy(candidate, str(preserved) + suffix)
        self.db_path = preserved


def _run_backtest_with_btc_resolved_round_trip(tmp_path: Path) -> _BtcResolvedRoundTripScriptedRun:
    _strategy, timeframe = _symbol_strategy_and_timeframe("BTC/USD")
    runtime_config_dir = _write_runtime_config_dir_for_strategy(
        tmp_path, "btc_momentum_breakout.yaml"
    )
    data_path = _write_minimal_data_file_for(
        tmp_path,
        symbol="BTC/USD",
        timeframe=timeframe,
        anchor=datetime.now(UTC) - timedelta(days=11),
        filename="btc.jsonl",
    )
    config_path = tmp_path / "backtest.yaml"
    config_path.write_text(
        (DEFAULT_CONFIG_DIR / "backtest.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    output_dir = tmp_path / "output"
    scripted_run = _BtcResolvedRoundTripScriptedRun(preserve_dir=tmp_path)

    def _run(engine_self: EventDrivenEngine) -> None:
        return scripted_run(engine_self)

    RiskContextService._reset_for_testing()
    try:
        with patch.object(EventDrivenEngine, "run", _run):
            run_backtest(
                config_path, [data_path], output_dir, runtime_config_dir=runtime_config_dir
            )
    finally:
        RiskContextService._reset_for_testing()
    scripted_run.runtime_config_dir = runtime_config_dir
    return scripted_run


class _BtcStaleClosurePartialEntryScriptedRun:
    """BTC/USD structural equivalent of `_ScriptedEngineRun`'s cycle 1
    (protective-stop-fill closure) + cycle 2 (partial-fill fresh ENTER,
    then the current EXIT that raises) -- independent-review remediation
    (P3): the one genuine BTC/USD identity/crypto-policy regression
    coverage for the broker-inert completed signal cycle excusal
    mechanism itself, with the genuine partial-entry candidate also
    present. No SQL row is ever hand-inserted by this callable -- every
    row through the genuine partial entry is produced by real production
    code; the caller inserts its own broker-inert pairs into the gap
    (`gap_start`/`gap_end`) only after this callable has already raised
    and `run_backtest`'s own db_path is captured, exactly like `_seed_
    full_graph`'s own established capturing pattern."""

    def __init__(self) -> None:
        self.gap_start: datetime | None = None
        self.gap_end: datetime | None = None

    def __call__(self, engine_self: EventDrivenEngine) -> None:
        gateway = engine_self._gateway
        service = gateway._risk_context_service
        handler = gateway._handler
        strategy, timeframe = _symbol_strategy_and_timeframe("BTC/USD")

        anchor = datetime.now(UTC) - timedelta(days=10)
        _seed_atr_history_for(
            service._atr_provider,
            symbol="BTC/USD",
            timeframe=timeframe,
            before=anchor,
            price=30_000.0,
            spread=300.0,
        )

        def _advance(bar: Bar) -> None:
            service._clock.advance(bar.end)
            gateway.advance(bar)

        # Cycle 1: full ENTER -> FILL -> PROTECTIVE STOP FILL -> CLOSED episode.
        entry1_decision = anchor
        entry1_bar = _bar_for(
            symbol="BTC/USD",
            timeframe=timeframe,
            start=entry1_decision - timeframe.nominal_duration,
            end=entry1_decision,
            price=30_000.0,
            volume=10_000.0,
        )
        _advance(entry1_bar)
        receipt1 = gateway.route(
            signal=_signal_for(
                strategy_id=strategy.name,
                symbol="BTC/USD",
                timeframe=timeframe,
                decision_time=entry1_decision,
                action=SignalAction.ENTER_LONG,
            ),
            source_bar=entry1_bar,
            evaluated_at=entry1_decision,
            ownership_token="owner-btc-stale-1",
        )
        assert receipt1.outcome == "ADMITTED", receipt1
        parent1 = handler.get_order(receipt1.parent_client_order_id)

        fill1_end = entry1_decision + timeframe.nominal_duration
        fill1_bar = _bar_for(
            symbol="BTC/USD",
            timeframe=timeframe,
            start=entry1_decision,
            end=fill1_end,
            price=parent1.limit_price,
            volume=10_000.0,
        )
        _advance(fill1_bar)
        assert handler.get_order(receipt1.parent_client_order_id).status.value == "filled"

        protective_client_order_id = f"{receipt1.parent_client_order_id}-oto-stop"
        protective_stop = handler.get_order(protective_client_order_id)
        stop_bar_end = fill1_end + timeframe.nominal_duration
        stop_bar = _bar_for(
            symbol="BTC/USD",
            timeframe=timeframe,
            start=fill1_end,
            end=stop_bar_end,
            price=protective_stop.stop_price,
            volume=10_000.0,
            spread=300.0,
        )
        _advance(stop_bar)
        assert handler.get_order(protective_client_order_id).status.value == "filled"

        self.gap_start = stop_bar_end
        self.gap_end = stop_bar_end + timeframe.nominal_duration

        # Cycle 2: partial-fill ENTER, no episode, then the current EXIT
        # that raises.
        entry2_decision = self.gap_end
        entry2_bar = _bar_for(
            symbol="BTC/USD",
            timeframe=timeframe,
            start=stop_bar_end,
            end=entry2_decision,
            price=30_000.0,
            volume=10_000.0,
        )
        _advance(entry2_bar)
        receipt2 = gateway.route(
            signal=_signal_for(
                strategy_id=strategy.name,
                symbol="BTC/USD",
                timeframe=timeframe,
                decision_time=entry2_decision,
                action=SignalAction.ENTER_LONG,
            ),
            source_bar=entry2_bar,
            evaluated_at=entry2_decision,
            ownership_token="owner-btc-stale-2",
        )
        assert receipt2.outcome == "ADMITTED", receipt2.rejection_reason
        parent2 = handler.get_order(receipt2.parent_client_order_id)

        fill2_end = entry2_decision + timeframe.nominal_duration
        partial_fill2_bar = _bar_for(
            symbol="BTC/USD",
            timeframe=timeframe,
            start=entry2_decision,
            end=fill2_end,
            price=parent2.limit_price,
            volume=parent2.quantity * 0.2,
            spread=300.0,
        )
        _advance(partial_fill2_bar)
        assert handler.get_order(receipt2.parent_client_order_id).status.value == "partially_filled"

        exit2_decision = fill2_end
        gateway.route(
            signal=_signal_for(
                strategy_id=strategy.name,
                symbol="BTC/USD",
                timeframe=timeframe,
                decision_time=exit2_decision,
                action=SignalAction.EXIT_LONG,
            ),
            source_bar=partial_fill2_bar,
            evaluated_at=exit2_decision,
        )


def _seed_btc_stale_closure_graph(tmp_path: Path) -> SimpleNamespace:
    """BTC/USD equivalent of `_seed_full_graph` -- runs the real scripted
    cycle1/cycle2 sequence, captures the raised exception's own
    `causal_origin` and the run's own ephemeral `db_path` (preserved past
    cleanup) via the identical capturing-patch pattern `_seed_full_graph`
    itself established, and returns both plus the run's own real
    `runtime_config_dir` (needed by the new policy-identity check, which
    `DEFAULT_CONFIG_DIR` alone can never satisfy for a BTC/crypto-policy
    run)."""
    captured: dict[str, object] = {}
    real_authenticate = _authenticate_capital_safety_ineligibility

    def _capturing_authenticate(db_path, causal_origin, **kwargs):
        captured["db_path"] = db_path
        captured["causal_origin"] = causal_origin
        preserved = tmp_path / "preserved.sqlite3"
        import shutil

        shutil.copy(db_path, preserved)
        for suffix in ("-wal", "-shm"):
            candidate = Path(str(db_path) + suffix)
            if candidate.exists():
                shutil.copy(candidate, str(preserved) + suffix)
        captured["preserved"] = preserved
        return real_authenticate(db_path, causal_origin, **kwargs)

    _strategy, timeframe = _symbol_strategy_and_timeframe("BTC/USD")
    runtime_config_dir = _write_runtime_config_dir_for_strategy(
        tmp_path, "btc_momentum_breakout.yaml"
    )
    data_path = _write_minimal_data_file_for(
        tmp_path,
        symbol="BTC/USD",
        timeframe=timeframe,
        anchor=datetime.now(UTC) - timedelta(days=11),
        filename="btc.jsonl",
    )
    config_path = tmp_path / "backtest.yaml"
    config_path.write_text(
        (DEFAULT_CONFIG_DIR / "backtest.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    output_dir = tmp_path / "output"
    scripted_run = _BtcStaleClosurePartialEntryScriptedRun()

    def _run(engine_self: EventDrivenEngine) -> None:
        return scripted_run(engine_self)

    with patch(
        "tradebot.backtest.runner._authenticate_capital_safety_ineligibility",
        _capturing_authenticate,
    ):
        RiskContextService._reset_for_testing()
        try:
            with patch.object(EventDrivenEngine, "run", _run):
                with pytest.raises(RunBacktestCapitalSafetyIneligibleError):
                    run_backtest(
                        config_path,
                        [data_path],
                        output_dir,
                        runtime_config_dir=runtime_config_dir,
                    )
        finally:
            RiskContextService._reset_for_testing()
    return SimpleNamespace(
        db_path=captured["preserved"],
        causal_origin=captured["causal_origin"],
        runtime_config_dir=runtime_config_dir,
        gap_start=scripted_run.gap_start,
        gap_end=scripted_run.gap_end,
    )


class TestOrdinaryResolvedRoundTripBtcCoverage:
    """Independent-review remediation (Finding 5): every 'ordinary resolved
    round trip' fixture elsewhere in this module
    (`_seed_full_graph_with_resolved_round_trips`/`_ScriptedEngineRun`) is
    built entirely against the SPY equity strategy/gateway composition --
    this module's own docstring previously overclaimed that this
    organically reproduced 'a real multi-year BTC/USD validation run',
    when no fixture ever actually exercised BTC/USD's own real identity,
    quantity-scale, or crypto GTC/STOP_LIMIT protective terms. This test
    drives one genuine BTC/USD round trip through the real production
    admission stack instead, then directly proves `_authenticate_resolved_
    intervening_round_trip` (the 'resolved ENTER evidence' path) accepts
    it -- the one genuine BTC-identity regression coverage this
    authenticator previously lacked."""

    def test_direct_call_accepts_genuine_btc_resolved_round_trip(self, tmp_path: Path):
        from tradebot.backtest.runner import _authenticate_resolved_intervening_round_trip
        from tradebot.execution.admission.phase8_execution_schema import (
            register_phase8_execution_sql_functions,
        )

        scripted_run = _run_backtest_with_btc_resolved_round_trip(tmp_path)

        conn = open_connection(scripted_run.db_path)
        register_phase8_execution_sql_functions(conn, config_dir=scripted_run.runtime_config_dir)
        try:
            entry = conn.execute(
                "SELECT symbol, quantity_scale FROM entry_reservations WHERE trigger_key = ?",
                (scripted_run.enter_trigger_key,),
            ).fetchone()
            assert entry["symbol"] == "BTC/USD"
            assert entry["quantity_scale"] == QUANTITY_SCALE

            handoff = conn.execute(
                "SELECT target_order_type, target_time_in_force FROM protective_exit_handoffs "
                "WHERE strategy_exit_close_reservation_id = ("
                "SELECT close_reservation_id FROM close_reservations WHERE trigger_key = ?)",
                (scripted_run.exit_trigger_key,),
            ).fetchone()
            assert handoff["target_order_type"] == "stop_limit"
            assert handoff["target_time_in_force"] == "gtc"

            _strategy, timeframe = _symbol_strategy_and_timeframe("BTC/USD")
            result = _authenticate_resolved_intervening_round_trip(
                conn,
                strategy_id="btc_momentum_breakout",
                symbol="BTC/USD",
                timeframe=timeframe,
                enter_trigger_key=scripted_run.enter_trigger_key,
                enter_decision_time=scripted_run.enter_decision_time,
                window_end=scripted_run.closed_at,
                closure_event_at=scripted_run.enter_decision_time - timedelta(days=1),
                excluded_trigger_keys=frozenset(),
                excluded_episode_id="pe-excluded-none",
                config_dir=scripted_run.runtime_config_dir,
            )
            assert result == scripted_run.exit_trigger_key
        finally:
            conn.close()


class TestResolvedRoundTripCurrentPolicyIdentity:
    """Finding: `_authenticate_resolved_intervening_round_trip` proved a
    genuinely CLOSED, unrelated round trip's own admission/fill/handoff
    graph, but never required either leg's own persisted risk-policy
    evidence to carry the exact current authoritative canonical-policy
    identity (schema v2, evaluator v1, current config) -- exactly the same
    rule `_authenticate_broker_inert_completed_signal_cycle`'s own paired
    legs, and every role `_authenticate_origin_intervening_window` itself
    accepts (Finding 6), are already held to. A stale-schema reconstruction
    of the identical `RiskConfig`, or a config that has since changed
    underneath an otherwise-untouched persisted policy, must never be
    silently excused merely because the underlying round trip's own fill/
    handoff graph is genuine."""

    @pytest.fixture()
    def graph(self, tmp_path: Path) -> _BtcResolvedRoundTripScriptedRun:
        return _run_backtest_with_btc_resolved_round_trip(tmp_path)

    def _authenticate(
        self, graph: _BtcResolvedRoundTripScriptedRun, *, config_dir: Path
    ) -> str | None:
        from tradebot.backtest.runner import _authenticate_resolved_intervening_round_trip

        _strategy, timeframe = _symbol_strategy_and_timeframe("BTC/USD")
        conn = open_connection(graph.db_path)
        register_phase8_execution_sql_functions(conn, config_dir=graph.runtime_config_dir)
        try:
            return _authenticate_resolved_intervening_round_trip(
                conn,
                strategy_id="btc_momentum_breakout",
                symbol="BTC/USD",
                timeframe=timeframe,
                enter_trigger_key=graph.enter_trigger_key,
                enter_decision_time=graph.enter_decision_time,
                window_end=graph.closed_at,
                closure_event_at=graph.enter_decision_time - timedelta(days=1),
                excluded_trigger_keys=frozenset(),
                excluded_episode_id="pe-excluded-none",
                config_dir=config_dir,
            )
        finally:
            conn.close()

    def test_genuine_current_policy_pair_is_accepted(self, graph: _BtcResolvedRoundTripScriptedRun):
        assert (
            self._authenticate(graph, config_dir=graph.runtime_config_dir) == graph.exit_trigger_key
        )

    def test_entry_leg_stale_policy_schema_is_fatal(self, graph: _BtcResolvedRoundTripScriptedRun):
        conn = open_connection(graph.db_path)
        try:
            _downgrade_trigger_policy_to_stale_schema_v1(
                conn, graph.enter_trigger_key, runtime_config_dir=graph.runtime_config_dir
            )
        finally:
            conn.close()
        assert self._authenticate(graph, config_dir=graph.runtime_config_dir) is None

    def test_exit_leg_stale_policy_schema_is_fatal(self, graph: _BtcResolvedRoundTripScriptedRun):
        conn = open_connection(graph.db_path)
        try:
            _downgrade_trigger_policy_to_stale_schema_v1(
                conn, graph.exit_trigger_key, runtime_config_dir=graph.runtime_config_dir
            )
        finally:
            conn.close()
        assert self._authenticate(graph, config_dir=graph.runtime_config_dir) is None

    def test_wrong_current_config_hash_is_fatal(self, graph: _BtcResolvedRoundTripScriptedRun):
        risk_path = graph.runtime_config_dir / "risk.yaml"
        risk_text = risk_path.read_text(encoding="utf-8")
        mutated_text = risk_text.replace("per_position_max_pct: 90.0", "per_position_max_pct: 80.0")
        assert mutated_text != risk_text
        risk_path.write_text(mutated_text, encoding="utf-8")
        assert self._authenticate(graph, config_dir=graph.runtime_config_dir) is None


class TestCapitalSafetyIneligibilityEvidence:
    def _valid_fields(self) -> dict:
        entry_decision_time = datetime(2026, 1, 2, tzinfo=UTC)
        return dict(
            reason_code="partial_fill_entry_no_episode_protective_exit_relationship_mismatch",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            timeframe="15minute:session_open",
            exit_trigger_key="trg-exit",
            exit_decision_time=entry_decision_time + timedelta(hours=2),
            entry_trigger_key="trg-enter",
            entry_reservation_id="er-1",
            entry_decision_time=entry_decision_time,
            parent_client_order_id="tb-1",
            quantity_scale=8,
            requested_quantity=100,
            filled_quantity=20,
            remaining_quantity=80,
            released_quantity=0,
            closure_position_episode_id="pe-1",
            closure_closed_at=entry_decision_time - timedelta(hours=1),
        )

    def _build(self, **overrides) -> CapitalSafetyIneligibilityEvidence:
        fields = self._valid_fields() | overrides
        from tradebot.backtest.runner import _capital_safety_evidence_digest

        digest = _capital_safety_evidence_digest(
            CapitalSafetyIneligibilityEvidence.model_construct(evidence_digest="0" * 64, **fields)
        )
        return CapitalSafetyIneligibilityEvidence(evidence_digest=digest, **fields)

    def test_valid_evidence_round_trips(self):
        evidence = self._build()
        assert evidence.filled_quantity == 20

    def test_rejects_released_quantity_nonzero(self):
        with pytest.raises(Exception):
            self._build(released_quantity=1)

    def test_rejects_filled_not_less_than_requested(self):
        with pytest.raises(Exception):
            self._build(filled_quantity=100)

    def test_rejects_zero_filled_quantity(self):
        with pytest.raises(Exception):
            self._build(filled_quantity=0)

    def test_rejects_remaining_quantity_mismatch(self):
        with pytest.raises(Exception):
            self._build(remaining_quantity=1)

    def test_rejects_closure_after_entry_decision(self):
        with pytest.raises(Exception):
            self._build(closure_closed_at=self._valid_fields()["entry_decision_time"])

    def test_rejects_exit_before_entry_decision(self):
        with pytest.raises(Exception):
            self._build(exit_decision_time=self._valid_fields()["entry_decision_time"])

    def test_rejects_tampered_evidence_digest(self):
        fields = self._valid_fields()
        with pytest.raises(Exception):
            CapitalSafetyIneligibilityEvidence(evidence_digest="1" * 64, **fields)


class TestExactGraphProducesTerminalIneligibility:
    """The mandatory "exact graph -> terminal ineligible, no score,
    candidate-wide" case: a real `run_backtest()` call, through the real
    engine/gateway/admission stack, ends in `RunBacktestCapitalSafetyIneligibleError`
    -- never a raw traceback, never a written metrics/artifact set."""

    def test_run_backtest_raises_structured_error_with_no_artifacts(self, tmp_path: Path):
        result, output_dir = None, None
        try:
            with pytest.raises(RunBacktestCapitalSafetyIneligibleError) as excinfo:
                result, output_dir = _run_backtest_with_scripted_engine(
                    tmp_path, scripted_run=_ScriptedEngineRun()
                )
        finally:
            pass
        exc = excinfo.value
        assert exc.evidence.reason_code == (
            "partial_fill_entry_no_episode_protective_exit_relationship_mismatch"
        )
        assert exc.evidence.strategy_id == _STRATEGY_NAME
        assert exc.evidence.symbol == _SYMBOL
        assert exc.evidence.filled_quantity > 0
        assert exc.evidence.remaining_quantity > 0
        assert exc.evidence.released_quantity == 0
        assert exc.run_id
        # No artifact directory for this run_id was ever written -- this run
        # is not a success and carries no metrics (accepted semantics item 3).
        output_root = tmp_path / "output"
        run_dir = output_root / exc.run_id
        assert not run_dir.exists() or not any(run_dir.iterdir())


class _UnrelatedMismatchAfterGoldenGraph:
    """Builds the exact real, fully-qualifying golden ledger (cycle 1 +
    cycle 2, `_ScriptedEngineRun`'s own real production admission calls),
    then raises a fabricated `ProtectiveExitHandoffInterveningStrategySignal
    MismatchError` whose own `causal_origin` names an `exit_trigger_key`
    that never existed in this run's ledger at all -- proving the runner's
    classifier authenticates the *actual* raised exception's own origin,
    never "any" coincidentally-qualifying graph elsewhere in the same run
    (module docstring addendum requirement 14, decisive false-positive
    coverage)."""

    def __call__(self, engine_self: EventDrivenEngine) -> None:
        try:
            _ScriptedEngineRun()(engine_self)
        except ProtectiveExitHandoffInterveningStrategySignalMismatchError as exc:
            bogus_origin = exc.causal_origin.model_copy(
                update={"exit_trigger_key": "trg-unrelated-exit-never-in-ledger"}
            )
            raise ProtectiveExitHandoffInterveningStrategySignalMismatchError(
                "unrelated structured mismatch for a decisive false-positive test",
                causal_origin=bogus_origin,
            ) from exc


class TestUnrelatedCoincidentalPartialRowRemainsFatal:
    """Decisive false-positive coverage (module docstring addendum
    requirement 14): an unrelated `ProtectiveExitHandoffInterveningStrategy
    SignalMismatchError` -- one whose own `causal_origin` does not name this
    ledger's real EXIT trigger -- must remain fatal even while a fully
    qualifying partial-entry graph coincidentally exists in the very same
    run."""

    def test_unrelated_causal_origin_reraises_original_despite_qualifying_graph(
        self, tmp_path: Path
    ):
        with pytest.raises(ProtectiveExitHandoffInterveningStrategySignalMismatchError) as excinfo:
            _run_backtest_with_scripted_engine(
                tmp_path, scripted_run=_UnrelatedMismatchAfterGoldenGraph()
            )
        assert excinfo.value.causal_origin.exit_trigger_key == "trg-unrelated-exit-never-in-ledger"


def _seed_full_graph(tmp_path: Path) -> SimpleNamespace:
    """Runs the exact golden-path scripted sequence and returns the
    resulting run's own ephemeral `db_path` (preserved past cleanup) and the
    exact `causal_origin` `find_protective_fill_closed_episode` itself
    raised with, captured out of the `RunBacktestCapitalSafetyIneligibleError`
    path -- reused as a real fixture by the negative/mutation tests below,
    which perturb one already-real fact at a time rather than hand-rolling
    SQL from scratch."""
    captured: dict[str, object] = {}
    real_authenticate = _authenticate_capital_safety_ineligibility

    def _capturing_authenticate(
        db_path: Path, causal_origin: InterveningStrategySignalCausalOrigin, **kwargs
    ):
        captured["db_path"] = db_path
        captured["causal_origin"] = causal_origin
        # Keep db_path alive past run_backtest's own cleanup by copying it.
        preserved = tmp_path / "preserved.sqlite3"
        import shutil

        shutil.copy(db_path, preserved)
        for suffix in ("-wal", "-shm"):
            candidate = Path(str(db_path) + suffix)
            if candidate.exists():
                shutil.copy(candidate, str(preserved) + suffix)
        captured["preserved"] = preserved
        return real_authenticate(db_path, causal_origin, **kwargs)

    with patch(
        "tradebot.backtest.runner._authenticate_capital_safety_ineligibility",
        _capturing_authenticate,
    ):
        with pytest.raises(RunBacktestCapitalSafetyIneligibleError):
            _run_backtest_with_scripted_engine(tmp_path, scripted_run=_ScriptedEngineRun())
    return SimpleNamespace(db_path=captured["preserved"], causal_origin=captured["causal_origin"])


def _downgrade_trigger_policy_to_stale_schema_v1(
    conn, trigger_key: str, *, runtime_config_dir: Path
) -> None:
    """Finding 6: rewrites `trigger_key`'s own persisted risk-policy
    evidence to the older V1 schema's canonical policy -- computed from the
    identical `RiskConfig` the real run actually used, so the two schema
    versions reconstruct an *equal* `RiskConfig` -- proving the exact
    current-policy-hash requirement (schema v2, evaluator v1, current
    config), never a `RiskConfig` value-equality comparison, is what
    actually gates each role. `trigger_signal_envelopes` carries no
    immutability trigger on `policy_hash`, so a direct `UPDATE` genuinely
    reproduces "this trigger's own policy evidence was persisted under a
    stale schema" rather than requiring a hand-rolled bypass."""
    stale_v1 = build_canonical_policy(
        load_risk_config(runtime_config_dir),
        SUPPORTED_RISK_EVALUATOR_VERSION,
        schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1,
    )
    conn.execute(
        "INSERT INTO risk_policy_snapshots (policy_hash, schema_version, evaluator_version, "
        "canonical_policy_json, first_recorded_at) VALUES (?, ?, ?, ?, ?) "
        "ON CONFLICT(policy_hash) DO NOTHING",
        (
            stale_v1.policy_hash,
            stale_v1.schema_version,
            stale_v1.evaluator_version,
            stale_v1.canonical_policy_json,
            datetime.now(UTC).isoformat(),
        ),
    )
    conn.execute(
        "UPDATE trigger_signal_envelopes SET policy_hash = ? WHERE trigger_key = ?",
        (stale_v1.policy_hash, trigger_key),
    )
    conn.commit()


class TestFinding6CurrentPolicyIdentityPerRole:
    """Finding 6: every role `_authenticate_origin_intervening_window`
    accepts as legitimate must itself carry the exact current authoritative
    canonical-policy hash (schema v2, evaluator v1, current config) -- never
    a `RiskConfig` value-equality comparison, which the older V1 schema can
    satisfy despite being a genuinely different canonical policy. Each test
    downgrades exactly one role's own persisted policy evidence to a V1
    reconstruction of the identical `RiskConfig`, proving the schema/
    evaluator/hash identity itself -- not the underlying risk parameters --
    is what gates acceptance."""

    @pytest.fixture()
    def graph(self, tmp_path: Path) -> SimpleNamespace:
        return _seed_full_graph(tmp_path)

    def test_fresh_partial_entry_stale_policy_schema_is_fatal(
        self, graph: SimpleNamespace, tmp_path: Path
    ):
        conn = open_connection(graph.db_path)
        try:
            _downgrade_trigger_policy_to_stale_schema_v1(
                conn,
                graph.causal_origin.intervening_trigger_key,
                runtime_config_dir=tmp_path / "runtime",
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
            )
            is None
        )

    def test_current_exit_stale_policy_schema_is_fatal(
        self, graph: SimpleNamespace, tmp_path: Path
    ):
        conn = open_connection(graph.db_path)
        try:
            _downgrade_trigger_policy_to_stale_schema_v1(
                conn,
                graph.causal_origin.exit_trigger_key,
                runtime_config_dir=tmp_path / "runtime",
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
            )
            is None
        )

    def test_origin_trigger_stale_policy_schema_is_fatal(
        self, graph: SimpleNamespace, tmp_path: Path
    ):
        conn = open_connection(graph.db_path)
        try:
            _downgrade_trigger_policy_to_stale_schema_v1(
                conn,
                graph.causal_origin.opening_entry_trigger_key,
                runtime_config_dir=tmp_path / "runtime",
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
            )
            is None
        )


class TestAuthenticateOneCandidateMutations:
    """Perturbs one already-real fact at a time from the golden fixture,
    proving every mandatory fatal case re-raises (returns `None`) rather
    than fabricating or over-fitting a positive proof. Every mutation that
    the immutable production schema would reject at write time is
    constructed via `_bypass_triggers` (drop the exact guarding trigger,
    write the corrupted-at-rest row, reinstall and verify the trigger byte-
    identical) -- the schema's own authority is never weakened, and no
    `IntegrityError` is ever treated as this fixture's own success."""

    @pytest.fixture()
    def graph(self, tmp_path: Path) -> SimpleNamespace:
        return _seed_full_graph(tmp_path)

    def test_golden_path_proves_evidence(self, graph: SimpleNamespace, tmp_path: Path):
        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
        )
        assert evidence is not None
        assert evidence.strategy_id == _STRATEGY_NAME
        assert evidence.opening_entry_trigger_key == graph.causal_origin.opening_entry_trigger_key
        assert evidence.intervening_trigger_key == graph.causal_origin.intervening_trigger_key
        assert (
            evidence.protective_close_reservation_id
            == graph.causal_origin.protective_close_reservation_id
        )
        assert evidence.protective_close_order_id == graph.causal_origin.protective_close_order_id

    def test_fill_ingested_same_bar_as_exit_dispatch(self, graph: SimpleNamespace, tmp_path: Path):
        """Requirement 3 (independent re-review remediation): the fresh
        partial entry's own fill must be genuinely ingested via
        `gateway.advance()` on the exact same bar that immediately
        dispatches the current EXIT `y` -- proving advance-before-dispatch
        within a single bar, never inferred from decision_time proximity
        alone. A fill's own `filled_at` is that bar's `start` (execution.py
        Finding 2); the EXIT dispatched off that same bar is evaluated at
        its `end` -- so this is proven by `filled_at == entry_decision_time`
        (that fill's own submission-bar start) exactly one nominal bar
        duration before `exit_decision_time` (that same bar's end), never
        by a later, separate bar."""
        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
        )
        assert evidence is not None
        _strategy, timeframe = _spy_strategy_and_timeframe()
        conn = open_connection(graph.db_path)
        try:
            fill_row = conn.execute(
                "SELECT filled_at FROM fills WHERE client_order_id = ?",
                (evidence.parent_client_order_id,),
            ).fetchone()
        finally:
            conn.close()
        assert datetime.fromisoformat(fill_row["filled_at"]) == evidence.entry_decision_time
        assert (
            evidence.exit_decision_time - evidence.entry_decision_time == timeframe.nominal_duration
        )

    def _candidate_row(self, db_path: Path):
        conn = open_connection(db_path)
        try:
            return conn.execute(
                "SELECT entry_reservation_id, trigger_key, strategy_id, symbol, quantity_scale, "
                "original_quantity, filled_quantity, remaining_quantity, released_quantity, "
                "claimed_client_order_id FROM entry_reservations "
                "WHERE state = 'PARTIALLY_FILLED' AND position_episode_id IS NULL"
            ).fetchone()
        finally:
            conn.close()

    def test_multiple_candidates_is_ambiguous(self, graph: SimpleNamespace):
        # A second, genuinely distinct same-series ENTER_LONG envelope
        # (no backing entry_reservations row required -- the window scan
        # authenticates envelopes directly) inside the exact causal window
        # makes `causal_origin.intervening_trigger_key` no longer the *sole*
        # occupant -- ambiguous, never authenticated.
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            envelope = conn.execute(
                "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (candidate["trigger_key"],),
            ).fetchone()
            new_trigger = "trg-second-intervening-entry"
            conn.execute(
                "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, source_signal_key, "
                "control_epoch_id, liquidation_batch_id, created_at) "
                "SELECT ?, ?, trigger_type, source_signal_key, control_epoch_id, "
                "liquidation_batch_id, created_at FROM triggers WHERE trigger_key = ?",
                (new_trigger, new_trigger, candidate["trigger_key"]),
            )
            envelope_columns = [c for c in envelope.keys() if c != "trigger_key"]
            columns_sql = ", ".join(envelope_columns)
            conn.execute(
                f"INSERT INTO trigger_signal_envelopes (trigger_key, {columns_sql}) "
                f"SELECT ?, {columns_sql} FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (new_trigger, candidate["trigger_key"]),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_episode_linkage_makes_row_ineligible_as_candidate(self, graph: SimpleNamespace):
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            episode_id = conn.execute(
                "SELECT position_episode_id FROM position_episodes LIMIT 1"
            ).fetchone()["position_episode_id"]
            with _bypass_triggers(conn, ("trg_entry_reservation_position_episode_assignment",)):
                conn.execute(
                    "UPDATE entry_reservations SET position_episode_id = ? "
                    "WHERE entry_reservation_id = ?",
                    (episode_id, candidate["entry_reservation_id"]),
                )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_zero_filled_quantity_is_not_the_shape(self, graph: SimpleNamespace):
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE entry_reservations SET filled_quantity = 0, "
                "remaining_quantity = original_quantity WHERE entry_reservation_id = ?",
                (candidate["entry_reservation_id"],),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_fully_filled_quantity_is_not_the_shape(self, graph: SimpleNamespace):
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE entry_reservations SET filled_quantity = original_quantity, "
                "remaining_quantity = 0 WHERE entry_reservation_id = ?",
                (candidate["entry_reservation_id"],),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_released_quantity_nonzero_is_fatal(self, graph: SimpleNamespace):
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE entry_reservations SET released_quantity = 1, "
                "remaining_quantity = remaining_quantity - 1 WHERE entry_reservation_id = ?",
                (candidate["entry_reservation_id"],),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_wrong_identity_between_order_and_reservation_is_fatal(self, graph: SimpleNamespace):
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            with _bypass_triggers(conn, ("trg_order_identity_fields_immutable",)):
                conn.execute(
                    "UPDATE orders SET symbol = 'QQQ' WHERE client_order_id = ?",
                    (candidate["claimed_client_order_id"],),
                )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_order_requested_quantity_disagreeing_with_reservation_is_fatal(
        self, graph: SimpleNamespace
    ):
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE orders SET quantity = quantity + 1.0 WHERE client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_reciprocal_episode_linkage_is_fatal(self, graph: SimpleNamespace):
        # Even with candidate.position_episode_id already NULL, a
        # corrupted graph could still carry a position_episodes row that
        # reciprocally names this exact reservation as its own opening
        # entry -- proving this reservation genuinely materialized a
        # position despite its own column claiming otherwise.
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            candidate_fill_id = conn.execute(
                "SELECT fill_id FROM fills WHERE client_order_id = ? LIMIT 1",
                (candidate["claimed_client_order_id"],),
            ).fetchone()["fill_id"]
            candidate_decision_time = conn.execute(
                "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (candidate["trigger_key"],),
            ).fetchone()["decision_time"]
            template = conn.execute("SELECT * FROM position_episodes LIMIT 1").fetchone()
            columns = [c for c in template.keys() if c != "position_episode_id"]
            values = dict(template)
            overrides = {
                "opening_entry_reservation_id": candidate["entry_reservation_id"],
                "opening_fill_id": candidate_fill_id,
                "strategy_id": candidate["strategy_id"],
                "symbol": candidate["symbol"],
                "opened_at": candidate_decision_time,
            }
            conn.execute(
                f"INSERT INTO position_episodes (position_episode_id, {', '.join(columns)}) "
                f"VALUES (?, {', '.join('?' for _ in columns)})",
                (
                    "pe-reciprocal-marker",
                    *(overrides.get(c, values.get(c)) for c in columns),
                ),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_protective_order_requested_quantity_disagreeing_with_reservation_is_fatal(
        self, graph: SimpleNamespace
    ):
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE orders SET quantity = quantity + 1.0 WHERE client_order_id = ?",
                (graph.causal_origin.protective_close_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_protective_order_canonical_identity_wrong_scheme_is_fatal(
        self, graph: SimpleNamespace
    ):
        """Requirement 2 (independent re-review remediation): the
        protective order's own `canonical_identity` must be reconstructed
        from its authoritative source -- the opening ENTER's own claimed
        parent order id, `f"{parent}|stop_child"` (the identical OTO stop-
        child scheme `AdmissionStore`/`broker_position_stop_provenance_
        adapter` themselves use) -- never merely accepted as "any nonblank
        string"."""
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE orders SET canonical_identity = 'not-the-real-stop-child-scheme' "
                "WHERE client_order_id = ?",
                (graph.causal_origin.protective_close_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_protective_fill_wrong_side_is_fatal(self, graph: SimpleNamespace):
        """Requirement 2 (independent re-review remediation): every real
        `fills` row belonging to the protective order must itself be
        enumerated and independently authenticated (SELL side, symbol) --
        never inferred solely from the `orders` row's own aggregate
        `quantity`/`filled_quantity` columns."""
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE fills SET side = 'buy' WHERE client_order_id = ?",
                (graph.causal_origin.protective_close_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_protective_fill_quantity_disagrees_with_order_column_is_fatal(
        self, graph: SimpleNamespace
    ):
        """Requirement 2 (independent re-review remediation, "no at-least-
        one shortcut"): the protective order's own real `fills` rows must
        sum, at exact scale, to the same granted/filled quantity the
        `orders`/`close_reservations` columns themselves claim -- a
        divergence between the real fill ledger and those aggregate
        columns (which the prior at-least-one-batch-exists check could
        never detect, since it never read `fills` at all) is fatal."""
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE fills SET quantity = quantity + 1.0 WHERE client_order_id = ?",
                (graph.causal_origin.protective_close_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_oto_child_canonical_identity_mismatch_is_fatal(self, graph: SimpleNamespace):
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            expected_child_spec_id = conn.execute(
                "SELECT expected_child_spec_id FROM oto_expected_children "
                "WHERE parent_client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            ).fetchone()["expected_child_spec_id"]
            child_client_order_id = conn.execute(
                "SELECT child_client_order_id FROM oto_children WHERE expected_child_spec_id = ?",
                (expected_child_spec_id,),
            ).fetchone()["child_client_order_id"]
            conn.execute(
                "UPDATE orders SET canonical_identity = 'corrupted-identity' "
                "WHERE client_order_id = ?",
                (child_client_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_oto_child_noncanonical_broker_order_id_is_fatal(self, graph: SimpleNamespace):
        """Independent-review remediation (Finding 4, fifth pass): a
        genuinely T2b-resolved (`oto_children` row exists) held OTO child
        must carry a real, canonical broker-assigned identity -- a blank
        `broker_order_id` on an otherwise-valid held child must fail
        closed, mirroring the identical canonical-identity-shape authority
        `_verify_protective_fill_closure_graph_authority`'s own target_row
        check already requires."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            expected_child_spec_id = conn.execute(
                "SELECT expected_child_spec_id FROM oto_expected_children "
                "WHERE parent_client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            ).fetchone()["expected_child_spec_id"]
            child_client_order_id = conn.execute(
                "SELECT child_client_order_id FROM oto_children WHERE expected_child_spec_id = ?",
                (expected_child_spec_id,),
            ).fetchone()["child_client_order_id"]
            conn.execute(
                "UPDATE orders SET broker_order_id = '' WHERE client_order_id = ?",
                (child_client_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_oto_child_nonnull_filled_avg_price_despite_zero_fill_is_fatal(
        self, graph: SimpleNamespace
    ):
        """Independent-review remediation (Finding 4, fifth pass): a
        genuinely `held`, zero-fill OTO child must also carry a genuinely
        null `filled_avg_price` -- a corrupted/forged row carrying a bogus
        non-null `filled_avg_price` despite `filled_quantity == 0` and no
        real `fills` row must fail closed."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            expected_child_spec_id = conn.execute(
                "SELECT expected_child_spec_id FROM oto_expected_children "
                "WHERE parent_client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            ).fetchone()["expected_child_spec_id"]
            child_client_order_id = conn.execute(
                "SELECT child_client_order_id FROM oto_children WHERE expected_child_spec_id = ?",
                (expected_child_spec_id,),
            ).fetchone()["child_client_order_id"]
            conn.execute(
                "UPDATE orders SET filled_avg_price = 20.0 WHERE client_order_id = ?",
                (child_client_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_fill_sum_inexactness_is_fatal(self, graph: SimpleNamespace):
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE fills SET quantity = quantity + 0.00000001 WHERE client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_coordinated_protective_leg_time_in_force_forgery_is_fatal(
        self, graph: SimpleNamespace
    ):
        """Independent-review remediation (Finding 4): a coordinated,
        internally self-consistent companion forgery -- `oto_expected_
        children.time_in_force` and the real held OTO child order's own
        `orders.time_in_force`, tampered together so every row still
        agrees with every other row -- must still fail closed once the
        protective leg's own expected TIF is checked against the real
        config-resolved value (`_resolve_time_in_force`), not merely
        against each other. Before `_verify_fresh_partial_entry_
        protective_authority` existed, `_authenticate_one_capital_safety_
        candidate` only ever compared the child order's own `time_in_
        force` against `oto_expected_children`'s own stored value -- never
        against the real config -- so this exact coordinated pair would
        have silently passed."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            expected_child_spec_id = conn.execute(
                "SELECT expected_child_spec_id FROM oto_expected_children "
                "WHERE parent_client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            ).fetchone()["expected_child_spec_id"]
            child_client_order_id = conn.execute(
                "SELECT child_client_order_id FROM oto_children WHERE expected_child_spec_id = ?",
                (expected_child_spec_id,),
            ).fetchone()["child_client_order_id"]
            # SPY's own real committed config resolves to "day" -- both
            # rows are moved together to "gtc", so they still agree with
            # each other exactly, never merely with a single corrupted row.
            conn.execute(
                "UPDATE oto_expected_children SET time_in_force = 'gtc' "
                "WHERE expected_child_spec_id = ?",
                (expected_child_spec_id,),
            )
            conn.execute(
                "UPDATE orders SET time_in_force = 'gtc' WHERE client_order_id = ?",
                (child_client_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_downstream_close_reservation_is_fatal(self, graph: SimpleNamespace):
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            template = conn.execute("SELECT * FROM close_reservations LIMIT 1").fetchone()
            columns = [c for c in template.keys() if c != "close_reservation_id"]
            values = dict(template)
            # Null out the template's own claim/identity fields -- a
            # cloned RESERVED row (never a second claim of the same
            # already-claimed order) is the sanctioned "downstream close
            # already exists" shape, and avoids colliding with the
            # template's own UNIQUE claimed_client_order_id.
            unclaimed_overrides = {
                "parent_entry_reservation_id": candidate["entry_reservation_id"],
                "state": "RESERVED",
                "claimed_client_order_id": None,
                "claimed_at": None,
                "safety_authorization_id": None,
                "consumption_evidence_id": None,
                "permanently_quarantined_at": None,
                "permanent_quarantine_target_id": None,
                "validation_revision": 0,
                "expected_client_order_id": None,
                "client_order_id_scheme": None,
                "client_order_id_scheme_version": None,
                "identity_source_type": None,
                "identity_source_id": None,
            }
            with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
                conn.execute(
                    f"INSERT INTO close_reservations (close_reservation_id, {', '.join(columns)}) "
                    f"VALUES (?, {', '.join('?' for _ in columns)})",
                    (
                        "cr-mutation-marker",
                        *(unclaimed_overrides.get(c, values.get(c)) for c in columns),
                    ),
                )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_second_intervening_window_occupant_via_corrupted_identity_is_fatal(
        self, graph: SimpleNamespace
    ):
        # Distinct from test_multiple_candidates_is_ambiguous above: this
        # perturbs the *real* candidate's own core identity fields at rest
        # (immutable via the ordinary write path) rather than adding a
        # second envelope -- proving the window re-authentication is keyed
        # to `causal_origin.intervening_trigger_key`'s own envelope, not
        # merely "some" entry_reservations row that happens to exist.
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            with _bypass_triggers(conn, ("trg_entry_reservation_core_identity_immutable",)):
                conn.execute(
                    "UPDATE entry_reservations SET strategy_id = 'other_strategy' "
                    "WHERE entry_reservation_id = ?",
                    (candidate["entry_reservation_id"],),
                )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_wrong_exit_trigger_key_in_origin_is_fatal(self, graph: SimpleNamespace):
        bogus_origin = graph.causal_origin.model_copy(
            update={"exit_trigger_key": "trg-does-not-exist-in-ledger"}
        )
        assert _authenticate_capital_safety_ineligibility(graph.db_path, bogus_origin) is None

    def test_wrong_position_episode_id_in_origin_is_fatal(self, graph: SimpleNamespace):
        bogus_origin = graph.causal_origin.model_copy(
            update={"position_episode_id": "pe-does-not-exist-in-ledger"}
        )
        assert _authenticate_capital_safety_ineligibility(graph.db_path, bogus_origin) is None

    def test_wrong_protective_close_reservation_id_in_origin_is_fatal(self, graph: SimpleNamespace):
        bogus_origin = graph.causal_origin.model_copy(
            update={"protective_close_reservation_id": "cr-does-not-exist-in-ledger"}
        )
        assert _authenticate_capital_safety_ineligibility(graph.db_path, bogus_origin) is None

    def test_wrong_opening_entry_trigger_key_in_origin_is_fatal(self, graph: SimpleNamespace):
        bogus_origin = graph.causal_origin.model_copy(
            update={"opening_entry_trigger_key": "trg-does-not-exist-in-ledger"}
        )
        assert _authenticate_capital_safety_ineligibility(graph.db_path, bogus_origin) is None

    def test_wrong_intervening_trigger_key_in_origin_is_fatal(self, graph: SimpleNamespace):
        bogus_origin = graph.causal_origin.model_copy(
            update={"intervening_trigger_key": "trg-does-not-exist-in-ledger"}
        )
        assert _authenticate_capital_safety_ineligibility(graph.db_path, bogus_origin) is None

    def test_oto_child_missing_is_fatal(self, graph: SimpleNamespace):
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            expected_child_spec_id = conn.execute(
                "SELECT expected_child_spec_id FROM oto_expected_children "
                "WHERE parent_client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            ).fetchone()["expected_child_spec_id"]
            conn.execute(
                "DELETE FROM oto_children WHERE expected_child_spec_id = ?",
                (expected_child_spec_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_current_exit_has_existing_downstream_sell_order_is_fatal(self, graph: SimpleNamespace):
        conn = open_connection(graph.db_path)
        try:
            order_row = conn.execute("SELECT * FROM orders WHERE side = 'sell' LIMIT 1").fetchone()
            columns = [c for c in order_row.keys() if c != "client_order_id"]
            values = dict(order_row)
            envelope = conn.execute(
                "SELECT strategy_id, symbol, decision_time FROM trigger_signal_envelopes "
                "WHERE trigger_key = ?",
                (graph.causal_origin.exit_trigger_key,),
            ).fetchone()
            exit_sell_identity = build_canonical_identity(
                envelope["strategy_id"],
                envelope["symbol"],
                OrderSide.SELL,
                datetime.fromisoformat(envelope["decision_time"]),
            )
            conn.execute(
                f"INSERT INTO orders (client_order_id, {', '.join(columns)}) "
                f"VALUES (?, {', '.join('?' for _ in columns)})",
                (
                    "tb-stray-exit-sell",
                    *(
                        exit_sell_identity if c == "canonical_identity" else values[c]
                        for c in columns
                    ),
                ),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_current_exit_has_deterministic_client_order_id_order_is_fatal(
        self, graph: SimpleNamespace, tmp_path: Path
    ):
        """Finding 1: the current EXIT's own zero-downstream-authority
        proof must cover the deterministic `client_order_id` order space
        -- a distinct identity scheme from `canonical_identity` -- never
        only the narrower close-reservation/canonical-identity subset the
        prior gate checked."""
        conn = open_connection(graph.db_path)
        try:
            envelope = conn.execute(
                "SELECT strategy_id, symbol, decision_time FROM trigger_signal_envelopes "
                "WHERE trigger_key = ?",
                (graph.causal_origin.exit_trigger_key,),
            ).fetchone()
            exit_client_order_id = generate_client_order_id(
                envelope["strategy_id"],
                envelope["symbol"],
                OrderSide.SELL,
                datetime.fromisoformat(envelope["decision_time"]),
            )
            conn.execute(
                "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, "
                "symbol, side, quantity, order_type, time_in_force, status, "
                "filled_quantity, created_at) "
                "VALUES (?, ?, ?, ?, 'sell', 1.0, 'market', 'day', 'submitted', 0, ?)",
                (
                    exit_client_order_id,
                    f"hostile-unrelated-identity-{exit_client_order_id}",
                    envelope["strategy_id"],
                    envelope["symbol"],
                    datetime.now(UTC).isoformat(),
                ),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
            )
            is None
        )

    def test_current_exit_has_only_risk_decision_is_fatal(
        self, graph: SimpleNamespace, tmp_path: Path
    ):
        """Finding 1: a bare `risk_decisions` row at the current EXIT's own
        trigger_key -- never a close_reservations row or a stray order --
        is already sufficient to reject it; the prior narrow gate never
        checked `risk_decisions` at all."""
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "INSERT INTO risk_decisions (trigger_key, state, latest_evaluation_id, "
                "updated_at) VALUES (?, 'FINAL_POLICY_REJECTED', 'eval-hostile-exit', ?)",
                (graph.causal_origin.exit_trigger_key, datetime.now(UTC).isoformat()),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
            )
            is None
        )

    def test_strictly_before_closure_exit_is_fatal(self, graph: SimpleNamespace):
        """Boundary case (independent re-review remediation, requirement 1):
        a same-series EXIT_LONG occupant dispatched strictly *before* the
        candidate closure's own `closure_event_at` -- never `<=` -- can
        never be excused as a historical/equality-time closure-causing
        candidate. This whole call must fail closed regardless of P1/P3
        authority-free status."""
        strategy_id, symbol = _STRATEGY_NAME, _SYMBOL
        _strategy, timeframe = _spy_strategy_and_timeframe()
        # Strictly between the opening ENTER's own decision_time (window
        # start) and closure_event_at -- one nominal bar duration before
        # the closure itself, exactly like the real fill1_end instant in
        # `_ScriptedEngineRun`'s own cycle 1.
        strictly_before_decision_time = graph.causal_origin.closure_event_at - (
            timeframe.nominal_duration
        )
        conn = open_connection(graph.db_path)
        try:
            _insert_synthetic_exit_envelope(
                conn,
                template_trigger_key=graph.causal_origin.exit_trigger_key,
                new_decision_time=strictly_before_decision_time,
                strategy_id=strategy_id,
                symbol=symbol,
                timeframe=timeframe,
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_protective_fill_predating_opening_entry_is_fatal(self, graph: SimpleNamespace):
        """Fill chronology (independent re-review remediation, requirement
        4): the stale protective closing fill can never predate the
        opening ENTER it protects -- a fill backdated before that ENTER's
        own decision_time must fail closed, never accepted merely because
        it is bounded above by `closed_at`."""
        conn = open_connection(graph.db_path)
        try:
            opening_decision_time = conn.execute(
                "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (graph.causal_origin.opening_entry_trigger_key,),
            ).fetchone()["decision_time"]
            backdated = datetime.fromisoformat(opening_decision_time) - timedelta(hours=1)
            conn.execute(
                "UPDATE fills SET filled_at = ? WHERE client_order_id = ?",
                (backdated.isoformat(), graph.causal_origin.protective_close_order_id),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_fresh_partial_fill_predating_its_own_entry_is_fatal(self, graph: SimpleNamespace):
        """Fill chronology (independent re-review remediation, requirement
        4): the fresh partial opening fill can never predate its own
        ENTER's decision_time -- a fill backdated before it must fail
        closed, never accepted merely because it is bounded above by the
        current EXIT's own decision_time."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            entry_decision_time = conn.execute(
                "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (candidate["trigger_key"],),
            ).fetchone()["decision_time"]
            backdated = datetime.fromisoformat(entry_decision_time) - timedelta(hours=1)
            conn.execute(
                "UPDATE fills SET filled_at = ? WHERE client_order_id = ?",
                (backdated.isoformat(), candidate["claimed_client_order_id"]),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_fresh_partial_fill_predating_its_own_order_submission_is_fatal(
        self, graph: SimpleNamespace
    ):
        """Independent-review remediation (Finding 2):
        `_authenticate_opening_entry_order` must authenticate
        `order.submitted_at <= fill.filled_at`, never merely
        `entry_decision_time <= filled_at <= fill_upper_bound` alone -- a
        fill genuinely bounded by both decision times but backdated before
        the order it supposedly belongs to was ever submitted must still
        fail closed."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            fill_row = conn.execute(
                "SELECT filled_at FROM fills WHERE client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            ).fetchone()
            after_fill = datetime.fromisoformat(fill_row["filled_at"]) + timedelta(minutes=1)
            conn.execute(
                "UPDATE orders SET submitted_at = ? WHERE client_order_id = ?",
                (after_fill.isoformat(), candidate["claimed_client_order_id"]),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_fresh_partial_fill_not_newly_applied_is_fatal(self, graph: SimpleNamespace):
        """Execution-batch authority (independent re-review remediation,
        requirement 3): a fill present in some batch's own
        `accepted_fill_ids` but absent from that same batch's own
        `newly_applied_fill_ids` is never sufficient proof of first
        ingestion -- removing it from `newly_applied_fill_ids_json` alone
        (leaving `accepted_fill_ids_json` untouched) must fail closed."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            fill_id = conn.execute(
                "SELECT fill_id FROM fills WHERE client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            ).fetchone()["fill_id"]
            batch = conn.execute(
                "SELECT batch_id, newly_applied_fill_ids_json FROM execution_batches eb WHERE "
                "EXISTS (SELECT 1 FROM json_each(eb.newly_applied_fill_ids_json) je "
                "WHERE je.value = ?)",
                (fill_id,),
            ).fetchone()
            remaining = [
                value
                for value in json.loads(batch["newly_applied_fill_ids_json"])
                if value != fill_id
            ]
            with _bypass_triggers(conn, ("trg_execution_batches_immutable_update",)):
                conn.execute(
                    "UPDATE execution_batches SET newly_applied_fill_ids_json = ? "
                    "WHERE batch_id = ?",
                    (json.dumps(remaining, separators=(",", ":")), batch["batch_id"]),
                )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_fresh_partial_fill_batch_canonical_content_tampered_is_fatal(
        self, graph: SimpleNamespace
    ):
        """Canonical batch JSON (independent re-review remediation,
        requirement 3): an `execution_batches` row whose own
        `accepted_order_ids_json` was tampered at rest (never reproducing
        `content_hash`/`batch_id`) must fail closed, never trusted merely
        because it still names the right order/fill ids."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            fill_id = conn.execute(
                "SELECT fill_id FROM fills WHERE client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            ).fetchone()["fill_id"]
            batch = conn.execute(
                "SELECT batch_id, accepted_order_ids_json FROM execution_batches eb WHERE "
                "EXISTS (SELECT 1 FROM json_each(eb.newly_applied_fill_ids_json) je "
                "WHERE je.value = ?)",
                (fill_id,),
            ).fetchone()
            tampered = sorted(
                {*json.loads(batch["accepted_order_ids_json"]), "tb-injected-order-id"}
            )
            with _bypass_triggers(conn, ("trg_execution_batches_immutable_update",)):
                conn.execute(
                    "UPDATE execution_batches SET accepted_order_ids_json = ? WHERE batch_id = ?",
                    (json.dumps(tampered, separators=(",", ":")), batch["batch_id"]),
                )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_fresh_partial_entry_order_type_tampering_is_fatal(self, graph: SimpleNamespace):
        """Fresh partial-entry opening-order authentication symmetry
        (requirement 1): the same config-authoritative `order_type` bound
        `_authenticate_opening_entry_order` requires for a fully-`FILLED`
        opening ENTER applies identically to a genuinely `PARTIALLY_FILLED`
        one -- never merely "any nonblank order_type" because the fill is
        incomplete."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE orders SET order_type = 'market' WHERE client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_fresh_partial_entry_time_in_force_tampering_is_fatal(self, graph: SimpleNamespace):
        """Fresh partial-entry opening-order authentication symmetry
        (requirement 1): `time_in_force` must equal `resolve_entry_
        execution_terms`'s own config-resolved value, exactly like the
        fully-`FILLED` shape."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE orders SET time_in_force = "
                "CASE time_in_force WHEN 'day' THEN 'gtc' ELSE 'day' END "
                "WHERE client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_fresh_partial_entry_broker_identity_missing_is_fatal(self, graph: SimpleNamespace):
        """Fresh partial-entry opening-order authentication symmetry
        (requirement 1): the opening BUY order's own broker identity must
        be a real, canonical value -- never blank/absent, even though the
        order has only partially filled."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE orders SET broker_order_id = '' WHERE client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_fresh_partial_entry_limit_price_tampering_is_fatal(self, graph: SimpleNamespace):
        """Fresh partial-entry opening-order authentication symmetry
        (requirement 1): the order's own `limit_price` must exactly equal
        the reservation's own `max_limit_price`, never trusted merely
        because the order's own quantity/status already check out."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE orders SET limit_price = limit_price + 1.0 WHERE client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_fresh_partial_entry_fill_price_tampering_is_fatal(self, graph: SimpleNamespace):
        """Fresh partial-entry opening-order authentication symmetry
        (requirement 1): every real opening fill's own price must
        weighted-average-agree, at exact scaled integer arithmetic, with
        the order's own persisted `filled_avg_price` -- never merely a
        quantity sum coincidentally matching while price silently
        disagrees, even on a genuinely partial fill."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE fills SET price = price + 1.0 WHERE client_order_id = ?",
                (candidate["claimed_client_order_id"],),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_fresh_partial_entry_reservation_provenance_tampering_is_fatal(
        self, graph: SimpleNamespace
    ):
        """Fresh partial-entry opening-order authentication symmetry
        (requirement 1): the reservation's own claimed `identity_source_id`
        must agree exactly with its own claiming trigger_key -- never
        trusted merely because it is still a well-formed
        `strategy_signal_v1`/`trigger_signal_envelope` identity."""
        candidate = self._candidate_row(graph.db_path)
        conn = open_connection(graph.db_path)
        try:
            with _bypass_triggers(
                conn, ("trg_entry_reservation_expected_client_order_id_assignment",)
            ):
                conn.execute(
                    "UPDATE entry_reservations SET identity_source_id = 'trg-not-the-real-trigger' "
                    "WHERE entry_reservation_id = ?",
                    (candidate["entry_reservation_id"],),
                )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )


def _seed_full_graph_with_historical_exit(tmp_path: Path) -> SimpleNamespace:
    """Organically reproduces the same *structural* shape as the real
    multi-year BTC graph (`reports/phase9/task8_v9_btc_partial_fill_graph.
    json`), driven through the SPY equity strategy/gateway composition
    (never BTC/USD's own real identity): old protective
    closure; a historical/equality-time EXIT `x` (`decision_time ==
    closure_event_at`, resolved cleanly as ALREADY_RESOLVED by real
    production code, never raising); a fresh admitted partial-fill, no-
    episode ENTER; then the current EXIT `y`, which raises the intervening
    subtype -- citing `x`, never the fresh partial ENTER, as `causal_origin.
    intervening_trigger_key` (independently confirmed against the real
    ledger below). Returns the preserved `db_path`, the real `causal_origin`,
    and `x`'s own trigger_key."""
    captured: dict[str, object] = {}
    real_authenticate = _authenticate_capital_safety_ineligibility

    def _capturing_authenticate(
        db_path: Path, causal_origin: InterveningStrategySignalCausalOrigin, **kwargs
    ):
        captured["db_path"] = db_path
        captured["causal_origin"] = causal_origin
        preserved = tmp_path / "preserved.sqlite3"
        import shutil

        shutil.copy(db_path, preserved)
        for suffix in ("-wal", "-shm"):
            candidate = Path(str(db_path) + suffix)
            if candidate.exists():
                shutil.copy(candidate, str(preserved) + suffix)
        captured["preserved"] = preserved
        return real_authenticate(db_path, causal_origin, **kwargs)

    scripted_run = _ScriptedEngineRun(with_historical_exit=True)
    with patch(
        "tradebot.backtest.runner._authenticate_capital_safety_ineligibility",
        _capturing_authenticate,
    ):
        with pytest.raises(RunBacktestCapitalSafetyIneligibleError):
            _run_backtest_with_scripted_engine(tmp_path, scripted_run=scripted_run)
    assert scripted_run.historical_exit_trigger_key is not None
    causal_origin = captured["causal_origin"]
    # Decisive confirmation (never assumed): the real raise cited x, not
    # the eventual fresh partial ENTER.
    assert causal_origin.intervening_trigger_key == scripted_run.historical_exit_trigger_key
    return SimpleNamespace(
        db_path=captured["preserved"],
        causal_origin=causal_origin,
        historical_exit_trigger_key=scripted_run.historical_exit_trigger_key,
    )


class TestExactRealWindowWithHistoricalExit:
    """Requirement 2 (independent re-review remediation): the exact real-
    window shape -- old protective closure, historical/equality-time EXIT
    `x`, fresh admitted partial ENTER, then EXIT `y` -- must classify
    successfully only after independently validating both `x` and the
    fresh ENTER, never by assuming the window holds a single occupant.
    Every mutation below perturbs one already-real identity/authority fact
    at a time, proving the classifier fails closed (`None`, never a
    fabricated positive) for each."""

    @pytest.fixture()
    def graph(self, tmp_path: Path) -> SimpleNamespace:
        return _seed_full_graph_with_historical_exit(tmp_path)

    def test_golden_path_proves_evidence_with_x_as_intervening_occupant(
        self, graph: SimpleNamespace, tmp_path: Path
    ):
        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
        )
        assert evidence is not None
        assert evidence.intervening_trigger_key == graph.historical_exit_trigger_key
        # The fresh partial ENTER's own trigger_key -- independently
        # located by the window scan, never assumed to equal x's own key.
        assert evidence.entry_trigger_key != graph.historical_exit_trigger_key
        assert evidence.filled_quantity > 0
        assert evidence.remaining_quantity > 0

    def test_equality_time_exit_with_no_authority_is_accepted(
        self, graph: SimpleNamespace, tmp_path: Path
    ):
        """Boundary case (independent re-review remediation, requirement 1):
        `decision_time == closure_event_at` with no `close_reservations`
        row at x's own trigger_key (P1) and no already-existing canonical
        SELL order at x's own deterministic identity (P3) is exactly the
        one narrow equality shape this boundary explains -- it is
        permitted, unmodified from the organic golden-path graph."""
        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
        )
        assert evidence is not None
        assert evidence.intervening_trigger_key == graph.historical_exit_trigger_key

    def test_equality_time_exit_stale_policy_schema_is_fatal(
        self, graph: SimpleNamespace, tmp_path: Path
    ):
        """Finding 6: the unpaired/equality-time historical closure-causing
        EXIT `x` must itself carry the exact current authoritative
        canonical-policy hash -- a stale-schema reconstruction of the
        identical `RiskConfig` is never accepted, even though `x` is
        otherwise authority-free (P1/P3)."""
        conn = open_connection(graph.db_path)
        try:
            _downgrade_trigger_policy_to_stale_schema_v1(
                conn,
                graph.historical_exit_trigger_key,
                runtime_config_dir=tmp_path / "runtime",
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
            )
            is None
        )

    def test_equality_time_exit_with_sell_order_is_rejected(self, graph: SimpleNamespace):
        """Boundary case (independent re-review remediation, requirement 1):
        an equality-time EXIT (`decision_time == closure_event_at`) with an
        already-existing order at its own deterministic canonical SELL
        identity (P3 present) must never be excused as the historical/
        equality-time closure-causing candidate -- this whole call fails
        closed."""
        conn = open_connection(graph.db_path)
        try:
            order_row = conn.execute("SELECT * FROM orders WHERE side = 'sell' LIMIT 1").fetchone()
            columns = [c for c in order_row.keys() if c != "client_order_id"]
            values = dict(order_row)
            x_envelope = conn.execute(
                "SELECT strategy_id, symbol, decision_time FROM trigger_signal_envelopes "
                "WHERE trigger_key = ?",
                (graph.historical_exit_trigger_key,),
            ).fetchone()
            x_sell_identity = build_canonical_identity(
                x_envelope["strategy_id"],
                x_envelope["symbol"],
                OrderSide.SELL,
                datetime.fromisoformat(x_envelope["decision_time"]),
            )
            conn.execute(
                f"INSERT INTO orders (client_order_id, {', '.join(columns)}) "
                f"VALUES (?, {', '.join('?' for _ in columns)})",
                (
                    "tb-stray-x-sell",
                    *(x_sell_identity if c == "canonical_identity" else values[c] for c in columns),
                ),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_deleting_x_envelope_leaves_an_unreconstructable_orphan_and_fails(
        self, graph: SimpleNamespace
    ):
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "DELETE FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (graph.historical_exit_trigger_key,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_second_closure_causing_exit_is_ambiguous(self, graph: SimpleNamespace):
        # A second, genuinely distinct same-series EXIT_LONG envelope at
        # x's own historical/equality-time decision -- the window now
        # holds two closure-causing candidates, which must never be
        # silently resolved by picking one.
        conn = open_connection(graph.db_path)
        try:
            envelope = conn.execute(
                "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (graph.historical_exit_trigger_key,),
            ).fetchone()
            new_trigger = "trg-second-closure-causing-exit"
            conn.execute(
                "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, source_signal_key, "
                "control_epoch_id, liquidation_batch_id, created_at) "
                "SELECT ?, ?, trigger_type, source_signal_key, control_epoch_id, "
                "liquidation_batch_id, created_at FROM triggers WHERE trigger_key = ?",
                (new_trigger, new_trigger, graph.historical_exit_trigger_key),
            )
            envelope_columns = [c for c in envelope.keys() if c != "trigger_key"]
            columns_sql = ", ".join(envelope_columns)
            conn.execute(
                f"INSERT INTO trigger_signal_envelopes (trigger_key, {columns_sql}) "
                f"SELECT ?, {columns_sql} FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (new_trigger, graph.historical_exit_trigger_key),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_equality_time_exit_with_close_reservation_is_rejected(self, graph: SimpleNamespace):
        # Boundary case (independent re-review remediation, requirement 1,
        # reversed from the prior expectation): an equality-time EXIT
        # (decision_time == closure_event_at) with an already-existing
        # close_reservations row at its own trigger_key (P1 present) must
        # never be excused as the historical/equality-time closure-causing
        # candidate -- this whole call fails closed, never "permitted
        # regardless of P1/P3".
        conn = open_connection(graph.db_path)
        try:
            template = conn.execute("SELECT * FROM close_reservations LIMIT 1").fetchone()
            columns = [c for c in template.keys() if c != "close_reservation_id"]
            values = dict(template)
            unclaimed_overrides = {
                "trigger_key": graph.historical_exit_trigger_key,
                "state": "RESERVED",
                "claimed_client_order_id": None,
                "claimed_at": None,
                "safety_authorization_id": None,
                "consumption_evidence_id": None,
                "permanently_quarantined_at": None,
                "permanent_quarantine_target_id": None,
                "validation_revision": 0,
                "expected_client_order_id": None,
                "client_order_id_scheme": None,
                "client_order_id_scheme_version": None,
                "identity_source_type": None,
                "identity_source_id": None,
            }
            with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
                conn.execute(
                    f"INSERT INTO close_reservations (close_reservation_id, {', '.join(columns)}) "
                    f"VALUES (?, {', '.join('?' for _ in columns)})",
                    (
                        "cr-historical-exit-marker",
                        *(unclaimed_overrides.get(c, values.get(c)) for c in columns),
                    ),
                )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_equality_time_exit_with_risk_decision_only_is_rejected(self, graph: SimpleNamespace):
        """P1 remediation (exhaustive schema review, finding 1): the prior
        narrow authority-free shape checked only `close_reservations`/a
        stray canonical-SELL order (P1/P3) -- a bare `risk_decisions` row
        at x's own trigger_key, which every real risk evaluation always
        leaves behind even for a rejected/ignored signal, was previously
        invisible to this exact equality-time gate. `_intervening_exit_is_
        authority_free` now consults the full `ZeroDownstreamAuthorityIndex`
        -- this must fail closed identically to the close_reservations/
        stray-order cases."""
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "INSERT INTO risk_decisions (trigger_key, state, latest_evaluation_id, "
                "updated_at) VALUES (?, 'FINAL_POLICY_REJECTED', 'eval-hostile-x', ?)",
                (graph.historical_exit_trigger_key, datetime.now(UTC).isoformat()),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_equality_time_exit_with_execution_plan_only_is_rejected(self, graph: SimpleNamespace):
        """P1 remediation (exhaustive schema review, finding 1): a bare
        `execution_plans` row -- directly `trigger_key`-keyed, but never
        `close_reservations`/an `orders` row -- at x's own trigger_key was
        also previously invisible to the narrow P1/P3 shape. Any downstream
        authority at all, not merely the original two tables, must reject
        the equality-time excusal."""
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "INSERT INTO execution_plans (plan_id, trigger_key, created_at, state) "
                "VALUES (?, ?, ?, 'ACTIVE')",
                (
                    "plan-hostile-x",
                    graph.historical_exit_trigger_key,
                    datetime.now(UTC).isoformat(),
                ),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_wrong_intervening_trigger_key_naming_neither_occupant_is_fatal(
        self, graph: SimpleNamespace
    ):
        bogus_origin = graph.causal_origin.model_copy(
            update={"intervening_trigger_key": "trg-names-no-real-occupant"}
        )
        assert _authenticate_capital_safety_ineligibility(graph.db_path, bogus_origin) is None


def _seed_full_graph_with_resolved_round_trips(
    tmp_path: Path, *, with_historical_exit: bool, resolved_round_trips: int
) -> SimpleNamespace:
    """Organically reproduces the same *structural* shape as the real
    multi-year BTC graph (`reports/phase9/task8_v9_btc_partial_fill_graph.
    json`), driven through the SPY equity strategy/gateway composition
    (never BTC/USD's own real identity -- see
    `TestOrdinaryResolvedRoundTripBtcCoverage` for that coverage): a real
    causal window between the stale protective closure and the current
    EXIT that also holds one or more entirely unrelated, already fully-
    resolved ENTER/EXIT round trips -- each a genuine `HANDOFF_CONFIRMED`
    technical exit, never a hand-inserted row. Returns the preserved
    `db_path`, the real `causal_origin`, and every resolved round trip's
    own `(enter_trigger_key, exit_trigger_key)` pair."""
    captured: dict[str, object] = {}
    real_authenticate = _authenticate_capital_safety_ineligibility

    def _capturing_authenticate(
        db_path: Path, causal_origin: InterveningStrategySignalCausalOrigin, **kwargs
    ):
        captured["db_path"] = db_path
        captured["causal_origin"] = causal_origin
        preserved = tmp_path / "preserved.sqlite3"
        import shutil

        shutil.copy(db_path, preserved)
        for suffix in ("-wal", "-shm"):
            candidate = Path(str(db_path) + suffix)
            if candidate.exists():
                shutil.copy(candidate, str(preserved) + suffix)
        captured["preserved"] = preserved
        return real_authenticate(db_path, causal_origin, **kwargs)

    scripted_run = _ScriptedEngineRun(
        with_historical_exit=with_historical_exit, resolved_round_trips=resolved_round_trips
    )
    with patch(
        "tradebot.backtest.runner._authenticate_capital_safety_ineligibility",
        _capturing_authenticate,
    ):
        with pytest.raises(RunBacktestCapitalSafetyIneligibleError):
            _run_backtest_with_scripted_engine(tmp_path, scripted_run=scripted_run)
    assert len(scripted_run.resolved_round_trip_trigger_keys) == resolved_round_trips
    return SimpleNamespace(
        db_path=captured["preserved"],
        causal_origin=captured["causal_origin"],
        historical_exit_trigger_key=scripted_run.historical_exit_trigger_key,
        resolved_round_trip_trigger_keys=scripted_run.resolved_round_trip_trigger_keys,
    )


class TestUnrelatedClosedRoundTripsAreIgnored:
    """Requirement (Phase 9 runner classifier remediation): a real,
    already-CLOSED, entirely unrelated round trip occupying the causal
    window must never be counted as the fresh partial ENTER nor rejected
    as unexplained EXIT interference -- the exact fresh partial-entry/
    current-EXIT shape must still authenticate cleanly around it."""

    def test_single_resolved_round_trip_is_ignored(self, tmp_path: Path):
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
        )
        assert evidence is not None
        rt_enter, rt_exit = graph.resolved_round_trip_trigger_keys[0]
        # The fresh partial ENTER is never confused with either occupant of
        # the resolved round trip -- but production's own real classifier
        # (never modified) hard-fails on the *first* occupant it walks past
        # `closure_event_at`, which is genuinely the resolved round trip's
        # own ENTER here (it predates the fresh partial entry); citing it is
        # exactly the shape this module proves is harmless, never something
        # this test should demand is avoided.
        assert evidence.entry_trigger_key not in (rt_enter, rt_exit)
        assert evidence.intervening_trigger_key == rt_enter

    def test_multiple_resolved_round_trips_are_all_ignored(self, tmp_path: Path):
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=3
        )
        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
        )
        assert evidence is not None
        resolved_keys = {key for pair in graph.resolved_round_trip_trigger_keys for key in pair}
        assert evidence.entry_trigger_key not in resolved_keys
        # Production's real classifier hard-fails on the earliest resolved
        # round trip's own ENTER (see the single-round-trip test above) --
        # every one of the (still entirely unrelated) later round trips must
        # also authenticate cleanly around it, never independently reject.
        assert evidence.intervening_trigger_key in resolved_keys

    def test_resolved_round_trips_coexist_with_historical_equality_exit(self, tmp_path: Path):
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=2
        )
        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
        )
        assert evidence is not None
        assert evidence.intervening_trigger_key == graph.historical_exit_trigger_key
        resolved_keys = {key for pair in graph.resolved_round_trip_trigger_keys for key in pair}
        assert evidence.entry_trigger_key not in resolved_keys

    def test_second_partially_filled_entry_with_resolved_round_trip_remains_ambiguous(
        self, tmp_path: Path
    ):
        # Negative (task requirement 3): a second PARTIALLY_FILLED, no-
        # episode ENTER inside the window must still make the call
        # ambiguous even while a genuinely resolved, unrelated round trip
        # coexists -- the resolved-round-trip exclusion must never widen
        # into "any extra ENTER is excusable".
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        candidate = conn = None
        conn = open_connection(graph.db_path)
        try:
            candidate = conn.execute(
                "SELECT trigger_key FROM entry_reservations "
                "WHERE state = 'PARTIALLY_FILLED' AND position_episode_id IS NULL"
            ).fetchone()
            envelope = conn.execute(
                "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (candidate["trigger_key"],),
            ).fetchone()
            new_trigger = "trg-second-partial-entry-with-resolved-rt"
            conn.execute(
                "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, source_signal_key, "
                "control_epoch_id, liquidation_batch_id, created_at) "
                "SELECT ?, ?, trigger_type, source_signal_key, control_epoch_id, "
                "liquidation_batch_id, created_at FROM triggers WHERE trigger_key = ?",
                (new_trigger, new_trigger, candidate["trigger_key"]),
            )
            envelope_columns = [c for c in envelope.keys() if c != "trigger_key"]
            columns_sql = ", ".join(envelope_columns)
            conn.execute(
                f"INSERT INTO trigger_signal_envelopes (trigger_key, {columns_sql}) "
                f"SELECT ?, {columns_sql} FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (new_trigger, candidate["trigger_key"]),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_open_episode_from_resolved_round_trip_entry_remains_fatal(self, tmp_path: Path):
        # Negative (task requirement 4): if the resolved round trip's own
        # episode were still OPEN (or otherwise malformed) it must never be
        # excused -- it must fall through to the ordinary fresh-ENTER
        # cardinality check, and with the golden fresh partial ENTER also
        # present the window now holds two ENTER candidates: ambiguous.
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, _rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            episode_id = conn.execute(
                "SELECT position_episode_id FROM entry_reservations WHERE trigger_key = ?",
                (rt_enter,),
            ).fetchone()["position_episode_id"]
            conn.execute(
                "UPDATE position_episodes SET state = 'OPEN', closed_at = NULL "
                "WHERE position_episode_id = ?",
                (episode_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_entry_fill_predating_order_submission_remains_fatal(
        self, tmp_path: Path
    ):
        """Independent-review remediation (Finding 2): the resolved round
        trip's own opening ENTER order must also authenticate `order.
        submitted_at <= fill.filled_at` (`_authenticate_resolved_
        intervening_round_trip`'s own entry-fill chronology loop, the
        "resolved ENTER evidence" path) -- backdating that order's own
        `submitted_at` to after its own fill must fail its resolution
        closed exactly like `test_open_episode_from_resolved_round_trip_
        entry_remains_fatal`, falling back to the ordinary fresh-ENTER
        cardinality check with two ENTER candidates: ambiguous."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, _rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            entry_order_id = conn.execute(
                "SELECT claimed_client_order_id FROM entry_reservations WHERE trigger_key = ?",
                (rt_enter,),
            ).fetchone()["claimed_client_order_id"]
            fill_row = conn.execute(
                "SELECT filled_at FROM fills WHERE client_order_id = ?",
                (entry_order_id,),
            ).fetchone()
            after_fill = datetime.fromisoformat(fill_row["filled_at"]) + timedelta(minutes=1)
            conn.execute(
                "UPDATE orders SET submitted_at = ? WHERE client_order_id = ?",
                (after_fill.isoformat(), entry_order_id),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_exit_with_mismatched_close_graph_remains_fatal(
        self, tmp_path: Path
    ):
        # Negative (task requirement 5): corrupting the resolved round
        # trip's own close order quantity must fail its own resolution
        # closed -- it then falls back to the ordinary EXIT interference
        # rule (an executed EXIT with a real close_reservation row is not
        # authority-free), remaining fatal.
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        _rt_enter, rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            close_reservation = conn.execute(
                "SELECT claimed_client_order_id FROM close_reservations WHERE trigger_key = ?",
                (rt_exit,),
            ).fetchone()
            conn.execute(
                "UPDATE orders SET quantity = quantity + 1.0 WHERE client_order_id = ?",
                (close_reservation["claimed_client_order_id"],),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_overlapping_stale_closure_episode_is_not_excused(
        self, tmp_path: Path
    ):
        # Negative (task requirement 6): a resolved round trip may never be
        # excused merely by matching *some* CLOSED episode -- if a
        # corrupted-at-rest graph pointed a resolved round trip's own ENTER
        # at the causal origin's own stale-closure episode, that must never
        # be independently re-excused under this new pathway.
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, _rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            with _bypass_triggers(conn, ("trg_entry_reservation_position_episode_assignment",)):
                conn.execute(
                    "UPDATE entry_reservations SET position_episode_id = ? "
                    "WHERE trigger_key = ?",
                    (graph.causal_origin.position_episode_id, rt_enter),
                )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_opening_order_tampering_remains_fatal(self, tmp_path: Path):
        # Negative (independent re-review remediation, P1 opening-ENTER
        # authority): a resolved round trip's own opening BUY order must be
        # authenticated in full -- corrupting its quantity must be caught
        # exactly like corrupting the closing order already is.
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, _rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            claimed_client_order_id = conn.execute(
                "SELECT claimed_client_order_id FROM entry_reservations WHERE trigger_key = ?",
                (rt_enter,),
            ).fetchone()["claimed_client_order_id"]
            conn.execute(
                "UPDATE orders SET quantity = quantity + 1.0 WHERE client_order_id = ?",
                (claimed_client_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_opening_fill_tampering_remains_fatal(self, tmp_path: Path):
        # Negative (P1 opening-ENTER authority): corrupting the opening
        # BUY's own real fill quantity must break the fill-sum/order
        # agreement this helper now proves, never silently pass because the
        # owning reservation still says FILLED.
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, _rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            claimed_client_order_id = conn.execute(
                "SELECT claimed_client_order_id FROM entry_reservations WHERE trigger_key = ?",
                (rt_enter,),
            ).fetchone()["claimed_client_order_id"]
            conn.execute(
                "UPDATE fills SET quantity = quantity + 1.0 WHERE client_order_id = ?",
                (claimed_client_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_opening_batch_missing_remains_fatal(self, tmp_path: Path):
        # Negative (P1 opening-ENTER authority): a fill's own real
        # `execution_batches` ingestion receipt is never optional -- an
        # opening fill with no such receipt (a corrupted-at-rest graph the
        # sanctioned write path can never itself produce) must fail closed.
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, _rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            claimed_client_order_id = conn.execute(
                "SELECT claimed_client_order_id FROM entry_reservations WHERE trigger_key = ?",
                (rt_enter,),
            ).fetchone()["claimed_client_order_id"]
            fill_id = conn.execute(
                "SELECT fill_id FROM fills WHERE client_order_id = ?", (claimed_client_order_id,)
            ).fetchone()["fill_id"]
            batch = conn.execute(
                "SELECT batch_id FROM execution_batches eb WHERE "
                "EXISTS (SELECT 1 FROM json_each(eb.accepted_fill_ids_json) je WHERE je.value = ?)",
                (fill_id,),
            ).fetchone()
            with _bypass_triggers(conn, ("trg_execution_batches_immutable_delete",)):
                conn.execute(
                    "DELETE FROM execution_batches WHERE batch_id = ?", (batch["batch_id"],)
                )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_malformed_entry_projection_remains_fatal(self, tmp_path: Path):
        # Negative (P1 full-quantity projection): a `FILLED` reservation
        # whose own quantity columns admit a contested/partial fill
        # (nonzero `remaining_quantity` despite `state == "FILLED"`) must
        # never be excused as a genuinely resolved round trip.
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, _rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE entry_reservations SET filled_quantity = filled_quantity - 1, "
                "remaining_quantity = remaining_quantity + 1 WHERE trigger_key = ?",
                (rt_enter,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_missing_handoff_remains_fatal(self, tmp_path: Path):
        # Negative (P1 protective-handoff/replacement graph): the real
        # `HANDOFF_CONFIRMED` graph a genuine technical EXIT leaves behind
        # is never optional -- a missing `protective_exit_handoffs` row for
        # the resolved round trip's own closing `strategy_exit` reservation
        # must fail closed, never merely trusted because the closing order/
        # fills already checked out independently.
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        _rt_enter, rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            close_reservation_id = conn.execute(
                "SELECT close_reservation_id FROM close_reservations WHERE trigger_key = ?",
                (rt_exit,),
            ).fetchone()["close_reservation_id"]
            with _bypass_triggers(conn, ("trg_protective_exit_handoffs_immutable_delete",)):
                conn.execute(
                    "DELETE FROM protective_exit_handoffs "
                    "WHERE strategy_exit_close_reservation_id = ?",
                    (close_reservation_id,),
                )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_corrupted_superseded_stop_remains_fatal(self, tmp_path: Path):
        # Negative (P1 protective-handoff/replacement graph): the
        # superseded protective stop the handoff names must genuinely be
        # `SUPERSEDED` -- one still claiming `ACTIVE` (a corrupted-at-rest
        # graph the sanctioned write path can never itself produce, since a
        # CONFIRMED handoff always supersedes its own target) must fail
        # closed.
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        _rt_enter, rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            close_reservation_id = conn.execute(
                "SELECT close_reservation_id FROM close_reservations WHERE trigger_key = ?",
                (rt_exit,),
            ).fetchone()["close_reservation_id"]
            protective_stop_id = conn.execute(
                "SELECT protective_stop_id FROM protective_exit_handoffs "
                "WHERE strategy_exit_close_reservation_id = ?",
                (close_reservation_id,),
            ).fetchone()["protective_stop_id"]
            conn.execute(
                "UPDATE protective_stops SET state = 'ACTIVE' WHERE protective_stop_id = ?",
                (protective_stop_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_pre_exit_closing_fill_remains_fatal(self, tmp_path: Path):
        # Negative (P1 closing-fill chronology): the MARKET-replacement
        # SELL's own fill must never be timestamped before the strategy's
        # own EXIT decision that caused it to be dispatched -- a fill
        # backdated to (here) the opening ENTER's own decision_time must
        # fail closed, never silently accepted because only an upper bound
        # was ever checked.
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            enter_decision_time = conn.execute(
                "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (rt_enter,),
            ).fetchone()["decision_time"]
            close_claimed_client_order_id = conn.execute(
                "SELECT claimed_client_order_id FROM close_reservations WHERE trigger_key = ?",
                (rt_exit,),
            ).fetchone()["claimed_client_order_id"]
            conn.execute(
                "UPDATE fills SET filled_at = ? WHERE client_order_id = ?",
                (enter_decision_time, close_claimed_client_order_id),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_beginning_during_stale_episode_remains_fatal(self, tmp_path: Path):
        """Resolved-pair forgiveness temporal bound (independent re-review
        remediation, requirement 5): a round trip must be wholly *after*
        the causal origin's own stale protective closure, never merely
        after its own ENTER and before the current EXIT. Backdating the
        round trip's own ENTER envelope to fall at the stale closure's own
        `closure_event_at` (a separate round trip that began while the
        stale episode was still open) must fail closed, never excused
        under this round trip's own distinct episode."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, _rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            conn.execute(
                "UPDATE trigger_signal_envelopes SET decision_time = ? WHERE trigger_key = ?",
                (graph.causal_origin.closure_event_at.isoformat(), rt_enter),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_opening_order_type_tampering_remains_fatal(self, tmp_path: Path):
        """Resolved opening ENTER authentication (independent re-review
        remediation, requirement 1): the opening BUY order's own
        order_type must exactly equal the committed config/settings.yaml
        market-type authority (`resolve_entry_execution_terms`) -- never
        merely "any nonblank order_type"."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, _rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            claimed_client_order_id = conn.execute(
                "SELECT claimed_client_order_id FROM entry_reservations WHERE trigger_key = ?",
                (rt_enter,),
            ).fetchone()["claimed_client_order_id"]
            conn.execute(
                "UPDATE orders SET order_type = 'market' WHERE client_order_id = ?",
                (claimed_client_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_opening_order_broker_identity_tampering_remains_fatal(
        self, tmp_path: Path
    ):
        """Resolved opening ENTER authentication (requirement 1): the
        opening BUY order's own broker identity must be a real, canonical
        (non-blank, non-sentinel) value -- never accepted as blank/absent."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, _rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            claimed_client_order_id = conn.execute(
                "SELECT claimed_client_order_id FROM entry_reservations WHERE trigger_key = ?",
                (rt_enter,),
            ).fetchone()["claimed_client_order_id"]
            conn.execute(
                "UPDATE orders SET broker_order_id = '' WHERE client_order_id = ?",
                (claimed_client_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_opening_fill_price_tampering_remains_fatal(self, tmp_path: Path):
        """Resolved opening ENTER authentication (requirement 1): every
        real opening fill's own price must weighted-average-agree, at
        exact scaled integer arithmetic, with the order's own persisted
        `filled_avg_price` -- never merely a quantity sum coincidentally
        matching while the fill's own price silently disagrees."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, _rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            claimed_client_order_id = conn.execute(
                "SELECT claimed_client_order_id FROM entry_reservations WHERE trigger_key = ?",
                (rt_enter,),
            ).fetchone()["claimed_client_order_id"]
            conn.execute(
                "UPDATE fills SET price = price + 1.0 WHERE client_order_id = ?",
                (claimed_client_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_target_order_type_tampering_remains_fatal(self, tmp_path: Path):
        """EXIT handoff companion authentication (independent re-review
        remediation, requirement 2): the superseded target protective
        order's own order_type must exactly equal this handoff's own
        immutable target-order snapshot -- never merely a quantity/status
        match in isolation."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        _rt_enter, rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            close_reservation_id = conn.execute(
                "SELECT close_reservation_id FROM close_reservations WHERE trigger_key = ?",
                (rt_exit,),
            ).fetchone()["close_reservation_id"]
            target_client_order_id = conn.execute(
                "SELECT target_client_order_id FROM protective_exit_handoffs "
                "WHERE strategy_exit_close_reservation_id = ?",
                (close_reservation_id,),
            ).fetchone()["target_client_order_id"]
            conn.execute(
                "UPDATE orders SET order_type = "
                "CASE order_type WHEN 'stop' THEN 'stop_limit' ELSE 'stop' END "
                "WHERE client_order_id = ?",
                (target_client_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_replacement_order_type_tampering_remains_fatal(
        self, tmp_path: Path
    ):
        """EXIT handoff companion authentication (requirement 2): the
        MARKET-replacement SELL is always order_type "market" -- never a
        resting price order silently accepted in its place."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        _rt_enter, rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            replacement_client_order_id = conn.execute(
                "SELECT claimed_client_order_id FROM close_reservations WHERE trigger_key = ?",
                (rt_exit,),
            ).fetchone()["claimed_client_order_id"]
            conn.execute(
                "UPDATE orders SET order_type = 'limit' WHERE client_order_id = ?",
                (replacement_client_order_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_resolved_round_trip_cpa_not_converted_remains_fatal(self, tmp_path: Path):
        """CPA/OEC/v6 companion linkage (requirement 2): the opening
        ENTER's own contingent protective authorization must show the
        CONVERTED state this handoff's own OTO companion graph requires --
        never a missing or contradictory authorization."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        rt_enter, _rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            entry_reservation_id = conn.execute(
                "SELECT entry_reservation_id FROM entry_reservations WHERE trigger_key = ?",
                (rt_enter,),
            ).fetchone()["entry_reservation_id"]
            conn.execute(
                "UPDATE contingent_protective_authorizations SET state = 'TERMINAL' "
                "WHERE entry_reservation_id = ?",
                (entry_reservation_id,),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )


class TestBrokerInertCompletedSignalCycleExcusal:
    """Root-cause remediation (Phase 9 real-BTC-replay finding): a real
    multi-year causal window between a stale protective closure and a much
    later fresh partial entry can hold hundreds of broker-inert ENTER_LONG/
    EXIT_LONG signal cycles -- a real strategy re-dispatching the identical
    pair every bar while the admission pipeline never even reaches it (no
    entry/close reservation, no canonical order, no `risk_decisions` row
    for either leg). Before this fix, `_authenticate_origin_intervening_
    window` had no notion of this shape at all: every such inert ENTER
    silently inflated `enter_candidates` past cardinality 1, and the
    genuine capital-safety-ineligible classification failed closed with an
    unhandled exception instead of the intended structured outcome.

    These tests reuse this module's own established SPY equity structural-
    shape fixtures (`_seed_full_graph_with_resolved_round_trips`) -- the
    identical convention `TestUnrelatedClosedRoundTripsAreIgnored` and
    `TestExactRealWindowWithHistoricalExit` already use for this exact
    causal-window shape -- rather than a new BTC-specific scripted engine;
    the production fix itself is entirely symbol-agnostic (no BTC or
    trigger-ID special-casing), and `TestOrdinaryResolvedRoundTripBtcCoverage`
    already covers genuine BTC/USD identity for the sibling resolved-round-
    trip mechanism. A wrong-identity/wrong-timeframe envelope is never
    reachable by the new pairing scan at all -- `candidate_envelopes`'s own
    pre-existing strategy_id/symbol/timeframe filter (unmodified) excludes
    it upstream of every check these tests exercise."""

    def _insert_inert_pair(
        self, conn, *, strategy_id: str, symbol: str, timeframe, enter_at, exit_at
    ) -> tuple[str, str]:
        enter_trigger = _insert_synthetic_signal_envelope(
            conn,
            action=SignalAction.ENTER_LONG,
            new_decision_time=enter_at,
            strategy_id=strategy_id,
            symbol=symbol,
            timeframe=timeframe,
            template_trigger_key=self._template_trigger_key(conn, SignalAction.ENTER_LONG),
        )
        exit_trigger = _insert_synthetic_signal_envelope(
            conn,
            action=SignalAction.EXIT_LONG,
            new_decision_time=exit_at,
            strategy_id=strategy_id,
            symbol=symbol,
            timeframe=timeframe,
            template_trigger_key=self._template_trigger_key(conn, SignalAction.EXIT_LONG),
        )
        return enter_trigger, exit_trigger

    def _insert_terminal_rejected_pair(
        self,
        conn,
        *,
        strategy_id: str,
        symbol: str,
        timeframe,
        enter_at,
        exit_at,
        outcome: str = "FINAL_POLICY_REJECTED",
        attempt_state: str = "COMMITTED",
        acquisition_result: str = "SUCCESS",
    ) -> tuple[str, str]:
        """The exact real Task 8 BTC-replay shape: a genuine ENTER_LONG the
        risk pipeline durably evaluated and rejected (a real, terminal
        `risk_evaluation_attempts`/`admission_verdicts` pair, built through
        the identical `_build_canonical_verdict_content` `RiskContextService`
        itself uses -- never a hand-rolled approximation), paired with an
        ordinary broker-inert EXIT_LONG. `outcome`/`attempt_state`/
        `acquisition_result` are overridable so hostile variants can
        construct a non-terminal or wrongly-admitted attempt at the exact
        same call site."""
        enter_trigger = _insert_synthetic_signal_envelope(
            conn,
            action=SignalAction.ENTER_LONG,
            new_decision_time=enter_at,
            strategy_id=strategy_id,
            symbol=symbol,
            timeframe=timeframe,
            template_trigger_key=self._template_trigger_key(conn, SignalAction.ENTER_LONG),
        )
        exit_trigger = _insert_synthetic_signal_envelope(
            conn,
            action=SignalAction.EXIT_LONG,
            new_decision_time=exit_at,
            strategy_id=strategy_id,
            symbol=symbol,
            timeframe=timeframe,
            template_trigger_key=self._template_trigger_key(conn, SignalAction.EXIT_LONG),
        )
        policy_hash = conn.execute(
            "SELECT policy_hash FROM trigger_signal_envelopes WHERE trigger_key = ?",
            (enter_trigger,),
        ).fetchone()["policy_hash"]
        policy_row = conn.execute(
            "SELECT schema_version, evaluator_version FROM risk_policy_snapshots "
            "WHERE policy_hash = ?",
            (policy_hash,),
        ).fetchone()
        attempt_id = f"attempt-{enter_trigger}"
        evaluated_at = enter_at + timedelta(seconds=1)
        finalized_at_us = _exact_epoch_microseconds(evaluated_at)
        is_genuinely_terminal = attempt_state == "COMMITTED" and acquisition_result == "SUCCESS"
        finalization_detail_json = (
            json.dumps(
                {"evaluated_at": evaluated_at.isoformat()}, sort_keys=True, separators=(",", ":")
            )
            if is_genuinely_terminal
            else None
        )
        with _bypass_triggers(conn, ("trg_attempt_insert_shape",)):
            conn.execute(
                "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, "
                "attempt_number, ownership_token, state, acquisition_result, claimed_at, "
                "lease_expires_at, finalized_at, outcome, failure_reason, "
                "counts_toward_evidence_limit, observed_terminal_evaluation_id, "
                "provenance_verified, finalization_detail_json) "
                "VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?, ?, NULL, ?, NULL, NULL, ?)",
                (
                    attempt_id,
                    enter_trigger,
                    f"owner-{enter_trigger}",
                    attempt_state,
                    acquisition_result if attempt_state != "CLAIMED" else None,
                    _exact_epoch_microseconds(enter_at),
                    _exact_epoch_microseconds(enter_at + timedelta(minutes=5)),
                    finalized_at_us if is_genuinely_terminal else None,
                    outcome if is_genuinely_terminal else None,
                    1 if attempt_state != "CLAIMED" else 0,
                    finalization_detail_json,
                ),
            )
        if not is_genuinely_terminal or outcome != "FINAL_POLICY_REJECTED":
            # An attempt outcome other than `FINAL_POLICY_REJECTED` (e.g.
            # `ADMITTED`) is already sufficient to fail `authenticate_
            # terminal_policy_rejected_enter`'s very first check -- no
            # verdict row is ever consulted, so none is constructed here
            # (an `ADMITTED` verdict would additionally require a real
            # entry_reservation_id/contingent_authorization_id this
            # fixture has no need to fabricate).
            conn.commit()
            return enter_trigger, exit_trigger
        verdict_id = build_admission_verdict_id(enter_trigger)
        verdict_outcome = "REJECTED"
        rejection_reason = "hostile fixture rejection"
        canonical_json, verdict_hash = _build_canonical_verdict_content(
            trigger_key=enter_trigger,
            policy_hash=policy_hash,
            policy_schema_version=policy_row["schema_version"],
            evaluator_version=policy_row["evaluator_version"],
            account_snapshot_identity=hashlib.sha256(
                f"account-{enter_trigger}".encode()
            ).hexdigest(),
            exposure_ledger_snapshot_identity=hashlib.sha256(
                f"exposure-{enter_trigger}".encode()
            ).hexdigest(),
            market_context_bar_identity=hashlib.sha256(f"bar-{enter_trigger}".encode()).hexdigest(),
            candidate_symbol=symbol,
            candidate_quantity_scaled=100,
            candidate_notional_scaled=10000,
            candidate_risk_amount_scaled=100,
            quantity_scale=0,
            price_scale=2,
            money_scale=2,
            guard_findings=(
                GuardFinding(guard="broker_snapshot_authority", passed=False, detail="fixture"),
            ),
            outcome=verdict_outcome,
            rejection_reason=rejection_reason,
            entry_reservation_id=None,
            contingent_authorization_id=None,
            control_epoch_id=None,
            liquidation_batch_id=None,
            atr_evidence_identity=None,
            atr_evidence_acquired_at=None,
            atr_stable_evidence_identity=None,
            evaluated_at=evaluated_at,
        )
        conn.execute(
            "INSERT INTO admission_verdicts (verdict_id, trigger_key, attempt_id, policy_hash, "
            "policy_schema_version, evaluator_version, account_snapshot_identity, "
            "exposure_ledger_snapshot_identity, market_context_bar_identity, candidate_symbol, "
            "candidate_quantity_scaled, candidate_notional_scaled, candidate_risk_amount_scaled, "
            "quantity_scale, price_scale, money_scale, guard_findings_json, outcome, "
            "rejection_reason, entry_reservation_id, contingent_authorization_id, "
            "control_epoch_id, liquidation_batch_id, canonical_json, verdict_hash, evaluated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, "
            "NULL, ?, ?, ?)",
            (
                verdict_id,
                enter_trigger,
                attempt_id,
                policy_hash,
                policy_row["schema_version"],
                policy_row["evaluator_version"],
                hashlib.sha256(f"account-{enter_trigger}".encode()).hexdigest(),
                hashlib.sha256(f"exposure-{enter_trigger}".encode()).hexdigest(),
                hashlib.sha256(f"bar-{enter_trigger}".encode()).hexdigest(),
                symbol,
                100,
                10000,
                100,
                0,
                2,
                2,
                json.dumps(
                    [{"guard": "broker_snapshot_authority", "passed": False, "detail": "fixture"}]
                ),
                verdict_outcome,
                rejection_reason,
                canonical_json,
                verdict_hash,
                evaluated_at.isoformat(),
            ),
        )
        conn.execute(
            "INSERT INTO risk_evaluation_evidence (attempt_id, evidence_schema_version, "
            "acquisition_result, broker_evidence_json, market_context_json, "
            "nested_order_evidence_json, protection_request_plan_json, "
            "protection_request_plan_hash, error_detail_json, retrieval_started_at, "
            "retrieval_completed_at, external_evidence_hash, policy_hash, "
            "evidence_completed_at) "
            "VALUES (?, 1, 'SUCCESS', NULL, NULL, NULL, NULL, NULL, NULL, ?, ?, ?, ?, ?)",
            (
                attempt_id,
                _exact_epoch_microseconds(enter_at),
                finalized_at_us,
                verdict_hash,
                policy_hash,
                finalized_at_us,
            ),
        )
        conn.commit()
        return enter_trigger, exit_trigger

    @staticmethod
    def _template_trigger_key(conn, action: SignalAction) -> str:
        row = conn.execute(
            "SELECT trigger_key FROM trigger_signal_envelopes WHERE action = ? LIMIT 1",
            (action.value,),
        ).fetchone()
        return row["trigger_key"]

    @staticmethod
    def _grant_risk_authority(conn, trigger_key: str) -> None:
        """Minimal, schema-valid `risk_decisions` row -- the durable trace
        a real risk evaluation always leaves behind, even for a rejected/
        ignored signal -- proving `_is_broker_inert_signal` fails closed
        the instant *any* downstream authority exists, never only when a
        reservation/order happens to be present too."""
        conn.execute(
            "INSERT INTO risk_decisions (trigger_key, state, latest_evaluation_id, updated_at) "
            "VALUES (?, 'FINAL_POLICY_REJECTED', 'eval-hostile-authority', ?)",
            (trigger_key, datetime.now(UTC).isoformat()),
        )
        conn.commit()

    @staticmethod
    def _grant_execution_plan(conn, trigger_key: str) -> None:
        """Minimal, schema-valid `execution_plans` row (directly
        `trigger_key`-keyed) -- proves `_is_broker_inert_signal` fails
        closed on this table specifically, independent of `risk_decisions`/
        reservations/orders."""
        conn.execute(
            "INSERT INTO execution_plans (plan_id, trigger_key, created_at, state) "
            "VALUES (?, ?, ?, 'ACTIVE')",
            (f"plan-hostile-{trigger_key}", trigger_key, datetime.now(UTC).isoformat()),
        )
        conn.commit()

    @staticmethod
    def _grant_entry_reservation(conn, trigger_key: str, *, strategy_id: str, symbol: str) -> None:
        """Minimal, schema-valid RESERVED `entry_reservations` row --
        proves `_is_broker_inert_signal` fails closed on the ENTER side's
        own reservation table directly, independent of `risk_decisions`."""
        now = datetime.now(UTC).isoformat()
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
            "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
            "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
            "state, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, 0, 2, 2, 100, 100, 10000, 1000000, 10000, 'RESERVED', ?, ?)",
            (f"er-hostile-{trigger_key}", trigger_key, strategy_id, symbol, now, now),
        )
        conn.commit()

    @staticmethod
    def _grant_close_reservation(
        conn, trigger_key: str, *, strategy_id: str, symbol: str, position_episode_id: str
    ) -> None:
        """Minimal, schema-valid RESERVED `close_reservations` row --
        proves `_is_broker_inert_signal` fails closed on the EXIT side's
        own reservation table directly, independent of `risk_decisions`."""
        now = datetime.now(UTC).isoformat()
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
            "created_at, expires_at) "
            "VALUES (?, ?, ?, 'strategy_exit', ?, ?, 0, 2, 100, 100, 100, 'RESERVED', ?, ?)",
            (
                f"cr-hostile-{trigger_key}",
                trigger_key,
                position_episode_id,
                strategy_id,
                symbol,
                now,
                now,
            ),
        )
        conn.commit()

    @staticmethod
    def _grant_canonical_identity_order(
        conn, *, strategy_id: str, symbol: str, side: OrderSide, decision_time: datetime
    ) -> None:
        """A minimal `orders` row at the exact deterministic
        `canonical_identity` `build_canonical_identity` would produce for
        this side/decision_time -- proves the canonical-identity order
        check specifically, independent of the deterministic
        `client_order_id` scheme."""
        identity = build_canonical_identity(strategy_id, symbol, side, decision_time)
        client_order_id = f"tb-hostile-canonical-{abs(hash(identity))}"
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, filled_quantity, created_at) "
            "VALUES (?, ?, ?, ?, ?, 1.0, 'market', 'day', 'submitted', 0, ?)",
            (
                client_order_id,
                identity,
                strategy_id,
                symbol,
                side.value,
                datetime.now(UTC).isoformat(),
            ),
        )
        conn.commit()

    @staticmethod
    def _grant_deterministic_client_order_id_order(
        conn, *, strategy_id: str, symbol: str, side: OrderSide, decision_time: datetime
    ) -> None:
        """A minimal `orders` row at the exact deterministic
        `client_order_id` `generate_client_order_id` would produce for
        this side/decision_time -- a distinct identity scheme from
        canonical_identity, and the one `orders`' own primary key and
        every `execution_batches`/`fills` reference actually uses."""
        client_order_id = generate_client_order_id(strategy_id, symbol, side, decision_time)
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, filled_quantity, created_at) "
            "VALUES (?, ?, ?, ?, ?, 1.0, 'market', 'day', 'submitted', 0, ?)",
            (
                client_order_id,
                f"hostile-unrelated-identity-{client_order_id}",
                strategy_id,
                symbol,
                side.value,
                datetime.now(UTC).isoformat(),
            ),
        )
        conn.commit()

    @staticmethod
    def _grant_orphan_fill(
        conn, *, strategy_id: str, symbol: str, side: OrderSide, decision_time: datetime
    ) -> None:
        """A `fills` row keyed to the exact deterministic `client_order_id`
        -- with no backing `orders` row at all -- proving the fills sweep
        fails closed independent of the orders-table checks."""
        client_order_id = generate_client_order_id(strategy_id, symbol, side, decision_time)
        conn.execute(
            "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
            "filled_at) VALUES (?, ?, ?, ?, 1.0, 100.0, ?)",
            (
                f"fill-hostile-{client_order_id}",
                client_order_id,
                symbol,
                side.value,
                datetime.now(UTC).isoformat(),
            ),
        )
        conn.commit()

    @staticmethod
    def _grant_execution_batch_mention(
        conn,
        *,
        strategy_id: str,
        symbol: str,
        side: OrderSide,
        decision_time: datetime,
        config_dir: Path,
    ) -> None:
        """Inserts a genuine, internally self-consistent `execution_batches`
        row (canonical_json/batch_id built through the identical rebuild
        formula `execution_batch_receipt._receipt_from_row` trusts) whose
        own `accepted_order_ids_json` mentions the exact deterministic
        `client_order_id` for this side/decision_time -- an orphan mention,
        no backing `orders` row anywhere -- proving `_execution_batches_
        mention_order_id` fails closed on the mention alone. Registers this
        connection's own `is_canonical_utc_iso`/etc SQL functions first --
        the schema's own CHECK constraints on `execution_batches` require
        them, and a freshly `open_connection`-ed connection never has them
        registered by default outside a real `run_backtest` composition."""
        register_phase8_execution_sql_functions(conn, config_dir=config_dir)
        client_order_id = generate_client_order_id(strategy_id, symbol, side, decision_time)
        now = datetime.now(UTC)
        accepted_order_ids = [client_order_id]
        accepted_fill_ids: list[str] = []
        newly_applied_fill_ids: list[str] = []
        materialized_episode_ids: list[str] = []
        materialized_protective_stop_ids: list[str] = []
        closed_episode_ids: list[str] = []
        input_fingerprint = hashlib.sha256(
            f"hostile-fingerprint-{client_order_id}".encode()
        ).hexdigest()
        canonical_json = json.dumps(
            {
                "accepted_fill_ids": accepted_fill_ids,
                "accepted_order_ids": accepted_order_ids,
                "closed_episode_ids": closed_episode_ids,
                "created_at": now.isoformat(),
                "event_at": now.isoformat(),
                "input_fingerprint": input_fingerprint,
                "materialized_episode_ids": materialized_episode_ids,
                "materialized_protective_stop_ids": materialized_protective_stop_ids,
                "newly_applied_fill_ids": newly_applied_fill_ids,
                "protection_expires_at": (now + timedelta(days=1)).isoformat(),
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        batch_id = hashlib.sha256(canonical_json.encode()).hexdigest()
        conn.execute(
            "INSERT INTO execution_batches (batch_id, input_fingerprint, canonical_json, "
            "event_at, protection_expires_at, accepted_order_ids_json, accepted_fill_ids_json, "
            "newly_applied_fill_ids_json, materialized_episode_ids_json, "
            "materialized_protective_stop_ids_json, closed_episode_ids_json, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                batch_id,
                input_fingerprint,
                canonical_json,
                now.isoformat(),
                (now + timedelta(days=1)).isoformat(),
                json.dumps(accepted_order_ids, separators=(",", ":")),
                json.dumps(accepted_fill_ids, separators=(",", ":")),
                json.dumps(newly_applied_fill_ids, separators=(",", ":")),
                json.dumps(materialized_episode_ids, separators=(",", ":")),
                json.dumps(materialized_protective_stop_ids, separators=(",", ":")),
                json.dumps(closed_episode_ids, separators=(",", ":")),
                now.isoformat(),
            ),
        )
        conn.commit()

    @staticmethod
    def _forge_alternate_policy_hash(conn, *, config_dir: Path) -> str:
        """Inserts a genuinely self-consistent, but different, `risk_
        policy_snapshots` row -- built through the real `build_canonical_
        policy` writer at the same schema/evaluator version already in
        effect -- proving `_authenticate_matching_policy_identity` rejects
        a policy that is internally valid but simply not this run's own
        expected authority, never only a malformed one."""
        template = conn.execute(
            "SELECT evaluator_version, schema_version FROM risk_policy_snapshots LIMIT 1"
        ).fetchone()
        real_config = load_risk_config(config_dir)
        alternate_config = real_config.model_copy(
            update={"risk_per_trade_pct": real_config.risk_per_trade_pct + 0.5}
        )
        canonical = build_canonical_policy(
            alternate_config,
            template["evaluator_version"],
            schema_version=template["schema_version"],
        )
        conn.execute(
            "INSERT INTO risk_policy_snapshots (policy_hash, schema_version, "
            "canonical_policy_json, evaluator_version, first_recorded_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (
                canonical.policy_hash,
                canonical.schema_version,
                canonical.canonical_policy_json,
                canonical.evaluator_version,
                datetime.now(UTC).isoformat(),
            ),
        )
        conn.commit()
        return canonical.policy_hash

    def test_inert_pair_alongside_historical_exit_still_authenticates_partial_entry(
        self, tmp_path: Path
    ):
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            inert_enter, inert_exit = self._insert_inert_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
            )
        finally:
            conn.close()
        # `_seed_full_graph_with_resolved_round_trips` -> `_run_backtest_
        # with_scripted_engine(tmp_path, ...)` always writes its own
        # widened-risk runtime config to the deterministic `tmp_path /
        # "runtime"` path (`_write_runtime_config_dir`'s own return value)
        # -- the real policy identity every envelope in this graph was
        # genuinely persisted under. The new policy-identity check inside
        # `_authenticate_broker_inert_completed_signal_cycle` is the first
        # authority in this whole chain actually sensitive to risk.yaml's
        # content (`per_position_max_pct`), so this call must pass that
        # same snapshot explicitly rather than silently falling back to
        # `DEFAULT_CONFIG_DIR`'s own unrelated committed risk.yaml.
        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, graph.causal_origin, config_dir=tmp_path / "runtime"
        )
        assert evidence is not None
        # The genuine fresh partial entry -- never this test's own inserted
        # inert pair -- is still the one occupant identified as the entry.
        assert evidence.entry_trigger_key not in (inert_enter, inert_exit)
        assert evidence.intervening_trigger_key == graph.historical_exit_trigger_key

    def test_unpaired_inert_enter_with_no_matching_exit_is_fatal(self, tmp_path: Path):
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            # A lone inert ENTER with no matching EXIT anywhere in the
            # window -- the adjacency scan can never pair it with
            # anything, so it must remain an ordinary, uncounted-for
            # enter_candidate.
            _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.ENTER_LONG,
                new_decision_time=closure_event_at + timedelta(minutes=1),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                template_trigger_key=self._template_trigger_key(conn, SignalAction.ENTER_LONG),
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_inert_exit_paired_with_authority_bearing_enter_is_fatal(self, tmp_path: Path):
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            enter_trigger, _exit_trigger = self._insert_inert_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
            )
            # The ENTER leg is not actually inert -- a real risk evaluation
            # already looked at it -- so this pair must never be excused,
            # even though its own EXIT leg is genuinely inert.
            self._grant_risk_authority(conn, enter_trigger)
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_inert_enter_paired_with_authority_bearing_exit_is_fatal(self, tmp_path: Path):
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            _enter_trigger, exit_trigger = self._insert_inert_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
            )
            # The EXIT leg is not actually inert -- a real risk evaluation
            # already looked at it -- so this pair must never be excused,
            # even though its own ENTER leg is genuinely inert.
            self._grant_risk_authority(conn, exit_trigger)
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_nested_inert_pairs_leave_the_outer_pair_unpaired_and_fatal(self, tmp_path: Path):
        """Representative of the general adjacency-breaking class
        (nested/duplicate/misordered cycles): [ENTER1, ENTER2, EXIT2,
        EXIT1], all four genuinely broker-inert. The strict-adjacency scan
        pairs (ENTER2, EXIT2) -- the only immediately-adjacent ENTER->EXIT
        pair in sorted order -- but ENTER1's own immediate successor is
        ENTER2 (not an EXIT), so ENTER1 is never offered as a pair; after
        the scan consumes (ENTER2, EXIT2), EXIT1's own immediate
        predecessor in the remaining sequence is ENTER1 itself, which the
        scan already passed over as a non-match. Both ENTER1 and EXIT1
        must remain ordinary, unexcused candidates."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            enter_template = self._template_trigger_key(conn, SignalAction.ENTER_LONG)
            exit_template = self._template_trigger_key(conn, SignalAction.EXIT_LONG)
            _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.ENTER_LONG,
                new_decision_time=closure_event_at + timedelta(minutes=1),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                template_trigger_key=enter_template,
            )
            _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.ENTER_LONG,
                new_decision_time=closure_event_at + timedelta(minutes=2),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                template_trigger_key=enter_template,
            )
            _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.EXIT_LONG,
                new_decision_time=closure_event_at + timedelta(minutes=3),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                template_trigger_key=exit_template,
            )
            _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.EXIT_LONG,
                new_decision_time=closure_event_at + timedelta(minutes=4),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                template_trigger_key=exit_template,
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(graph.db_path, graph.causal_origin) is None
        )

    def test_inert_pair_with_mismatched_policy_identity_is_fatal(self, tmp_path: Path):
        """Independent re-review remediation (P2): both legs sharing an
        internally self-consistent, but different-from-this-run's-own-
        expected-authority, `policy_hash` must never be excused."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            enter_trigger, _exit_trigger = self._insert_inert_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
            )
            alternate_policy_hash = self._forge_alternate_policy_hash(conn, config_dir=config_dir)
            conn.execute(
                "UPDATE trigger_signal_envelopes SET policy_hash = ? WHERE trigger_key = ?",
                (alternate_policy_hash, enter_trigger),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_direct_call_rejects_pair_ending_at_or_after_current_exit(self, tmp_path: Path):
        """Independent re-review remediation (P2): a pair whose own EXIT
        leg lands exactly at (or after) `window_end` -- the current EXIT's
        own decision_time -- must never be excused; only strictly before
        is admissible. Tested by calling `_authenticate_broker_inert_
        completed_signal_cycle` directly: its own boundary check is the
        first thing it does, before any SQLite read, so a real DB/
        connection is never needed to prove this specific invariant, and
        no synthetic envelope can even be constructed at this exact
        boundary in the real system anyway (a trigger_key is fully
        deterministic from strategy_id/symbol/action/decision_time, so an
        EXIT_LONG at the *same* decision_time as the real current EXIT
        would collide with its own real trigger_key, never a distinct
        occupant)."""
        from tradebot.backtest.runner import _authenticate_broker_inert_completed_signal_cycle

        closure_event_at = datetime(2021, 1, 1, tzinfo=UTC)
        window_end = closure_event_at + timedelta(minutes=30)
        assert (
            _authenticate_broker_inert_completed_signal_cycle(
                None,
                enter_trigger_key="trg-hostile-enter",
                enter_decision_time=closure_event_at + timedelta(minutes=1),
                exit_trigger_key="trg-hostile-exit",
                exit_decision_time=window_end,
                closure_event_at=closure_event_at,
                window_end=window_end,
                index=None,
                batch_authenticated_inert_enters=frozenset(),
            )
            is False
        )
        assert (
            _authenticate_broker_inert_completed_signal_cycle(
                None,
                enter_trigger_key="trg-hostile-enter",
                enter_decision_time=closure_event_at + timedelta(minutes=1),
                exit_trigger_key="trg-hostile-exit",
                exit_decision_time=window_end + timedelta(minutes=1),
                closure_event_at=closure_event_at,
                window_end=window_end,
                index=None,
                batch_authenticated_inert_enters=frozenset(),
            )
            is False
        )

    def test_inert_pair_straddling_a_resolved_round_trip_remains_unpaired(self, tmp_path: Path):
        """Independent re-review remediation (P2, third finding): [inert
        ENTER, admitted ENTER, admitted EXIT, inert EXIT] must never
        collapse into a false adjacent inert pair once the admitted
        occupants are excluded from pairing -- adjacency is evaluated
        against the *original* total ordering, where the admitted pair
        still sits directly between the two inert occupants."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=False, resolved_round_trips=1
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        rt_enter, rt_exit = graph.resolved_round_trip_trigger_keys[0]
        conn = open_connection(graph.db_path)
        try:
            rt_enter_time = datetime.fromisoformat(
                conn.execute(
                    "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
                    (rt_enter,),
                ).fetchone()["decision_time"]
            )
            rt_exit_time = datetime.fromisoformat(
                conn.execute(
                    "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
                    (rt_exit,),
                ).fetchone()["decision_time"]
            )
            enter_template = self._template_trigger_key(conn, SignalAction.ENTER_LONG)
            exit_template = self._template_trigger_key(conn, SignalAction.EXIT_LONG)
            _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.ENTER_LONG,
                new_decision_time=rt_enter_time - timedelta(seconds=1),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                template_trigger_key=enter_template,
            )
            _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.EXIT_LONG,
                new_decision_time=rt_exit_time + timedelta(seconds=1),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                template_trigger_key=exit_template,
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_inert_enter_with_execution_plan_is_fatal(self, tmp_path: Path):
        """Independent re-review remediation (P1): the `execution_plans`
        table, directly `trigger_key`-keyed and checked independently of
        `risk_decisions`/reservations/orders."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            enter_trigger, _exit_trigger = self._insert_inert_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
            )
            self._grant_execution_plan(conn, enter_trigger)
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_inert_enter_with_entry_reservation_is_fatal(self, tmp_path: Path):
        """Independent re-review remediation (P1): the ENTER side's own
        `entry_reservations` table, checked directly -- never only via
        `risk_decisions`."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            enter_trigger, _exit_trigger = self._insert_inert_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
            )
            self._grant_entry_reservation(
                conn, enter_trigger, strategy_id=_STRATEGY_NAME, symbol=_SYMBOL
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_inert_exit_with_close_reservation_is_fatal(self, tmp_path: Path):
        """Independent re-review remediation (P1): the EXIT side's own
        `close_reservations` table, checked directly -- never only via
        `risk_decisions`."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            _enter_trigger, exit_trigger = self._insert_inert_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
            )
            self._grant_close_reservation(
                conn,
                exit_trigger,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                position_episode_id=graph.causal_origin.position_episode_id,
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_inert_enter_with_canonical_identity_order_is_fatal(self, tmp_path: Path):
        """Independent re-review remediation (P1): an `orders` row at the
        ENTER's own deterministic `canonical_identity`, with no reservation
        and no `risk_decisions` row at all, must still fail closed."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            enter_at = closure_event_at + timedelta(minutes=1)
            exit_at = closure_event_at + timedelta(minutes=2)
            self._insert_inert_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=enter_at,
                exit_at=exit_at,
            )
            self._grant_canonical_identity_order(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                side=OrderSide.BUY,
                decision_time=enter_at,
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_inert_exit_with_deterministic_client_order_id_order_is_fatal(self, tmp_path: Path):
        """Independent re-review remediation (P1): an `orders` row at the
        EXIT's own deterministic `client_order_id` (`generate_client_
        order_id`) -- a distinct identity scheme from `canonical_identity`
        -- with no reservation and no `risk_decisions` row, must still fail
        closed."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            enter_at = closure_event_at + timedelta(minutes=1)
            exit_at = closure_event_at + timedelta(minutes=2)
            self._insert_inert_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=enter_at,
                exit_at=exit_at,
            )
            self._grant_deterministic_client_order_id_order(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                side=OrderSide.SELL,
                decision_time=exit_at,
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_inert_enter_with_orphan_fill_is_fatal(self, tmp_path: Path):
        """Independent re-review remediation (P1): a `fills` row keyed to
        the ENTER's own deterministic `client_order_id`, with no backing
        `orders` row at all, must still fail closed."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            enter_at = closure_event_at + timedelta(minutes=1)
            exit_at = closure_event_at + timedelta(minutes=2)
            self._insert_inert_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=enter_at,
                exit_at=exit_at,
            )
            self._grant_orphan_fill(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                side=OrderSide.BUY,
                decision_time=enter_at,
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_inert_exit_with_orphan_execution_batch_mention_is_fatal(self, tmp_path: Path):
        """Independent re-review remediation (P1): a genuine, internally
        self-consistent `execution_batches` row whose own `accepted_
        order_ids_json` mentions the EXIT's own deterministic
        `client_order_id` -- an orphan mention, no backing `orders` row
        anywhere -- must still fail closed."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            enter_at = closure_event_at + timedelta(minutes=1)
            exit_at = closure_event_at + timedelta(minutes=2)
            self._insert_inert_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=enter_at,
                exit_at=exit_at,
            )
            self._grant_execution_batch_mention(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                side=OrderSide.SELL,
                decision_time=exit_at,
                config_dir=config_dir,
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_orphaned_duplicate_exit_after_pairing_remains_fatal(self, tmp_path: Path):
        """Independent re-review remediation (P3): [inert ENTER, inert
        EXIT1 (genuinely paired)], plus a second, authority-bearing EXIT2
        -- a duplicated EXIT the adjacency scan never offers a partner --
        must never be silently treated as a harmless duplicate notice."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            self._insert_inert_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
            )
            exit2_trigger = _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.EXIT_LONG,
                new_decision_time=closure_event_at + timedelta(minutes=3),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                template_trigger_key=self._template_trigger_key(conn, SignalAction.EXIT_LONG),
            )
            # `_intervening_exit_is_authority_free` now delegates to the
            # same comprehensive `ZeroDownstreamAuthorityIndex` every other
            # role in this module is held to (Finding 1) -- a bare
            # `risk_decisions` row alone is already sufficient to trip it
            # (see `test_equality_time_exit_with_risk_decision_only_is_
            # rejected`). A `close_reservations` row is used here simply as
            # one more concrete, independent way to trip the identical gate.
            self._grant_close_reservation(
                conn,
                exit2_trigger,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                position_episode_id=graph.causal_origin.position_episode_id,
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_strictly_after_closure_duplicate_exit_notice_is_excused(self, tmp_path: Path):
        """Positive control: a genuinely broker-inert EXIT_LONG occupant
        dispatched strictly *after* `closure_event_at` (never a paired
        inert-cycle member, never the equality-time closure-causing
        candidate) is excused as an ordinary duplicate exit notice --
        proving the excusal mechanism itself still authenticates before
        the stale-policy variant below proves its own gate."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.EXIT_LONG,
                new_decision_time=closure_event_at + timedelta(minutes=1),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=_spy_strategy_and_timeframe()[1],
                template_trigger_key=self._template_trigger_key(conn, SignalAction.EXIT_LONG),
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is not None
        )

    def test_strictly_after_closure_duplicate_exit_stale_policy_schema_is_fatal(
        self, tmp_path: Path
    ):
        """Finding 4: a strictly-after-closure duplicate EXIT notice --
        authority-free and otherwise excused exactly like the positive
        control above -- must still itself carry the exact current
        authoritative canonical-policy hash. A V1-schema reconstruction of
        the identical `RiskConfig` is never accepted, even though this
        occupant is not the equality-time closure-causing candidate."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            duplicate_exit_trigger = _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.EXIT_LONG,
                new_decision_time=closure_event_at + timedelta(minutes=1),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=_spy_strategy_and_timeframe()[1],
                template_trigger_key=self._template_trigger_key(conn, SignalAction.EXIT_LONG),
            )
            _downgrade_trigger_policy_to_stale_schema_v1(
                conn, duplicate_exit_trigger, runtime_config_dir=config_dir
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_named_intervening_trigger_is_strictly_after_duplicate_exit_is_excused(
        self, tmp_path: Path
    ):
        """Independent review, second pass: `find_protective_fill_closed_
        episode`'s own real scan (`protective_exit_handoff_store.py`) walks
        `triggers` with no `ORDER BY` and raises on the *first* candidate it
        cannot rule out -- for an EXIT_LONG candidate strictly after
        `closure_event_at`, that candidate is only ever skipped when it
        already carries a `close_reservations` row or a stray canonical
        order; a genuinely orphaned, authority-free one is exactly as
        raise-worthy as any other. `causal_origin.intervening_trigger_key`
        can therefore genuinely name a strictly-after-closure duplicate
        EXIT notice directly -- never only the equality-time historical
        exit or the fresh partial ENTER. Before this fix, `strictly_after_
        duplicate_exit_candidates` was independently authenticated
        (authority-free, current-policy-hash) but never joined into the
        final causal-identity membership check, so this exact real shape
        fell through to `None` and the caller re-raised the original
        exception unchanged -- a false negative on an already-proven-
        harmless occupant, not a capital-safety hole (fails closed, never
        open), but a real regression against this module's own purpose."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            duplicate_exit_trigger = _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.EXIT_LONG,
                new_decision_time=closure_event_at + timedelta(minutes=1),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                template_trigger_key=self._template_trigger_key(conn, SignalAction.EXIT_LONG),
            )
        finally:
            conn.close()
        # The exact real shape: production's own raise named this orphaned
        # duplicate EXIT as the intervening occupant -- never the
        # equality-time historical exit `x` (still present, unmodified, as
        # ordinary window noise) and never the fresh partial ENTER.
        named_origin = graph.causal_origin.model_copy(
            update={"intervening_trigger_key": duplicate_exit_trigger}
        )
        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, named_origin, config_dir=config_dir
        )
        assert evidence is not None
        assert evidence.intervening_trigger_key == duplicate_exit_trigger
        assert evidence.entry_trigger_key != duplicate_exit_trigger
        assert evidence.entry_trigger_key != graph.historical_exit_trigger_key

    def test_terminal_policy_rejected_enter_cycle_is_excused(self, tmp_path: Path):
        """Root cause of the ongoing Task 8 real-BTC-replay blocker
        (independent forensic diagnosis against a preserved real evidence
        database): a real risk pipeline durably evaluates and rejects
        every duplicate ENTER a momentum strategy re-dispatches while
        already positioned elsewhere -- a genuine, terminal COMMITTED/
        SUCCESS/FINAL_POLICY_REJECTED `risk_evaluation_attempts`/
        `admission_verdicts` pair, real downstream authority by the
        comprehensive index's own existing rules, but zero capital
        exposure. The exact real forensic shape: an equality-time closure
        EXIT at T0 (named by `causal_origin.intervening_trigger_key`,
        unmodified), at least one adjacent terminal-rejected ENTER ->
        authority-free EXIT pair after T0, a later genuine partial ENTER,
        and the current EXIT. Before the `authenticate_terminal_policy_
        rejected_enter` fallback, the rejected ENTER's own `risk_
        evaluation_attempts` row alone was already sufficient to keep it
        out of every excusal category, inflating `enter_candidates` past
        cardinality 1 and failing the whole call closed."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            rejected_enter, inert_exit = self._insert_terminal_rejected_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
            )
        finally:
            conn.close()
        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, graph.causal_origin, config_dir=config_dir
        )
        assert evidence is not None
        assert evidence.intervening_trigger_key == graph.historical_exit_trigger_key
        assert evidence.entry_trigger_key not in (rejected_enter, inert_exit)

    def test_terminal_policy_rejected_enter_cycle_admitted_outcome_is_fatal(self, tmp_path: Path):
        """An `ADMITTED` outcome must never be treated as safe -- this is
        real capital exposure, never a routine rejection."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            self._insert_terminal_rejected_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
                outcome="ADMITTED",
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_terminal_policy_rejected_enter_cycle_nonterminal_attempt_is_fatal(
        self, tmp_path: Path
    ):
        """A `CLAIMED` (still in-flight) attempt is never a terminal,
        broker-incapable proof -- it has not finished evaluation at all."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            self._insert_terminal_rejected_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
                attempt_state="CLAIMED",
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_terminal_policy_rejected_enter_cycle_missing_verdict_is_fatal(self, tmp_path: Path):
        """A genuinely terminal attempt with no bound `admission_verdicts`
        row at all (pending persistence) is never eligible -- insufficient
        evidence, never proven safe."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            enter_trigger = _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.ENTER_LONG,
                new_decision_time=closure_event_at + timedelta(minutes=1),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                template_trigger_key=self._template_trigger_key(conn, SignalAction.ENTER_LONG),
            )
            _insert_synthetic_signal_envelope(
                conn,
                action=SignalAction.EXIT_LONG,
                new_decision_time=closure_event_at + timedelta(minutes=2),
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                template_trigger_key=self._template_trigger_key(conn, SignalAction.EXIT_LONG),
            )
            evaluated_at = closure_event_at + timedelta(minutes=1, seconds=1)
            with _bypass_triggers(conn, ("trg_attempt_insert_shape",)):
                conn.execute(
                    "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, "
                    "attempt_number, ownership_token, state, acquisition_result, claimed_at, "
                    "lease_expires_at, finalized_at, outcome, failure_reason, "
                    "counts_toward_evidence_limit, observed_terminal_evaluation_id, "
                    "provenance_verified, finalization_detail_json) "
                    "VALUES ('attempt-no-verdict-cycle', ?, 1, 'owner', 'COMMITTED', "
                    "'SUCCESS', ?, ?, ?, 'FINAL_POLICY_REJECTED', NULL, 1, NULL, NULL, ?)",
                    (
                        enter_trigger,
                        _exact_epoch_microseconds(closure_event_at + timedelta(minutes=1)),
                        _exact_epoch_microseconds(closure_event_at + timedelta(minutes=6)),
                        _exact_epoch_microseconds(evaluated_at),
                        json.dumps(
                            {"evaluated_at": evaluated_at.isoformat()},
                            sort_keys=True,
                            separators=(",", ":"),
                        ),
                    ),
                )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_terminal_policy_rejected_enter_cycle_with_risk_decision_is_fatal(self, tmp_path: Path):
        """A same-trigger `risk_decisions` row alongside the terminal
        rejection is real, additional, unexplained authority -- never
        silently excused alongside the routine terminal-rejection shape."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            rejected_enter, _inert_exit = self._insert_terminal_rejected_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
            )
            conn.execute(
                "INSERT INTO risk_decisions (trigger_key, state, latest_evaluation_id, "
                "updated_at) VALUES (?, 'FINAL_POLICY_REJECTED', 'eval-hostile-cycle', ?)",
                (rejected_enter, datetime.now(UTC).isoformat()),
            )
            conn.commit()
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_terminal_policy_rejected_enter_cycle_with_reservation_is_fatal(self, tmp_path: Path):
        """A real `entry_reservations` row contradicting the REJECTED
        verdict is genuine capital exposure -- never silently excused."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            rejected_enter, _inert_exit = self._insert_terminal_rejected_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
            )
            self._grant_entry_reservation(
                conn, rejected_enter, strategy_id=_STRATEGY_NAME, symbol=_SYMBOL
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_terminal_policy_rejected_enter_cycle_stale_policy_is_fatal(self, tmp_path: Path):
        """A V1-schema reconstruction of the identical `RiskConfig` must
        never satisfy this exact excusal -- the identical current-policy-
        identity rigor every other accepted role in this module already
        requires."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            rejected_enter, _inert_exit = self._insert_terminal_rejected_pair(
                conn,
                strategy_id=_STRATEGY_NAME,
                symbol=_SYMBOL,
                timeframe=timeframe,
                enter_at=closure_event_at + timedelta(minutes=1),
                exit_at=closure_event_at + timedelta(minutes=2),
            )
            _downgrade_trigger_policy_to_stale_schema_v1(
                conn, rejected_enter, runtime_config_dir=config_dir
            )
        finally:
            conn.close()
        assert (
            _authenticate_capital_safety_ineligibility(
                graph.db_path, graph.causal_origin, config_dir=config_dir
            )
            is None
        )

    def test_320_terminal_rejected_pair_sequence_selects_genuine_partial_entry(
        self, tmp_path: Path, monkeypatch
    ):
        """Real-world scale (matching `test_large_deterministic_320_pair_
        sequence_still_authenticates`'s own ordinary-broker-inert coverage,
        never a reduced proxy): 320 genuine terminal-rejected ENTER/
        authority-free EXIT cycles between the stale closure and the fresh
        partial entry must still authenticate cleanly through the batched
        recheck (`authenticate_terminal_policy_rejected_enter_batch`, one
        exclusion-aware index build for the *whole* window -- never a fresh
        `build_zero_downstream_authority_index` call per rejected ENTER) --
        and the real classifier must still land on the one genuine fresh
        partial ENTER, never mistake any of the 320 injected rejected-
        ENTER/inert-EXIT decoys for it.

        Complexity fix (Codex review): the whole end-to-end path -- origin
        closure authentication (`_authenticate_origin_closure_graph`), the
        strict window index (`_authenticate_origin_intervening_window`),
        and the exclusion-aware batch recheck inside it -- must load
        `config/risk.yaml` exactly ONCE for this entire causal-origin scan
        (`_authenticate_capital_safety_ineligibility` computes it once and
        threads it explicitly into both authenticators) and build at most
        TWO comprehensive `ZeroDownstreamAuthorityIndex` instances total
        (the strict window index, plus at most one exclusion-aware recheck
        index for every rejected ENTER at once) -- never one policy reload
        per authenticator, and never one index rebuild per candidate."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        injected_trigger_keys: set[str] = set()
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            cursor = closure_event_at
            for _i in range(320):
                enter_at = cursor + timedelta(seconds=1)
                exit_at = cursor + timedelta(seconds=2)
                rejected_enter, inert_exit = self._insert_terminal_rejected_pair(
                    conn,
                    strategy_id=_STRATEGY_NAME,
                    symbol=_SYMBOL,
                    timeframe=timeframe,
                    enter_at=enter_at,
                    exit_at=exit_at,
                )
                injected_trigger_keys.add(rejected_enter)
                injected_trigger_keys.add(inert_exit)
                cursor = exit_at
        finally:
            conn.close()

        # Policy-load count: `current_authoritative_policy_hash` (called
        # from both `runner.py` directly and, internally, by
        # `signal_authority_index`'s own helpers) always resolves
        # `load_risk_config` in `signal_authority_index`'s own module
        # namespace -- patching it there counts every real load regardless
        # of which authenticator triggered it.
        policy_load_calls: list[int] = []
        original_load_risk_config = signal_authority_index.load_risk_config

        def _counting_load_risk_config(*args, **kwargs):
            policy_load_calls.append(1)
            return original_load_risk_config(*args, **kwargs)

        # Index-build count: `runner.py` holds its own `from ... import
        # build_zero_downstream_authority_index` binding for the strict
        # window index, while the exclusion-aware batch recheck calls the
        # identical name from inside `signal_authority_index`'s own module
        # namespace -- both bindings must be patched to the same counting
        # wrapper to observe the whole path's real total.
        index_build_calls: list[int] = []
        original_build_index = signal_authority_index.build_zero_downstream_authority_index

        def _counting_build_index(*args, **kwargs):
            index_build_calls.append(1)
            return original_build_index(*args, **kwargs)

        monkeypatch.setattr(signal_authority_index, "load_risk_config", _counting_load_risk_config)
        monkeypatch.setattr(
            signal_authority_index,
            "build_zero_downstream_authority_index",
            _counting_build_index,
        )
        monkeypatch.setattr(runner, "build_zero_downstream_authority_index", _counting_build_index)

        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, graph.causal_origin, config_dir=config_dir
        )
        assert evidence is not None
        assert evidence.entry_trigger_key not in injected_trigger_keys
        assert len(policy_load_calls) == 1
        assert len(index_build_calls) <= 2

    def test_large_deterministic_320_pair_sequence_still_authenticates(self, tmp_path: Path):
        """Independent re-review remediation (P3): the real-world scale
        this whole mechanism exists for -- 320 genuinely broker-inert
        ENTER_LONG/EXIT_LONG cycles between the stale closure and the
        fresh partial entry (see the root-cause finding this module
        remediates) -- must still authenticate cleanly, with the adjacency
        scan's own bounded (linear) complexity never a practical concern
        for a single test run."""
        graph = _seed_full_graph_with_resolved_round_trips(
            tmp_path, with_historical_exit=True, resolved_round_trips=0
        )
        _strategy, timeframe = _spy_strategy_and_timeframe()
        config_dir = tmp_path / "runtime"
        conn = open_connection(graph.db_path)
        try:
            closure_event_at = datetime.fromisoformat(
                conn.execute(
                    "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                    (graph.causal_origin.position_episode_id,),
                ).fetchone()["closed_at"]
            )
            enter_template = self._template_trigger_key(conn, SignalAction.ENTER_LONG)
            exit_template = self._template_trigger_key(conn, SignalAction.EXIT_LONG)
            cursor = closure_event_at
            for i in range(320):
                enter_at = cursor + timedelta(seconds=1)
                exit_at = cursor + timedelta(seconds=2)
                _insert_synthetic_signal_envelope(
                    conn,
                    action=SignalAction.ENTER_LONG,
                    new_decision_time=enter_at,
                    strategy_id=_STRATEGY_NAME,
                    symbol=_SYMBOL,
                    timeframe=timeframe,
                    template_trigger_key=enter_template,
                )
                _insert_synthetic_signal_envelope(
                    conn,
                    action=SignalAction.EXIT_LONG,
                    new_decision_time=exit_at,
                    strategy_id=_STRATEGY_NAME,
                    symbol=_SYMBOL,
                    timeframe=timeframe,
                    template_trigger_key=exit_template,
                )
                cursor = exit_at
        finally:
            conn.close()
        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, graph.causal_origin, config_dir=config_dir
        )
        assert evidence is not None

    def test_genuine_btc_inert_pair_still_authenticates_partial_entry(self, tmp_path: Path):
        """Independent re-review remediation (P3): the one genuine BTC/USD
        identity/crypto-policy regression coverage for this mechanism --
        driven through `_BtcStaleClosurePartialEntryScriptedRun`'s own
        real cycle1 (protective-stop-fill closure)/cycle2 (partial-fill
        fresh ENTER) sequence, with a genuinely broker-inert BTC/USD pair
        inserted into the real gap between them, and the genuine partial-
        entry candidate still present -- never a SPY-composition proxy."""
        graph = _seed_btc_stale_closure_graph(tmp_path)
        _strategy, timeframe = _symbol_strategy_and_timeframe("BTC/USD")
        conn = open_connection(graph.db_path)
        try:
            inert_enter, inert_exit = self._insert_inert_pair(
                conn,
                strategy_id="btc_momentum_breakout",
                symbol="BTC/USD",
                timeframe=timeframe,
                enter_at=graph.gap_start + timedelta(minutes=1),
                exit_at=graph.gap_start + timedelta(minutes=2),
            )
        finally:
            conn.close()
        evidence = _authenticate_capital_safety_ineligibility(
            graph.db_path, graph.causal_origin, config_dir=graph.runtime_config_dir
        )
        assert evidence is not None
        assert evidence.symbol == "BTC/USD"
        assert evidence.entry_trigger_key not in (inert_enter, inert_exit)


class TestArbitraryExceptionRemainsFatal:
    def test_a_different_exception_type_from_engine_run_is_never_caught(self, tmp_path: Path):
        class _Boom(RuntimeError):
            pass

        def _raise(_self):
            raise _Boom("unrelated crash")

        with pytest.raises(_Boom):
            _run_backtest_with_scripted_engine(tmp_path, scripted_run=_raise)
